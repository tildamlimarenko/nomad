// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: BUSL-1.1

package taskrunner

import (
	"context"
	"regexp"
	"strings"
	"text/template/parse"

	"github.com/hashicorp/nomad/nomad/structs"
)

// Capture the client for this manager. A later prestart may be deriving
// credentials for a replacement while the old manager is still running.
func (h *vaultHook) rendererLogin() func(context.Context) (string, error) {
	login := vaultHook{
		widmgr: h.widmgr, widName: h.widName, task: h.task, vaultBlock: h.vaultBlock,
		vaultConfig: h.vaultConfig, client: h.client, allowTokenExpiration: true,
	}
	return func(ctx context.Context) (string, error) {
		attempt := login
		token, _, err := attempt.deriveVaultTokenJWT(ctx)
		return token, err
	}
}

var (
	nomadEnvAction = regexp.MustCompile(`\{\{\s*env\s+"NOMAD_[A-Za-z0-9_]+"\s*\}\}`)
	staticKVPath   = regexp.MustCompile(`^[\w-]+/(data|metadata)/[\w./-]+$`)
)

// A new login can change the output of token lookups or issue new leases.
// Only reauthenticate read-only KV watches with an explicit reload contract.
func (h *vaultHook) freshWatchLogin() bool {
	v := h.vaultBlock
	if !v.AllowTokenExpiration || v.Env || !v.DisableFile || v.ChangeMode != structs.VaultChangeModeNoop {
		return false
	}
	t := h.task
	if t.Driver != "docker" || len(t.Services) != 0 || len(t.Secrets) != 0 || len(t.Artifacts) != 0 {
		return false
	}
	watch := false
	for _, m := range t.Templates {
		if m == nil || m.SourcePath != "" || (m.LeftDelim != "" && m.LeftDelim != "{{") ||
			(m.RightDelim != "" && m.RightDelim != "}}") {
			return false
		}
		switch m.ChangeMode {
		case structs.TemplateChangeModeRestart:
			if strings.Contains(nomadEnvAction.ReplaceAllString(m.EmbeddedTmpl, ""), "{{") {
				return false
			}
			continue
		case structs.TemplateChangeModeSignal:
			if m.ChangeSignal != "SIGHUP" {
				return false
			}
		case structs.TemplateChangeModeNoop:
		default:
			return false
		}

		tree := parse.New("watch")
		tree.Mode = parse.SkipFuncCheck
		set := make(map[string]*parse.Tree)
		if _, err := tree.Parse(m.EmbeddedTmpl, "{{", "}}", set); err != nil || len(set) != 1 {
			return false
		}
		reads := 0
		if !staticKVActions(tree.Root, &reads) {
			return false
		}
		watch = watch || (!m.Once && reads > 0)
	}
	return watch
}

// Inspect the parsed calls, including nested pipelines such as
// {{ if sprig_has "name" (secrets "kv/metadata/service") }}.
func staticKVActions(node parse.Node, reads *int) bool {
	switch n := node.(type) {
	case *parse.ListNode:
		if n != nil {
			for _, child := range n.Nodes {
				if !staticKVActions(child, reads) {
					return false
				}
			}
		}
	case *parse.ActionNode:
		return staticKVActions(n.Pipe, reads)
	case *parse.IfNode:
		return staticKVActions(&n.BranchNode, reads)
	case *parse.RangeNode:
		return staticKVActions(&n.BranchNode, reads)
	case *parse.WithNode:
		return staticKVActions(&n.BranchNode, reads)
	case *parse.BranchNode:
		return staticKVActions(n.Pipe, reads) && staticKVActions(n.List, reads) && staticKVActions(n.ElseList, reads)
	case *parse.PipeNode:
		for i, cmd := range n.Cmds {
			for j, arg := range cmd.Args {
				id, ok := arg.(*parse.IdentifierNode)
				if !ok {
					if !staticKVActions(arg, reads) {
						return false
					}
					continue
				}
				switch id.Ident {
				case "secret", "secrets":
					if i != 0 || j != 0 || len(cmd.Args) != 2 {
						return false
					}
					path, ok := cmd.Args[1].(*parse.StringNode)
					if !ok || !staticKVPath.MatchString(path.Text) || strings.Contains(path.Text, "..") {
						return false
					}
					(*reads)++
				case "pkiCert", "plugin", "writeToFile":
					return false
				}
			}
		}
	case *parse.ChainNode:
		return staticKVActions(n.Node, reads)
	case *parse.TemplateNode:
		return false
	}
	return true
}
