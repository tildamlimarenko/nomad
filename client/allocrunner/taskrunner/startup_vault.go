// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: BUSL-1.1

package taskrunner

import (
	"strings"
	"time"

	"github.com/hashicorp/nomad/nomad/structs"
	"github.com/hashicorp/nomad/plugins/drivers"
)

// InspectTask does not take a caller context. Do not tie kill, shutdown or
// collection of the real exit to the Docker client's HTTP timeout.
func inspectStartupHandle(h *DriverHandle) <-chan bool {
	ready := make(chan bool, 1)
	go func() {
		s, err := h.driver.InspectTask(h.ID())
		ready <- err == nil && s != nil && s.ID == h.ID() && s.State == drivers.TaskStateRunning
	}()
	return ready
}

func (tr *TaskRunner) waitTaskResult(h *DriverHandle, exited <-chan *drivers.ExitResult) (*drivers.ExitResult, bool) {
	var recheck <-chan time.Time
	var inspected <-chan bool
	pending := func() bool { return tr.getDriverHandle() == h && tr.TaskState().State == structs.TaskStatePending }
	if startupOnlyVaultEnv(tr.Task(), tr.Alloc()) && pending() {
		// The agent can stop after persisting the handle but before persisting
		// Running. A single failed inspection must not leave a live task pending.
		inspected = inspectStartupHandle(h)
	}
	for {
		select {
		case <-tr.killCtx.Done():
			return tr.handleKill(exited), false
		case <-tr.shutdownCtx.Done():
			return nil, true
		case result := <-exited:
			return result, false
		case running := <-inspected:
			inspected = nil
			if pending() {
				if running {
					tr.UpdateState(structs.TaskStateRunning, nil)
				} else {
					recheck = time.After(2 * time.Second)
				}
			}
		case <-recheck:
			recheck = nil
			if pending() {
				inspected = inspectStartupHandle(h)
			}
		}
	}
}

// Limit the backport to process-only ENV. A service registration, token
// consumer or watched template still needs the usual restore hooks.
func startupOnlyVaultEnv(t *structs.Task, a *structs.Allocation) bool {
	if t == nil || a == nil || a.Job == nil || (t.Driver != "docker" && t.Driver != "raw_exec") {
		return false
	}
	v := t.Vault
	if v == nil || !v.AllowTokenExpiration || v.Env || !v.DisableFile || v.ChangeMode != structs.VaultChangeModeNoop {
		return false
	}
	g := a.Job.LookupTaskGroup(a.TaskGroup)
	if g == nil || len(g.Services) != 0 || len(t.Services) != 0 || len(t.Secrets) != 0 || len(t.Artifacts) != 0 {
		return false
	}
	hasEnv := false
	for _, tmpl := range t.Templates {
		if tmpl == nil || !tmpl.Once || tmpl.ChangeMode != structs.TemplateChangeModeNoop || tmpl.SourcePath != "" {
			return false
		}
		if tmpl.Envvars {
			hasEnv = true
		} else {
			left := tmpl.LeftDelim
			if left == "" {
				left = "{{"
			}
			if strings.Contains(tmpl.EmbeddedTmpl, left) {
				return false
			}
		}
	}
	return hasEnv
}
