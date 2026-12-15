// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: BUSL-1.1

package taskrunner

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hashicorp/nomad/client/allocdir"
	"github.com/hashicorp/nomad/client/allocrunner/hookstats"
	"github.com/hashicorp/nomad/client/allocrunner/interfaces"
	trstate "github.com/hashicorp/nomad/client/allocrunner/taskrunner/state"
	trtesting "github.com/hashicorp/nomad/client/allocrunner/taskrunner/testing"
	"github.com/hashicorp/nomad/client/config"
	"github.com/hashicorp/nomad/client/taskenv"
	"github.com/hashicorp/nomad/client/vaultclient"
	"github.com/hashicorp/nomad/client/widmgr"
	"github.com/hashicorp/nomad/helper/testlog"
	"github.com/hashicorp/nomad/nomad/structs"
	"github.com/hashicorp/nomad/plugins/drivers"
	"github.com/shoenig/test/must"
	"github.com/stretchr/testify/mock"
)

type blockedTemplate struct {
	t    *testing.T
	exit chan *drivers.ExitResult
}

func (*blockedTemplate) Name() string { return templateHookName }

func (h *blockedTemplate) Prestart(ctx context.Context, _ *interfaces.TaskPrestartRequest, _ *interfaces.TaskPrestartResponse) error {
	h.exit <- &drivers.ExitResult{ExitCode: 0}
	select {
	case <-ctx.Done():
	case <-time.After(time.Minute):
		h.t.Fatal("still rendering after Docker exited")
	}
	return nil
}

func TestTaskRunner_RecoveredDockerExitDuringTemplate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		exit := make(chan *drivers.ExitResult, 1)
		driver := &drivers.MockDriverPlugin{WaitTaskFn: func(context.Context, string) (<-chan *drivers.ExitResult, error) {
			return exit, nil
		}}
		tr := &TaskRunner{
			alloc: &structs.Allocation{}, killCtx: t.Context(), shutdownCtx: t.Context(),
			task:             &structs.Task{Driver: "docker"},
			handle:           &DriverHandle{driver: driver, taskID: "existing"},
			runnerHooks:      []interfaces.TaskHook{&blockedTemplate{t: t, exit: exit}},
			clientConfig:     &config.Config{},
			envBuilder:       taskenv.NewEmptyBuilder(),
			logger:           testlog.HCLogger(t),
			localState:       trstate.NewLocalState(),
			hookStatsHandler: hookstats.NewNoOpHandler(),
		}
		must.ErrorIs(t, tr.prestart(), errWaitRecoveredTask)
		must.Eq(t, "existing", tr.getDriverHandle().ID())
		must.Nil(t, tr.localState.Hooks[templateHookName])
	})
}

func TestVaultHook_ExitDuringAuthentication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := widmgr.NewMockIdentityManager()
		w.SetIdentity(structs.WIHandle{IdentityName: "vault_default", WorkloadIdentifier: "t"}, &structs.SignedWorkloadIdentity{})
		client := vaultclient.NewMockVaultClient()
		v := &structs.Vault{Cluster: structs.VaultDefaultCluster, AllowTokenExpiration: true,
			DisableFile: true, ChangeMode: structs.VaultChangeModeNoop}
		exit := make(chan *drivers.ExitResult, 1)
		driver := &drivers.MockDriverPlugin{WaitTaskFn: func(context.Context, string) (<-chan *drivers.ExitResult, error) {
			return exit, nil
		}}
		tr := &TaskRunner{
			alloc: &structs.Allocation{}, killCtx: t.Context(), shutdownCtx: t.Context(),
			handle:       &DriverHandle{driver: driver, taskID: "existing"},
			clientConfig: &config.Config{}, envBuilder: taskenv.NewEmptyBuilder(),
			logger: testlog.HCLogger(t), localState: trstate.NewLocalState(),
			hookStatsHandler: hookstats.NewNoOpHandler(),
		}
		h := setupTestVaultHook(t, &vaultHookConfig{vaultBlock: v, widmgr: w, lifecycle: tr}, client)
		h.task.Driver = "docker"
		h.task.Templates = []*structs.Template{{ChangeMode: "signal", ChangeSignal: "SIGHUP", EmbeddedTmpl: `{{secret "kv/data/test"}}`}}
		tr.task = h.task
		tr.runnerHooks = []interfaces.TaskHook{h}
		client.On("DeriveTokenWithJWT", mock.Anything, vaultclient.JWTLoginRequest{}).
			Run(func(mock.Arguments) { exit <- &drivers.ExitResult{} }).
			Return("", false, 0, errors.New("permission denied")).Once()
		must.ErrorIs(t, tr.prestart(), errWaitRecoveredTask)
		client.AssertExpectations(t)
		must.Eq(t, "existing", tr.getDriverHandle().ID())
	})
}

func TestVaultHook_ResumeWatchBounds(t *testing.T) {
	v := &structs.Vault{AllowTokenExpiration: true, DisableFile: true, ChangeMode: structs.VaultChangeModeNoop}
	reload := &structs.Template{ChangeMode: structs.TemplateChangeModeSignal, ChangeSignal: "SIGHUP", EmbeddedTmpl: `{{secret "kv/data/test"}}`}
	config := &structs.Template{ChangeMode: structs.TemplateChangeModeRestart, EmbeddedTmpl: `id={{ env "NOMAD_ALLOC_ID" }}`}
	h := &vaultHook{vaultBlock: v, task: &structs.Task{Driver: "docker", Templates: []*structs.Template{reload, config}}}
	must.True(t, h.freshWatchLogin())
	config.EmbeddedTmpl = `{{ with secret "auth/token/lookup-self" }}{{ .Data.creation_time }}{{ end }}`
	must.False(t, h.freshWatchLogin())
	config.EmbeddedTmpl = "plain"
	must.True(t, h.freshWatchLogin())
	config.SourcePath = "local/config"
	must.False(t, h.freshWatchLogin())
	config.SourcePath = ""
	config.ChangeMode = structs.TemplateChangeModeScript
	must.False(t, h.freshWatchLogin())
}

func TestVaultHook_ResumeWatch(t *testing.T) {
	dir := &allocdir.TaskDir{PrivateDir: t.TempDir(), SecretsDir: t.TempDir()}
	synctest.Test(t, func(t *testing.T) {
		w := widmgr.NewMockIdentityManager()
		w.SetIdentity(structs.WIHandle{IdentityName: "vault_default", WorkloadIdentifier: "t"}, &structs.SignedWorkloadIdentity{})
		client := vaultclient.NewMockVaultClient()
		life := trtesting.NewMockTaskHooks()
		life.HasHandle = true
		updater := &vaultTokenUpdaterMock{}
		v := &structs.Vault{Cluster: structs.VaultDefaultCluster, AllowTokenExpiration: true,
			DisableFile: true, ChangeMode: structs.VaultChangeModeNoop}
		h := setupTestVaultHook(t, &vaultHookConfig{vaultBlock: v, widmgr: w, lifecycle: life, updater: updater}, client)
		h.task.Driver = "docker"
		h.task.Templates = []*structs.Template{{ChangeMode: "signal", ChangeSignal: "SIGHUP", EmbeddedTmpl: `{{secret "kv/data/test"}}`}}
		h.task.RestartPolicy = &structs.RestartPolicy{RenderTemplates: true}
		client.On("DeriveTokenWithJWT", mock.Anything, vaultclient.JWTLoginRequest{}).
			Return("", false, 0, errors.New("permission denied")).Once()
		client.On("DeriveTokenWithJWT", mock.Anything, vaultclient.JWTLoginRequest{}).
			Return("new-login", true, 30, nil).Once()
		req := &interfaces.TaskPrestartRequest{Task: h.task, TaskDir: dir}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		err := h.Prestart(ctx, req, nil)
		select {
		case <-life.KillCh:
			t.Fatal("authentication failure killed the recovered task")
		default:
		}
		must.NoError(t, err)
		must.Eq(t, "new-login", h.watchToken)
		must.Eq(t, "", updater.currentToken)
		must.Eq(t, 0, updater.broadcasts)
		life.HasHandle = false
		h.task.RestartPolicy.RenderTemplates = false
		must.NoError(t, h.Prestart(ctx, req, nil))
		client.AssertNumberOfCalls(t, "DeriveTokenWithJWT", 2)
	})
}
