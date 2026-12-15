// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: BUSL-1.1

package taskrunner

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hashicorp/hcl/v2/hcldec"
	"github.com/hashicorp/nomad/client/allocdir"
	"github.com/hashicorp/nomad/client/allocrunner/hookstats"
	"github.com/hashicorp/nomad/client/allocrunner/interfaces"
	"github.com/hashicorp/nomad/client/allocrunner/taskrunner/restarts"
	trstate "github.com/hashicorp/nomad/client/allocrunner/taskrunner/state"
	trtesting "github.com/hashicorp/nomad/client/allocrunner/taskrunner/testing"
	"github.com/hashicorp/nomad/client/config"
	"github.com/hashicorp/nomad/client/state"
	cstructs "github.com/hashicorp/nomad/client/structs"
	"github.com/hashicorp/nomad/client/taskenv"
	"github.com/hashicorp/nomad/client/vaultclient"
	"github.com/hashicorp/nomad/client/widmgr"
	"github.com/hashicorp/nomad/helper/testlog"
	"github.com/hashicorp/nomad/nomad/mock"
	"github.com/hashicorp/nomad/nomad/structs"
	sconfig "github.com/hashicorp/nomad/nomad/structs/config"
	"github.com/hashicorp/nomad/plugins/drivers"
	"github.com/shoenig/test/must"
	testmock "github.com/stretchr/testify/mock"
	"github.com/zclconf/go-cty/cty"
)

func TestVaultHook_CollectExitBeforeConfigDecode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := widmgr.NewMockIdentityManager()
		w.SetIdentity(structs.WIHandle{IdentityName: "vault_default", WorkloadIdentifier: "t"}, &structs.SignedWorkloadIdentity{})
		client := vaultclient.NewMockVaultClient()
		v := &structs.Vault{Cluster: "default", AllowTokenExpiration: true, DisableFile: true, ChangeMode: "noop"}
		a := mock.MinAlloc()
		a.AllocatedResources = &structs.AllocatedResources{}
		start := make(chan struct{})
		close(start)
		exit := make(chan struct{})
		driver := &drivers.MockDriverPlugin{
			WaitTaskFn: func(ctx context.Context, id string) (<-chan *drivers.ExitResult, error) {
				out := make(chan *drivers.ExitResult, 1)
				go func() {
					defer close(out)
					select {
					case <-exit:
						out <- &drivers.ExitResult{ExitCode: 17}
					case <-ctx.Done():
					}
				}()
				return out, nil
			},
			DestroyTaskFn: func(string, bool) error { return nil },
			StopTaskFn:    func(string, time.Duration, string) error { return nil },
		}
		logger := testlog.HCLogger(t)
		shutdown, cancel := context.WithCancel(t.Context())
		defer cancel()
		tr := &TaskRunner{
			alloc: a, allocID: a.ID, taskName: "t", taskDir: &allocdir.TaskDir{},
			taskResources: &structs.AllocatedTaskResources{}, hookResources: &hookResources{},
			allocHookResources: cstructs.NewAllocHookResources(), logmonHookConfig: &logmonHookConfig{},
			taskSchema:          hcldec.ObjectSpec{"force_pull": &hcldec.AttrSpec{Name: "force_pull", Type: cty.Bool}},
			startConditionMetCh: start, killCtx: t.Context(), shutdownCtx: shutdown, waitCh: make(chan struct{}),
			driver: driver, handle: &DriverHandle{driver: driver, taskID: "existing"},
			clientConfig: &config.Config{Node: mock.Node()},
			logger:       logger, localState: trstate.NewLocalState(), hookStatsHandler: hookstats.NewNoOpHandler(),
			state: &structs.TaskState{State: structs.TaskStateRunning}, maxEvents: defaultMaxEvents,
			stateDB: state.NewMemDB(logger), stateUpdater: NewMockTaskStateUpdater(),
			restartTracker: restarts.NewRestartTracker(&structs.RestartPolicy{}, structs.JobTypeService, nil),
		}
		h := setupTestVaultHook(t, &vaultHookConfig{vaultBlock: v, widmgr: w, lifecycle: tr}, client)
		tr.task = h.task
		tr.task.Driver = "docker"
		tr.task.Config = map[string]any{"force_pull": "${PULL_FROM_TEMPLATE}"}
		tr.envBuilder = taskenv.NewBuilder(tr.clientConfig.Node, a, tr.task, "global")
		tr.task.Templates = []*structs.Template{{ChangeMode: "noop", Envvars: true,
			EmbeddedTmpl: `PULL_FROM_TEMPLATE={{with secret "kv/data/task"}}{{.Data.data.pull}}{{end}}`}}
		tr.runnerHooks = []interfaces.TaskHook{h}
		client.On("DeriveTokenWithJWT", testmock.Anything, vaultclient.JWTLoginRequest{}).
			Run(func(testmock.Arguments) { close(exit) }).Return("", false, 0, errors.New("permission denied")).Once()
		go tr.Run()
		synctest.Wait()
		cancel()
		<-tr.waitCh
		client.AssertExpectations(t)
		var collected bool
		for _, e := range tr.TaskState().Events {
			must.NotEq(t, structs.TaskFailedValidation, e.Type)
			if e.Type == structs.TaskNotRestarting {
				must.True(t, collected)
			}
			collected = collected || e.Type == structs.TaskTerminated && e.ExitCode == 17
		}
		must.True(t, collected)
	})
}

func TestVaultHook_CanceledRender(t *testing.T) {
	first, cancel := context.WithCancel(t.Context())
	defer cancel()
	var attempt atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if attempt.Add(1) == 1 {
			cancel()
		}
		fmt.Fprintln(w, `{"data":{"data":{"version":"ready"}}}`)
	}))
	defer server.Close()
	cfg := config.DefaultConfig()
	cfg.TemplateConfig.DisableSandbox = true
	cfg.VaultConfigs = map[string]*sconfig.VaultConfig{"default": {
		Name: "default", Enabled: new(true), Addr: server.URL,
	}}
	a := mock.MinAlloc()
	task := a.Job.TaskGroups[0].Tasks[0]
	task.Driver = "docker"
	task.Vault = &structs.Vault{Cluster: "default", AllowTokenExpiration: true, DisableFile: true, ChangeMode: "noop"}
	dir := t.TempDir()
	dst := filepath.Join(dir, "watched")
	task.Templates = []*structs.Template{{
		DestPath: dst, EmbeddedTmpl: `{{with secret "kv/data/test"}}{{.Data.data.version}}{{end}}`,
		ChangeMode: "noop",
	}}
	h := newTemplateHook(&templateHookConfig{
		alloc: a, logger: testlog.HCLogger(t), lifecycle: trtesting.NewMockTaskHooks(),
		events: &trtesting.MockEmitter{}, templates: task.Templates, clientConfig: cfg,
		envBuilder: taskenv.NewBuilder(mock.Node(), a, task, cfg.Region),
	})
	defer h.Stop(t.Context(), nil, nil)
	req := &interfaces.TaskPrestartRequest{Alloc: a, Task: task, TaskDir: &allocdir.TaskDir{Dir: dir}}
	must.NoError(t, h.Prestart(first, req, nil))
	must.ErrorIs(t, first.Err(), context.Canceled)
	must.Nil(t, h.templateManager)
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	must.NoError(t, h.Prestart(ctx, req, nil))
	must.NoError(t, ctx.Err())
	must.NotNil(t, h.templateManager)
	must.FileContains(t, dst, "ready")
}

func TestVaultHook_WatchScope(t *testing.T) {
	v := &structs.Vault{AllowTokenExpiration: true, DisableFile: true, ChangeMode: "noop"}
	m := &structs.Template{ChangeMode: "signal", ChangeSignal: "SIGHUP",
		EmbeddedTmpl: `{{ with secret "kv/data/service" }}{{ .Data.data.version }}{{ end }}`}
	h := &vaultHook{vaultBlock: v, task: &structs.Task{Driver: "docker", Templates: []*structs.Template{m}}}
	must.True(t, h.freshWatchLogin())
	m.EmbeddedTmpl = `{{ if sprig_has "item" (secrets "kv/metadata/service") }}{{ with secret "kv/data/service/item" }}{{ range $k, $v := .Data.data }}{{ scratch.MapSet "values" $k $v }}{{ end }}{{ end }}{{ end }}`
	must.True(t, h.freshWatchLogin())
	m.ChangeSignal = "SIGKILL"
	must.False(t, h.freshWatchLogin())
	m.ChangeSignal = "SIGHUP"
	for _, body := range []string{
		`{{with secret "auth/token/lookup-self"}}{{.Data.creation_time}}{{end}}`,
		`{{with secret "database/creds/app"}}{{.Data.username}}{{end}}`,
		`{{with secret (env "PATH")}}{{.Data.username}}{{end}}`,
		`{{with secret "kv/data/test" "key=value"}}{{.Data.username}}{{end}}`,
	} {
		m.EmbeddedTmpl = body
		must.False(t, h.freshWatchLogin())
	}
}

func TestVaultHook_WatchNotPublishedToUpdates(t *testing.T) {
	w := widmgr.NewMockIdentityManager()
	w.SetIdentity(structs.WIHandle{IdentityName: "vault_default", WorkloadIdentifier: "t"}, &structs.SignedWorkloadIdentity{})
	client := vaultclient.NewMockVaultClient()
	updater := &vaultTokenUpdaterMock{}
	v := &structs.Vault{Cluster: "default", AllowTokenExpiration: true, DisableFile: true, ChangeMode: "noop"}
	h := setupTestVaultHook(t, &vaultHookConfig{vaultBlock: v, widmgr: w, updater: updater}, client)
	h.task.Driver = "docker"
	h.task.RestartPolicy = &structs.RestartPolicy{RenderTemplates: true}
	h.task.Templates = []*structs.Template{{ChangeMode: "noop", EmbeddedTmpl: `{{secret "kv/data/test"}}`}}
	client.On("DeriveTokenWithJWT", testmock.Anything, vaultclient.JWTLoginRequest{}).Return("renderer", true, 30, nil).Twice()
	for range 2 {
		must.NoError(t, h.Prestart(t.Context(), &interfaces.TaskPrestartRequest{Task: h.task}, nil))
		// An unrelated allocation update can run now, before template prestart.
		must.Eq(t, "", updater.currentToken)
		must.Eq(t, "renderer", h.watchToken)
	}
	client.AssertExpectations(t)
}

func TestVaultHook_WatchExpiresAfterRender(t *testing.T) {
	t.Run("environment", func(t *testing.T) { watchExpiry(t, true) })
	t.Run("short retry budget", func(t *testing.T) { watchExpiry(t, false) })
}

func watchExpiry(t *testing.T, changeEnv bool) {
	var generation atomic.Int32
	tokens := []string{"first", "second", "third"}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/kv/data/test" {
			http.NotFound(w, r)
			return
		}
		n := generation.Load()
		if r.Header.Get("X-Vault-Token") != tokens[n] {
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprintln(w, `{"errors":["2 errors occurred:\n\t* permission denied\n\t* invalid token\n\n"]}`)
			return
		}
		fmt.Fprintf(w, `{"lease_duration":1,"data":{"data":{"version":"v%d"}}}`, n)
	}))
	defer server.Close()
	cfg := config.DefaultConfig()
	cfg.TemplateConfig.DisableSandbox = true
	cfg.TemplateConfig.VaultRetry.Attempts = new(1)
	cfg.TemplateConfig.Wait = &config.WaitConfig{Min: new(10 * time.Millisecond), Max: new(20 * time.Millisecond)}
	cfg.VaultConfigs = map[string]*sconfig.VaultConfig{"default": {
		Name: "default", Enabled: new(true), Addr: server.URL,
	}}
	w := widmgr.NewMockIdentityManager()
	w.SetIdentity(structs.WIHandle{IdentityName: "vault_default", WorkloadIdentifier: "t"}, &structs.SignedWorkloadIdentity{})
	client := vaultclient.NewMockVaultClient()
	for _, token := range tokens {
		client.On("DeriveTokenWithJWT", testmock.Anything, vaultclient.JWTLoginRequest{}).Return(token, true, 1, nil).Once()
	}
	v := &structs.Vault{Cluster: "default", AllowTokenExpiration: true, DisableFile: true, ChangeMode: "noop"}
	vault := setupTestVaultHook(t, &vaultHookConfig{vaultBlock: v, widmgr: w}, client)
	a := mock.MinAlloc()
	dir := t.TempDir()
	dst := filepath.Join(dir, "watched")
	task := vault.task
	task.Driver = "docker"
	task.Templates = []*structs.Template{{
		DestPath: dst, EmbeddedTmpl: `{{with secret "kv/data/test"}}{{.Data.data.version}}{{end}}`,
		ChangeMode: "signal", ChangeSignal: "SIGHUP",
	}}
	profile := filepath.Join(dir, "profile")
	must.NoError(t, os.WriteFile(profile, []byte("original"), 0o644))
	if changeEnv {
		task.Templates = append(task.Templates, &structs.Template{
			DestPath: profile, EmbeddedTmpl: `{{ env "NOMAD_PROFILE" }}`, ChangeMode: "restart",
		})
	}
	life := trtesting.NewMockTaskHooks()
	life.HasHandle = true
	h := newTemplateHook(&templateHookConfig{
		watch: vault, alloc: a, logger: testlog.HCLogger(t), lifecycle: life,
		events: &trtesting.MockEmitter{}, templates: task.Templates, clientConfig: cfg,
		envBuilder: taskenv.NewBuilder(mock.Node(), a, task, cfg.Region),
	})
	defer h.Shutdown()
	h.config.envBuilder.SetTemplateEnv(map[string]string{"NOMAD_PROFILE": "original"})
	req := &interfaces.TaskPrestartRequest{Alloc: a, Task: task, TaskDir: &allocdir.TaskDir{Dir: dir}}
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	must.NoError(t, vault.Prestart(ctx, req, nil))
	must.NoError(t, h.Prestart(ctx, req, nil))
	must.FileContains(t, dst, "v0")
	must.NoError(t, h.Update(ctx, &interfaces.TaskUpdateRequest{}, nil))
	select {
	case <-life.SignalCh:
	case <-ctx.Done():
		t.Fatal("no initial reload")
	}
	if changeEnv {
		h.config.envBuilder.SetTemplateEnv(map[string]string{"NOMAD_PROFILE": "changed"})
	}
	for i := int32(1); i <= 2; i++ {
		generation.Store(i)
		select {
		case <-life.SignalCh:
		case <-life.RestartCh:
			t.Fatal("reauthentication changed the renderer environment")
		case <-life.KillCh:
			t.Fatal("expired renderer login killed the task")
		case <-ctx.Done():
			t.Fatal("no reload after login expiry")
		}
		must.FileContains(t, dst, fmt.Sprintf("v%d", i))
		must.FileContains(t, profile, "original")
	}
	client.AssertExpectations(t)
}
