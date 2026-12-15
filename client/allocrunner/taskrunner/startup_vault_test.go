// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: BUSL-1.1

package taskrunner

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hashicorp/nomad/client/allocdir"
	"github.com/hashicorp/nomad/client/allocrunner/interfaces"
	"github.com/hashicorp/nomad/client/state"
	"github.com/hashicorp/nomad/client/vaultclient"
	"github.com/hashicorp/nomad/client/widmgr"
	"github.com/hashicorp/nomad/helper/testlog"
	"github.com/hashicorp/nomad/nomad/mock"
	"github.com/hashicorp/nomad/nomad/structs"
	"github.com/hashicorp/nomad/plugins/drivers"
)

func startupVaultFixture() (*structs.Allocation, *structs.Task) {
	a := mock.MinAlloc()
	task := a.Job.TaskGroups[0].Tasks[0]
	task.Driver = "docker"
	task.Vault = &structs.Vault{Cluster: structs.VaultDefaultCluster, DisableFile: true, AllowTokenExpiration: true, ChangeMode: structs.VaultChangeModeNoop}
	task.Templates = []*structs.Template{
		{Once: true, ChangeMode: "noop", DestPath: "local/supervisord.conf", EmbeddedTmpl: "[supervisord]"},
		{Once: true, ChangeMode: "noop", Envvars: true, DestPath: "secrets/supervisor.env", EmbeddedTmpl: `X={{ with secret "kv/x" }}{{ .Data.x }}{{ end }}`},
	}
	return a, task
}

func TestStartupVaultBounds(t *testing.T) {
	a, task := startupVaultFixture()
	if !startupOnlyVaultEnv(task, a) || startupOnlyVaultEnv(nil, a) || startupOnlyVaultEnv(task, nil) {
		t.Fatal("invalid eligibility for startup-only ENV")
	}
	for name, edit := range map[string]func(*structs.Task, *structs.TaskGroup){
		"no vault":     func(t *structs.Task, _ *structs.TaskGroup) { t.Vault = nil },
		"renew":        func(t *structs.Task, _ *structs.TaskGroup) { t.Vault.AllowTokenExpiration = false },
		"expose env":   func(t *structs.Task, _ *structs.TaskGroup) { t.Vault.Env = true },
		"expose file":  func(t *structs.Task, _ *structs.TaskGroup) { t.Vault.DisableFile = false },
		"rotate token": func(t *structs.Task, _ *structs.TaskGroup) { t.Vault.ChangeMode = "restart" },
		"watched TLS": func(t *structs.Task, _ *structs.TaskGroup) {
			t.Templates[0].Once = false
			t.Templates[0].ChangeMode = "signal"
		},
		"watched noop":   func(t *structs.Task, _ *structs.TaskGroup) { t.Templates[1].Once = false },
		"file templated": func(t *structs.Task, _ *structs.TaskGroup) { t.Templates[0].EmbeddedTmpl = `{{secret "x"}}` },
		"other delimiter": func(t *structs.Task, _ *structs.TaskGroup) {
			t.Templates[0].LeftDelim = "[["
			t.Templates[0].EmbeddedTmpl = `[[ key "x" ]]`
		},
		"source on disk":   func(t *structs.Task, _ *structs.TaskGroup) { t.Templates[1].SourcePath = "local/source" },
		"files only":       func(t *structs.Task, _ *structs.TaskGroup) { t.Templates = t.Templates[:1] },
		"missing template": func(t *structs.Task, _ *structs.TaskGroup) { t.Templates[0] = nil },
		"task service":     func(t *structs.Task, _ *structs.TaskGroup) { t.Services = []*structs.Service{{}} },
		"group service":    func(_ *structs.Task, g *structs.TaskGroup) { g.Services = []*structs.Service{{}} },
		"artifact":         func(t *structs.Task, _ *structs.TaskGroup) { t.Artifacts = []*structs.TaskArtifact{{}} },
		"secret provider":  func(t *structs.Task, _ *structs.TaskGroup) { t.Secrets = []*structs.Secret{{}} },
		"other driver":     func(t *structs.Task, _ *structs.TaskGroup) { t.Driver = "java" },
	} {
		t.Run(name, func(t *testing.T) {
			a, task := startupVaultFixture()
			edit(task, a.Job.TaskGroups[0])
			if startupOnlyVaultEnv(task, a) {
				t.Fatal("unexpectedly changed existing Vault/renderer behavior")
			}
		})
	}
}

func TestStartupVaultFreshEachStart(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	w := widmgr.NewMockIdentityManager()
	w.SetIdentity(structs.WIHandle{IdentityName: "vault_default", WorkloadIdentifier: "t"}, &structs.SignedWorkloadIdentity{})
	client := vaultclient.NewMockVaultClient()
	for _, value := range []string{"first", "second"} {
		client.On("DeriveTokenWithJWT", ctx, vaultclient.JWTLoginRequest{}).Return(value, true, 30, nil).Once()
	}
	_, task := startupVaultFixture()
	updater := &vaultTokenUpdaterMock{}
	h := setupTestVaultHook(t, &vaultHookConfig{widmgr: w, vaultBlock: task.Vault, updater: updater}, client)
	dir := &allocdir.TaskDir{SecretsDir: t.TempDir(), PrivateDir: t.TempDir()}
	old := filepath.Join(dir.PrivateDir, vaultTokenFile)
	if err := os.WriteFile(old, []byte("already expired"), 0600); err != nil {
		t.Fatal(err)
	}
	req := &interfaces.TaskPrestartRequest{Task: h.task, TaskDir: dir, FreshStartupVault: true}
	for _, want := range []string{"first", "second"} {
		if err := h.Prestart(ctx, req, nil); err != nil {
			t.Fatal(err)
		}
		if updater.currentToken != want {
			t.Fatal("used a prior login at process start")
		}
		if b, err := os.ReadFile(old); err != nil || string(b) != "already expired" {
			t.Fatal("unexpected spill or rewrite of private token")
		}
		if _, err := os.Stat(filepath.Join(dir.SecretsDir, vaultTokenFile)); !os.IsNotExist(err) {
			t.Fatal("exposed a token to the task")
		}
	}
	client.AssertExpectations(t)
}

func TestStartupVaultRecoveredDriver(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status *drivers.TaskStatus
		err    error
		want   string
	}{
		{"running", &drivers.TaskStatus{ID: "old", State: drivers.TaskStateRunning}, nil, structs.TaskStateRunning},
		{"exited", &drivers.TaskStatus{ID: "old", State: drivers.TaskStateExited}, nil, structs.TaskStatePending},
		{"other ID", &drivers.TaskStatus{ID: "another", State: drivers.TaskStateRunning}, nil, structs.TaskStatePending},
		{"absent", nil, drivers.ErrTaskNotFound, structs.TaskStatePending},
		{"inspection failed", nil, errors.New("inspect"), structs.TaskStatePending},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, task := startupVaultFixture()
			calls := 0
			d := &drivers.MockDriverPlugin{InspectTaskFn: func(id string) (*drivers.TaskStatus, error) {
				if id != "old" {
					t.Fatal("inspected a different task")
				}
				calls++
				return tc.status, tc.err
			}}
			l := testlog.HCLogger(t)
			tr := &TaskRunner{alloc: a, allocID: a.ID, task: task, taskName: task.Name, logger: l,
				state: &structs.TaskState{State: structs.TaskStatePending}, stateDB: state.NewMemDB(l), stateUpdater: NewMockTaskStateUpdater(),
				handle: &DriverHandle{driver: d, taskID: "old"}}
			if err := tr.runDriver(); err != nil || calls != 0 {
				t.Fatal("reattach tried to start or synchronously inspect a task")
			}
			if got := <-inspectStartupHandle(tr.handle); got != (tc.want == structs.TaskStateRunning) || calls != 1 {
				t.Fatalf("calls=%d running=%t", calls, got)
			}
		})
	}
}

func TestStartupVaultRetryPendingHandle(t *testing.T) {
	a, task := startupVaultFixture()
	l := testlog.HCLogger(t)
	u := NewMockTaskStateUpdater()
	calls := 0
	d := &drivers.MockDriverPlugin{InspectTaskFn: func(id string) (*drivers.TaskStatus, error) {
		calls++
		if calls == 1 {
			return nil, errors.New("driver temporarily unavailable")
		}
		return &drivers.TaskStatus{ID: id, State: drivers.TaskStateRunning}, nil
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	tr := &TaskRunner{alloc: a, allocID: a.ID, task: task, taskName: task.Name, logger: l,
		state: &structs.TaskState{State: structs.TaskStatePending}, stateDB: state.NewMemDB(l), stateUpdater: u,
		handle: &DriverHandle{driver: d, taskID: "old"}, killCtx: t.Context(), shutdownCtx: ctx}
	if err := tr.runDriver(); err != nil || tr.TaskState().State != structs.TaskStatePending {
		t.Fatal("unconfirmed handle marked running")
	}
	exited := make(chan *drivers.ExitResult, 1)
	done := make(chan bool, 1)
	result := &drivers.ExitResult{ExitCode: 42}
	go func() {
		got, stopped := tr.waitTaskResult(tr.handle, exited)
		done <- !stopped && got == result
	}()
	select {
	case <-u.ch:
		if tr.TaskState().State != structs.TaskStateRunning {
			t.Fatal("same live process still pending")
		}
	case <-ctx.Done():
		t.Fatal("no retry while original process remained alive")
	}
	exited <- result
	if !<-done || calls != 2 {
		t.Fatal("did not collect the original handle's exit")
	}
}

func TestStartupVaultHungInspection(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		a, task := startupVaultFixture()
		entered, release := make(chan struct{}), make(chan struct{})
		d := &drivers.MockDriverPlugin{InspectTaskFn: func(id string) (*drivers.TaskStatus, error) {
			close(entered)
			<-release
			return &drivers.TaskStatus{ID: id, State: drivers.TaskStateRunning}, nil
		}}
		ctx, cancel := context.WithCancel(t.Context())
		l := testlog.HCLogger(t)
		tr := &TaskRunner{alloc: a, task: task, logger: l, state: &structs.TaskState{State: structs.TaskStatePending},
			handle: &DriverHandle{driver: d, taskID: "old"}, killCtx: t.Context(), shutdownCtx: ctx}
		exited := make(chan *drivers.ExitResult, 1)
		done := make(chan bool, 1)
		want := &drivers.ExitResult{ExitCode: 7}
		go func() {
			r, stopped := tr.waitTaskResult(tr.handle, exited)
			done <- (shutdown && stopped && r == nil) || (!shutdown && !stopped && r == want)
		}()
		<-entered
		if shutdown {
			cancel()
		} else {
			exited <- want
		}
		select {
		case ok := <-done:
			close(release)
			cancel()
			if !ok || tr.TaskState().State != structs.TaskStatePending {
				t.Fatal("late inspection changed the outcome")
			}
		case <-time.After(time.Second):
			close(release)
			cancel()
			t.Fatal("inspection blocked exit or shutdown")
		}
	}
}
