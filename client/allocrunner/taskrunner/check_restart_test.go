// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: BUSL-1.1

package taskrunner

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hashicorp/nomad/client/allocrunner/interfaces"
	"github.com/hashicorp/nomad/client/allocrunner/taskrunner/restarts"
	"github.com/hashicorp/nomad/client/serviceregistration"
	"github.com/hashicorp/nomad/client/state"
	"github.com/hashicorp/nomad/helper/testlog"
	"github.com/hashicorp/nomad/nomad/structs"
	"github.com/hashicorp/nomad/plugins/drivers"
)

type failingCheck struct{}

func (failingCheck) Get() (map[string]string, error) {
	return map[string]string{"check": string(structs.CheckFailure)}, nil
}

type slowDeregister struct{ delay time.Duration }

func (slowDeregister) Name() string { return "deregister" }

func (s slowDeregister) PreKilling(context.Context, *interfaces.TaskPreKillRequest, *interfaces.TaskPreKillResponse) error {
	time.Sleep(s.delay)
	return nil
}

type checkRestartDriver struct {
	drivers.DriverPlugin
	exit  chan *drivers.ExitResult
	wait  context.Context
	stops atomic.Int32
}

func (d *checkRestartDriver) WaitTask(ctx context.Context, _ string) (<-chan *drivers.ExitResult, error) {
	d.wait = ctx
	return d.exit, nil
}

func (d *checkRestartDriver) StopTask(string, time.Duration, string) error {
	d.stops.Add(1)
	return nil
}

func TestTaskRunner_CheckRestartDrain(t *testing.T) {
	for _, tc := range []struct {
		name              string
		deregister, delay time.Duration
		cancel, exit      bool
	}{
		{name: "slow deregistration", deregister: 22 * time.Second, delay: 5 * time.Second},
		{name: "long shutdown delay", delay: 15 * time.Second},
		{name: "watcher stopped", delay: time.Second, cancel: true},
		{name: "task exited", delay: time.Second, exit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				logger := testlog.HCLogger(t)
				driver := &checkRestartDriver{exit: make(chan *drivers.ExitResult)}
				task := &structs.Task{Name: "task", ShutdownDelay: tc.delay}
				tr := &TaskRunner{
					logger:           logger,
					task:             task,
					alloc:            &structs.Allocation{},
					state:            &structs.TaskState{State: structs.TaskStateRunning},
					stateDB:          state.NewMemDB(logger),
					stateUpdater:     NewMockTaskStateUpdater(),
					maxEvents:        defaultMaxEvents,
					restartTracker:   restarts.NewRestartTracker(&structs.RestartPolicy{}, structs.JobTypeService, nil),
					runnerHooks:      []interfaces.TaskHook{slowDeregister{tc.deregister}},
					shutdownDelayCtx: t.Context(),
					handle:           NewDriverHandle(driver, "running", task, time.Second, nil),
				}
				w := serviceregistration.NewCheckWatcher(logger, failingCheck{})
				go w.Run(ctx)
				w.Watch("alloc", task.Name, "check", &structs.ServiceCheck{
					Name: "check", Interval: time.Second, CheckRestart: &structs.CheckRestart{Limit: 1},
				}, tr)
				synctest.Wait()
				// The first poll triggers the restart. Allow the pre-kill hook to finish.
				time.Sleep(time.Second + tc.deregister)
				synctest.Wait()
				if driver.wait == nil || driver.stops.Load() != 0 {
					t.Fatal("expected to be draining the original task")
				}
				if tc.cancel || tc.exit {
					if tc.cancel {
						cancel()
					} else {
						close(driver.exit)
					}
					time.Sleep(tc.delay + time.Second)
					synctest.Wait()
					if driver.stops.Load() != 0 || driver.wait.Err() == nil {
						t.Fatal("restart did not release its wait without stopping the task")
					}
					return
				}
				time.Sleep(tc.delay - time.Nanosecond)
				synctest.Wait()
				if driver.stops.Load() != 0 {
					t.Fatal("stopped the task before shutdown_delay elapsed")
				}
				time.Sleep(time.Nanosecond)
				synctest.Wait()
				if n := driver.stops.Load(); n != 1 {
					t.Fatalf("StopTask called %d times, task state %q", n, tr.TaskState().State)
				}
				// A driver which never reports exit must not hold the watcher forever.
				time.Sleep(10 * time.Second)
				synctest.Wait()
				if driver.wait.Err() == nil {
					t.Fatal("driver wait was not canceled")
				}
			})
		})
	}
}
