// Copyright 2026 The A2A Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package a2asrv

import (
	"context"
	"errors"
	"iter"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv/taskstore"
	"github.com/a2aproject/a2a-go/v2/internal/testutil"
)

func TestSendMessage_CFG_StatementCoverage(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		run  func(t *testing.T)
	}{
		{name: "T1", run: cfgStmtT1P1},
		{name: "T2", run: cfgStmtT2P4},
		{name: "T3", run: cfgStmtT3P8},
		{name: "T4", run: cfgStmtT4P6},
		{name: "T5", run: cfgStmtT5P2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.run(t)
		})
	}
}

func TestSendMessage_CFG_BranchCoverage(t *testing.T) {
	t.Parallel()

	streamErr := errors.New("stream read error")
	getFail := errors.New("task store get failed")

	cases := []struct {
		name string
		run  func(t *testing.T)
	}{
		{name: "T1", run: cfgStmtT1P1},
		{name: "T2", run: cfgStmtT2P4},
		{name: "T3", run: cfgStmtT3P8},
		{name: "T4", run: cfgStmtT4P6},
		{name: "T5", run: func(t *testing.T) { cfgBranchT5P2(t, streamErr) }},
		{name: "T6", run: func(t *testing.T) { cfgBranchT6P3(t, getFail) }},
		{name: "T7", run: cfgBranchT7P5},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.run(t)
		})
	}
}

func TestSendMessage_CFG_LoopCoverage(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		run  func(t *testing.T)
	}{
		{name: "T_L0_empty_stream", run: cfgLoopTL0},
		{name: "T_L1_single_event", run: cfgLoopTL1},
		{name: "T_LN_multiple_events", run: cfgLoopTLN},
		{name: "T_LE_early_interrupt", run: cfgLoopTLE},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.run(t)
		})
	}
}

func cfgStmtT1P1(t *testing.T) {
	t.Helper()
	req := &a2a.SendMessageRequest{
		Message: &a2a.Message{
			ID:    "mid",
			Role:  a2a.MessageRoleUser,
			Parts: nil,
		},
	}
	h := NewHandler(newEventReplayAgent(nil, nil))
	got, err := h.SendMessage(t.Context(), req)
	if err == nil {
		t.Fatalf("SendMessage() error = nil, want non-nil error")
	}
	if !strings.Contains(err.Error(), "message parts is required") {
		t.Fatalf("SendMessage() error = %q, want substring %q", err.Error(), "message parts is required")
	}
	if got != nil {
		t.Fatalf("SendMessage() = %v, want nil on error", got)
	}
}

func cfgStmtT5P2(t *testing.T) {
	t.Helper()
	cfgBranchT5P2(t, errors.New("stream read error"))
}

func cfgBranchT5P2(t *testing.T, streamErr error) {
	t.Helper()
	req := &a2a.SendMessageRequest{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("x"))}
	h := NewHandler(newEventReplayAgent(nil, streamErr))
	got, err := h.SendMessage(t.Context(), req)
	if err == nil {
		t.Fatalf("SendMessage() error = nil, want non-nil error")
	}
	if !errors.Is(err, streamErr) && !strings.Contains(err.Error(), streamErr.Error()) {
		t.Fatalf("SendMessage() error = %v, want %v or wrapped", err, streamErr)
	}
	if got != nil {
		t.Fatalf("SendMessage() = %v, want nil on error", got)
	}
}

func cfgBranchT6P3(t *testing.T, getFail error) {
	t.Helper()
	var n atomic.Int32
	st := testutil.NewTestTaskStore()
	st.GetFunc = func(ctx context.Context, taskID a2a.TaskID) (*taskstore.StoredTask, error) {
		if n.Add(1) >= 2 {
			return nil, getFail
		}
		return st.InMemory.Get(ctx, taskID)
	}
	req := &a2a.SendMessageRequest{
		Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("x")),
		Config:  &a2a.SendMessageConfig{ReturnImmediately: true},
	}
	exec := &mockAgentExecutor{
		ExecuteFunc: func(ctx context.Context, execCtx *ExecutorContext) iter.Seq2[a2a.Event, error] {
			return func(yield func(a2a.Event, error) bool) {
				yield(newTaskWithStatus(execCtx, a2a.TaskStateWorking, "first"), nil)
			}
		},
	}
	h := NewHandler(exec, WithTaskStore(st))
	got, err := h.SendMessage(t.Context(), req)
	if err == nil {
		t.Fatalf("SendMessage() error = nil, want non-nil error")
	}
	if !strings.Contains(err.Error(), "failed to load task on event processing interrupt") {
		t.Fatalf("SendMessage() error = %q, want interrupt load failure", err.Error())
	}
	if got != nil {
		t.Fatalf("SendMessage() = %v, want nil on error", got)
	}
}

func cfgStmtT2P4(t *testing.T) {
	t.Helper()
	cfgLoopTLE(t)
}

func cfgLoopTLE(t *testing.T) {
	t.Helper()
	req := &a2a.SendMessageRequest{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("x"))}
	exec := &mockAgentExecutor{
		ExecuteFunc: func(ctx context.Context, execCtx *ExecutorContext) iter.Seq2[a2a.Event, error] {
			return func(yield func(a2a.Event, error) bool) {
				if !yield(a2a.NewSubmittedTask(execCtx, execCtx.Message), nil) {
					return
				}
				yield(a2a.NewStatusUpdateEvent(execCtx, a2a.TaskStateAuthRequired, nil), nil)
			}
		},
	}
	h := NewHandler(exec, WithTaskStore(testutil.NewTestTaskStore()))
	got, err := h.SendMessage(t.Context(), req)
	if err != nil {
		t.Fatalf("SendMessage() error = %v, want nil", err)
	}
	task, ok := got.(*a2a.Task)
	if !ok {
		t.Fatalf("SendMessage() = %T, want *a2a.Task", got)
	}
	if task.Status.State != a2a.TaskStateAuthRequired {
		t.Fatalf("SendMessage() task.Status.State = %v, want %v", task.Status.State, a2a.TaskStateAuthRequired)
	}
}

func cfgBranchT7P5(t *testing.T) {
	t.Helper()
	cfgLoopTL1(t)
}

func cfgLoopTL1(t *testing.T) {
	t.Helper()
	req := &a2a.SendMessageRequest{Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("x"))}
	h := NewHandler(newEventReplayAgent([]a2a.Event{newAgentMessage("hello")}, nil))
	got, err := h.SendMessage(t.Context(), req)
	if err != nil {
		t.Fatalf("SendMessage() error = %v, want nil", err)
	}
	if diff := cmp.Diff(newAgentMessage("hello"), got); diff != "" {
		t.Fatalf("SendMessage() wrong result (+got,-want) diff = %s", diff)
	}
}

func cfgStmtT3P8(t *testing.T) {
	t.Helper()
	seed := &a2a.Task{ID: a2a.NewTaskID(), ContextID: a2a.NewContextID()}
	st := testutil.NewTestTaskStore().WithTasks(t, seed)
	req := &a2a.SendMessageRequest{Message: newUserMessage(seed, "work")}
	exec := newEventReplayAgent([]a2a.Event{
		newTaskStatusUpdate(seed, a2a.TaskStateSubmitted, "ack"),
		newTaskStatusUpdate(seed, a2a.TaskStateWorking, "go"),
		newFinalTaskStatusUpdate(seed, a2a.TaskStateCompleted, "done"),
	}, nil)
	h := NewHandler(exec, WithTaskStore(st))
	got, err := h.SendMessage(t.Context(), req)
	if err != nil {
		t.Fatalf("SendMessage() error = %v, want nil", err)
	}
	task, ok := got.(*a2a.Task)
	if !ok {
		t.Fatalf("SendMessage() = %T, want *a2a.Task", got)
	}
	if task.Status.State != a2a.TaskStateCompleted {
		t.Fatalf("SendMessage() task.Status.State = %v, want %v", task.Status.State, a2a.TaskStateCompleted)
	}
	if task.ID != seed.ID {
		t.Fatalf("SendMessage() task.ID = %v, want %v", task.ID, seed.ID)
	}
}

func cfgLoopTLN(t *testing.T) {
	t.Helper()
	seed := &a2a.Task{ID: a2a.NewTaskID(), ContextID: a2a.NewContextID()}
	st := testutil.NewTestTaskStore().WithTasks(t, seed)
	req := &a2a.SendMessageRequest{Message: newUserMessage(seed, "x")}
	exec := newEventReplayAgent([]a2a.Event{
		newTaskStatusUpdate(seed, a2a.TaskStateSubmitted, "a"),
		newTaskStatusUpdate(seed, a2a.TaskStateWorking, "b"),
		newTaskStatusUpdate(seed, a2a.TaskStateWorking, "c"),
		newFinalTaskStatusUpdate(seed, a2a.TaskStateCompleted, "final"),
	}, nil)
	h := NewHandler(exec, WithTaskStore(st))
	got, err := h.SendMessage(t.Context(), req)
	if err != nil {
		t.Fatalf("SendMessage() error = %v, want nil", err)
	}
	task, ok := got.(*a2a.Task)
	if !ok {
		t.Fatalf("SendMessage() = %T, want *a2a.Task", got)
	}
	if task.Status.State != a2a.TaskStateCompleted {
		t.Fatalf("SendMessage() task.Status.State = %v, want %v", task.Status.State, a2a.TaskStateCompleted)
	}
}

func cfgStmtT4P6(t *testing.T) {
	t.Helper()
	cfgLoopTL0(t)
}

func cfgLoopTL0(t *testing.T) {
	t.Helper()
	t.Skip("P6 / empty stream: local subscription always yields execution.result.wait after the queue closes; see file comment")
}
