package service

import (
	"context"
	"strings"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/store"
)

// RemoteTaskService is the transport-agnostic, DI-injectable core domain
// service governing tenant-scoped remote task workstream and execution-attempt
// persistence as well as active per-workclass concurrency accounting.
type RemoteTaskService struct {
	store store.TenantTxRunner
}

// NewRemoteTaskService constructs a RemoteTaskService backed by st.
func NewRemoteTaskService(st store.TenantTxRunner) *RemoteTaskService {
	return &RemoteTaskService{store: st}
}

func (s *RemoteTaskService) checkStore() error {
	if s == nil || s.store == nil {
		return domain.NewError(domain.ErrCodeStoreClosed, "execution store is not configured")
	}
	return nil
}

// RecordDispatchedTask persists a dispatched task's Workstream and its initial
// ExecutionAttempt atomically within one tenant transaction.
func (s *RemoteTaskService) RecordDispatchedTask(
	ctx context.Context,
	tid domain.TenantID,
	ws domain.Workstream,
	attempt domain.ExecutionAttempt,
) (domain.Workstream, error) {
	if err := s.checkStore(); err != nil {
		return domain.Workstream{}, err
	}
	var out domain.Workstream
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var txErr error
		out, txErr = repos.Execution.UpsertWorkstream(ctx, ws)
		if txErr != nil {
			return txErr
		}
		_, txErr = repos.Execution.CreateExecutionAttempt(ctx, attempt)
		return txErr
	}); err != nil {
		return domain.Workstream{}, err
	}
	return out, nil
}

// UpdateTaskWorkstream upserts status and metadata changes on a task's
// Workstream within a tenant transaction.
func (s *RemoteTaskService) UpdateTaskWorkstream(
	ctx context.Context,
	tid domain.TenantID,
	ws domain.Workstream,
) (domain.Workstream, error) {
	if err := s.checkStore(); err != nil {
		return domain.Workstream{}, err
	}
	var out domain.Workstream
	if err := s.store.WithTx(ctx, tid, func(repos store.Repos) error {
		var txErr error
		out, txErr = repos.Execution.UpsertWorkstream(ctx, ws)
		return txErr
	}); err != nil {
		return domain.Workstream{}, err
	}
	return out, nil
}

// ListTaskWorkstreams lists tenant-scoped Workstreams matching filter.
func (s *RemoteTaskService) ListTaskWorkstreams(
	ctx context.Context,
	tid domain.TenantID,
	filter store.WorkstreamFilter,
) ([]domain.Workstream, error) {
	if err := s.checkStore(); err != nil {
		return nil, err
	}
	var rows []domain.Workstream
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		rows, err = repos.Execution.ListWorkstreams(ctx, filter)
		return err
	}); err != nil {
		return nil, err
	}
	return rows, nil
}

// GetTaskWorkstream fetches a tenant-scoped Workstream by task ID.
func (s *RemoteTaskService) GetTaskWorkstream(
	ctx context.Context,
	tid domain.TenantID,
	taskID string,
) (domain.Workstream, error) {
	if err := s.checkStore(); err != nil {
		return domain.Workstream{}, err
	}
	cleanID := strings.TrimSpace(taskID)
	if cleanID == "" {
		return domain.Workstream{}, domain.NewError(domain.ErrCodeValidation, "task_id is required")
	}
	var ws domain.Workstream
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		ws, err = repos.Execution.GetWorkstream(ctx, cleanID)
		return err
	}); err != nil {
		return domain.Workstream{}, err
	}
	return ws, nil
}

// CountActiveWorkClassTasks returns the number of non-terminal remote tasks
// currently active in tid for workclass ID wcID.
func (s *RemoteTaskService) CountActiveWorkClassTasks(
	ctx context.Context,
	tid domain.TenantID,
	wcID string,
) (int, error) {
	if err := s.checkStore(); err != nil {
		return 0, err
	}
	var rows []domain.Workstream
	if err := s.store.Read(ctx, tid, func(repos store.Repos) error {
		var err error
		rows, err = repos.Execution.ListWorkstreams(ctx, store.WorkstreamFilter{})
		return err
	}); err != nil {
		return 0, err
	}
	count := 0
	for _, row := range rows {
		if !isRemoteTaskMeta(row.Metadata) {
			continue
		}
		if stringFromMeta(row.Metadata, "workclass_id") == wcID && !domain.IsTerminalWorkstreamStatus(row.Status) {
			count++
		}
	}
	return count, nil
}

func isRemoteTaskMeta(meta map[string]any) bool {
	if meta == nil {
		return false
	}
	b, _ := meta["remote_task"].(bool)
	return b
}

func stringFromMeta(meta map[string]any, key string) string {
	if meta == nil {
		return ""
	}
	s, _ := meta[key].(string)
	return strings.TrimSpace(s)
}
