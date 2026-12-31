package storage

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/provider/cache"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/internal/storagebridge"
	"github.com/floegence/floret/v7/internal/storagecodec"
	"github.com/floegence/floret/v7/storage/spi"
)

const backendDomainNamespace = "floret.domain"

// BackendKernel is the single domain kernel shared by every public Backend.
type BackendKernel struct {
	*sessiontree.BackendRepo
	promptMu         sync.Mutex
	promptBackend    spi.Backend
	pending          map[string]promptBatch
	pendingResponses map[string][]int // offsets into pending, never copies of response records
	promptDeletion   uint64
}

// NewDeferredBackendKernel creates the stable runtime facade before domain
// initialization. Repository methods call waitForReady until InstallBackendRepo
// publishes a fully migrated and verified owner.
func NewDeferredBackendKernel(backend spi.Backend, now func() time.Time, waitForReady func(context.Context) error) (*BackendKernel, error) {
	if backend == nil || now == nil || waitForReady == nil {
		return nil, errors.New("deferred backend kernel requires backend, clock, and readiness gate")
	}
	repo := sessiontree.NewDeferredBackendRepo(backend, now, waitForReady)
	return &BackendKernel{BackendRepo: repo, promptBackend: backend, pending: make(map[string]promptBatch)}, nil
}

// NewCurrentBackendKernelInTransaction installs a v31 thread-scoped owner when
// bounded format checks confirm that both domain and prompt schemas are
// current. It deliberately leaves per-thread validation to first use.
func NewCurrentBackendKernelInTransaction(ctx context.Context, backend spi.Backend, tx spi.ReadTx, now func() time.Time, parentEvents bool) (*BackendKernel, bool, error) {
	if ctx == nil || backend == nil || tx == nil || now == nil {
		return nil, false, errors.New("current backend kernel requires context, backend, transaction, and clock")
	}
	current, err := sessiontree.IsCurrentBackendRepoInTransaction(ctx, tx)
	if err != nil || !current {
		return nil, false, err
	}
	if found, err := storagecodec.RecordExists(tx, backendDomainNamespace, promptStateKey); err != nil {
		return nil, false, err
	} else if found {
		if current, err := storagecodec.NamespaceHasRecords(tx, promptRecordsNamespace); err != nil {
			return nil, false, err
		} else if !current {
			return nil, false, nil
		}
		return nil, false, errors.Join(sessiontree.ErrAuthorityCorrupt, errors.New("mixed prompt storage formats"))
	}
	encoded, err := tx.Get(promptRecordsNamespace, promptSchemaKey)
	if errors.Is(err, spi.ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	var version int
	if err := decodePromptValue(encoded, "prompt_schema", &version); err != nil {
		return nil, false, errors.Join(sessiontree.ErrAuthorityCorrupt, err)
	}
	if version != 2 {
		return nil, false, nil
	}
	repo, current, err := sessiontree.NewCurrentBackendRepoInTransaction(ctx, backend, tx, now, parentEvents)
	if err != nil {
		return nil, false, err
	}
	if !current {
		return nil, false, nil
	}
	return &BackendKernel{BackendRepo: repo, promptBackend: backend, pending: make(map[string]promptBatch)}, true, nil
}

// Historical prompt conversion stays in its storage owner. Once that boundary
// commits, segmented conversation sources prepare independently in the live
// canonical repository rather than loading every historical journal.
func NewPreparingBackendKernelInTransaction(ctx context.Context, backend spi.Backend, tx spi.WriteTx, now func() time.Time, parentEvents bool, progress StartupProgress) (*BackendKernel, bool, error) {
	current, err := sessiontree.IsCurrentBackendRepoInTransaction(ctx, tx)
	if err != nil || !current {
		return nil, false, err
	}
	if err := preparePromptRecords(ctx, tx, true, progress); err != nil {
		return nil, false, err
	}
	if err := verifyPromptRecords(tx); err != nil {
		return nil, false, err
	}
	repo, recognized, err := sessiontree.NewCurrentBackendRepoInTransaction(ctx, backend, tx, now, parentEvents)
	if err != nil || !recognized {
		return nil, false, err
	}
	return &BackendKernel{BackendRepo: repo, promptBackend: backend, pending: make(map[string]promptBatch)}, true, nil
}

func NewFreshBackendKernelInTransaction(ctx context.Context, backend spi.Backend, tx spi.WriteTx, now func() time.Time, parentEvents bool, progress StartupProgress) (*BackendKernel, bool, error) {
	if ctx == nil || backend == nil || tx == nil || now == nil {
		return nil, false, errors.New("fresh backend kernel requires context, backend, transaction, and clock")
	}
	fresh, err := sessiontree.IsFreshBackendRepoInTransaction(ctx, tx)
	if err != nil || !fresh {
		return nil, false, err
	}
	if found, err := storagecodec.RecordExists(tx, backendDomainNamespace, promptStateKey); err != nil || found {
		return nil, false, err
	}
	promptRecords, err := storagecodec.NamespaceHasRecords(tx, promptRecordsNamespace)
	if err != nil || promptRecords {
		return nil, false, err
	}
	if err := preparePromptRecords(ctx, tx, true, progress); err != nil {
		return nil, false, err
	}
	repo, err := sessiontree.NewFreshCurrentBackendRepoInTransaction(ctx, backend, tx, now, parentEvents)
	if err != nil {
		return nil, false, err
	}
	if progress != nil {
		progress(StartupPhaseVerifying)
	}
	return &BackendKernel{BackendRepo: repo, promptBackend: backend, pending: make(map[string]promptBatch)}, true, nil
}

// InstallBackendRepo publishes the repository produced by one successful
// startup transaction. The caller must keep runtime operations behind the
// readiness gate until this method returns.
func (kernel *BackendKernel) InstallBackendRepo(repo *sessiontree.BackendRepo) error {
	if kernel == nil || repo == nil {
		return errors.New("backend kernel installation requires a repository")
	}
	return kernel.BackendRepo.InstallDelegate(repo)
}

type StartupPhase = sessiontree.StartupPhase
type StartupProgress = sessiontree.StartupProgress

const (
	StartupPhaseMigrating = sessiontree.StartupPhaseMigrating
	StartupPhaseVerifying = sessiontree.StartupPhaseVerifying
)

func NewBackendKernel(ctx context.Context, backend spi.Backend, now func() time.Time) (*BackendKernel, error) {
	var kernel *BackendKernel
	if err := backend.Update(ctx, func(tx spi.WriteTx) error {
		var err error
		kernel, err = NewBackendKernelInTransaction(ctx, backend, tx, now, true, nil)
		if err != nil {
			return err
		}
		return kernel.VerifyCurrentStateInTransaction(ctx, tx)
	}); err != nil {
		return nil, err
	}
	return kernel, nil
}

func NewBackendKernelInTransaction(ctx context.Context, backend spi.Backend, tx spi.WriteTx, now func() time.Time, allowPromptMigration bool, progress StartupProgress) (*BackendKernel, error) {
	if err := preparePromptRecords(ctx, tx, allowPromptMigration, progress); err != nil {
		return nil, err
	}
	repo, err := sessiontree.NewBackendRepoInTransaction(ctx, backend, tx, now, progress)
	if err != nil {
		return nil, err
	}
	return &BackendKernel{BackendRepo: repo, promptBackend: backend, pending: make(map[string]promptBatch)}, nil
}

func (kernel *BackendKernel) VerifyCurrentStateInTransaction(ctx context.Context, tx spi.ReadTx) error {
	if err := kernel.BackendRepo.VerifyCurrentStateInTransaction(ctx, tx); err != nil {
		return err
	}
	return verifyPromptRecords(tx)
}

func (kernel *BackendKernel) VerifyInspectionStateInTransaction(ctx context.Context, tx spi.ReadTx) error {
	if err := kernel.BackendRepo.VerifyInspectionStateInTransaction(ctx, tx); err != nil {
		return err
	}
	return verifyPromptRecords(tx)
}

func (kernel *BackendKernel) FinishTurn(ctx context.Context, request sessiontree.FinishTurnRequest) (result sessiontree.FinishTurnResult, err error) {
	kernel.promptMu.Lock()
	defer kernel.promptMu.Unlock()
	result, err = kernel.BackendRepo.FinishTurnWithRecords(ctx, request, func(tx spi.WriteTx) error {
		return kernel.flushPrompt(tx, request.ThreadID)
	})
	if err == nil {
		kernel.clearPending(request.ThreadID)
	}
	return result, err
}

func (kernel *BackendKernel) FailUnknownEffectTurn(ctx context.Context, request sessiontree.FailUnknownEffectTurnRequest) (result sessiontree.FailUnknownEffectTurnResult, err error) {
	kernel.promptMu.Lock()
	defer kernel.promptMu.Unlock()
	result, err = kernel.BackendRepo.FailUnknownEffectTurnWithRecords(ctx, request, func(tx spi.WriteTx) error {
		return kernel.flushPrompt(tx, request.ThreadID)
	})
	if err == nil {
		kernel.clearPending(request.ThreadID)
	}
	return result, err
}

func (kernel *BackendKernel) CancelTurn(ctx context.Context, request sessiontree.CancelTurnRequest) (result sessiontree.CancelTurnResult, err error) {
	kernel.promptMu.Lock()
	defer kernel.promptMu.Unlock()
	result, err = kernel.BackendRepo.CancelTurnWithRecords(ctx, request, func(tx spi.WriteTx) error {
		return kernel.flushPrompt(tx, request.ThreadID)
	})
	if err == nil {
		kernel.clearPending(request.ThreadID)
	}
	return result, err
}

// Checkpoint flushes only facts not committed by a provider or turn boundary.
func (kernel *BackendKernel) Checkpoint(ctx context.Context) error {
	kernel.promptMu.Lock()
	defer kernel.promptMu.Unlock()
	scopes := kernel.pendingScopes()
	err := kernel.checkpointScopes(ctx, scopes, nil, func(tx spi.WriteTx) error { return kernel.flushPrompt(tx, scopes...) })
	if err == nil {
		kernel.clearPending(scopes...)
	}
	return err
}

func (kernel *BackendKernel) appendPrompt(ctx context.Context, scope string, category int, value any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	record, err := makePromptRecord(scope, category, value)
	if err != nil {
		return err
	}
	kernel.promptMu.Lock()
	defer kernel.promptMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if category == promptResponse {
		if kernel.pendingResponses == nil {
			kernel.pendingResponses = make(map[string][]int)
		}
		kernel.pendingResponses[scope] = append(kernel.pendingResponses[scope], len(kernel.pending[scope]))
	}
	kernel.pending[scope] = append(kernel.pending[scope], record)
	return nil
}

func (kernel *BackendKernel) AppendSegment(ctx context.Context, value cache.Segment) error {
	return kernel.appendPrompt(ctx, value.PromptScopeID, promptSegment, value)
}
func (kernel *BackendKernel) AppendToolset(ctx context.Context, value cache.ToolsetSnapshot) error {
	return kernel.appendPrompt(ctx, value.PromptScopeID, promptToolset, value)
}
func (kernel *BackendKernel) AppendProviderResponse(ctx context.Context, value cache.ProviderResponseRecord) error {
	return kernel.appendPrompt(ctx, value.PromptScopeID, promptResponse, value)
}
func (kernel *BackendKernel) AppendProviderRequest(ctx context.Context, value cache.ProviderRequestRecord) error {
	return kernel.CheckpointProviderRequest(ctx, nil, nil, value)
}

func (kernel *BackendKernel) Segments(ctx context.Context, scope, provider, model string) ([]cache.Segment, error) {
	reader := executionSegmentReader{kernel: kernel, scope: scope}
	return reader.Segments(ctx, scope, provider, model)
}

func (kernel *BackendKernel) ActiveToolset(ctx context.Context, scope, provider, model string) (cache.ToolsetSnapshot, bool, error) {
	return kernel.lookupActiveToolset(ctx, scope, provider, model)
}

func (kernel *BackendKernel) ProviderRequests(ctx context.Context, scope string) ([]cache.ProviderRequestRecord, error) {
	kernel.promptMu.Lock()
	defer kernel.promptMu.Unlock()
	batch, err := kernel.readPromptCategory(ctx, scope, promptRequest)
	if err != nil {
		return nil, err
	}
	return decodePromptBatch[cache.ProviderRequestRecord](batch)
}

func (kernel *BackendKernel) ProviderResponses(ctx context.Context, scope string) ([]cache.ProviderResponseRecord, error) {
	kernel.promptMu.Lock()
	defer kernel.promptMu.Unlock()
	batch, err := kernel.readPromptCategory(ctx, scope, promptResponse)
	if err != nil {
		return nil, err
	}
	return decodePromptBatch[cache.ProviderResponseRecord](batch)
}

func (kernel *BackendKernel) LatestPressureAnchor(ctx context.Context, scope, provider, model string) (cache.PressureAnchorState, bool, error) {
	return kernel.lookupPressureAnchor(ctx, scope, provider, model)
}

// Candidate facts stay local until the dispatch checkpoint commits. Existing
// pending observations survive a failed checkpoint and are safe to retry.
func (kernel *BackendKernel) CheckpointProviderRequest(ctx context.Context, segments []cache.Segment, toolsets []cache.ToolsetSnapshot, request cache.ProviderRequestRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var candidate promptBatch
	add := func(scope string, category int, value any) error {
		record, err := makePromptRecord(scope, category, value)
		if err == nil {
			candidate = append(candidate, record)
		}
		return err
	}
	for _, value := range segments {
		if err := add(value.PromptScopeID, promptSegment, value); err != nil {
			return err
		}
	}
	for _, value := range toolsets {
		if err := add(value.PromptScopeID, promptToolset, value); err != nil {
			return err
		}
	}
	if err := add(request.PromptScopeID, promptRequest, request); err != nil {
		return err
	}
	kernel.promptMu.Lock()
	defer kernel.promptMu.Unlock()
	selected := map[string]bool{}
	var scopes []string
	for _, record := range candidate {
		if !selected[record.ScopeID] {
			selected[record.ScopeID] = true
			scopes = append(scopes, record.ScopeID)
		}
	}
	err := kernel.checkpointScopes(ctx, scopes, &request, func(tx spi.WriteTx) error {
		var batch promptBatch
		for _, scope := range scopes {
			batch = append(batch, kernel.pending[scope]...)
		}
		batch = append(batch, candidate...)
		return writePromptBatch(tx, batch)
	})
	if err == nil {
		kernel.clearPending(scopes...)
	}
	return err
}

func (kernel *BackendKernel) checkpointScopes(ctx context.Context, scopes []string, request *cache.ProviderRequestRecord, write func(spi.WriteTx) error) error {
	destinations := make([]storagebridge.PromptDestination, 0, len(scopes))
	for _, scope := range scopes {
		destination := storagebridge.PromptDestination{Scope: scope}
		if request != nil && scope == request.PromptScopeID {
			destination.Author = identity.ThreadID(request.ThreadID)
		}
		destinations = append(destinations, destination)
	}
	return kernel.CheckpointPromptRecords(ctx, destinations, write)
}

func (kernel *BackendKernel) viewPrompt(ctx context.Context, scope string, read func(spi.ReadTx) error) error {
	return storagebridge.ViewPrompt(ctx, kernel.promptBackend, scope, read)
}

func (kernel *BackendKernel) updatePrompt(ctx context.Context, scope string, write func(spi.WriteTx) error) error {
	return storagebridge.UpdatePrompt(ctx, kernel.promptBackend, []storagebridge.PromptDestination{{Scope: scope}}, write)
}

func (kernel *BackendKernel) DeletePromptScopes(ctx context.Context, scopes ...string) error {
	kernel.promptMu.Lock()
	defer kernel.promptMu.Unlock()
	err := kernel.checkpointScopes(ctx, scopes, nil, func(tx spi.WriteTx) error {
		for _, scope := range scopes {
			if err := deletePromptScope(tx, scope); err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil {
		kernel.promptDeletion++
		kernel.clearPending(scopes...)
	}
	return err
}

func (kernel *BackendKernel) DeleteRootTree(ctx context.Context, root string) (sessiontree.DeleteRootTreeResult, error) {
	return kernel.deleteRootTree(ctx, root, "", "")
}

func (kernel *BackendKernel) DeleteRootTreeWithRequest(ctx context.Context, root, requestKey, fingerprint string) (sessiontree.DeleteRootTreeResult, error) {
	if err := sessiontree.ValidateDeleteRequest(requestKey, fingerprint); err != nil {
		return sessiontree.DeleteRootTreeResult{}, err
	}
	return kernel.deleteRootTree(ctx, root, requestKey, fingerprint)
}

func (kernel *BackendKernel) deleteRootTree(ctx context.Context, root, requestKey, fingerprint string) (result sessiontree.DeleteRootTreeResult, err error) {
	kernel.promptMu.Lock()
	defer kernel.promptMu.Unlock()
	result, err = kernel.BackendRepo.DeleteRootTreeInTransaction(ctx, root, requestKey, fingerprint, func(tx spi.WriteTx, threadIDs []string) error {
		for _, scope := range threadIDs {
			if err := deletePromptScope(tx, scope); err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil {
		kernel.promptDeletion++
		kernel.clearPending(result.ThreadIDs...)
	}
	return result, err
}
