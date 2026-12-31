package sessiontree

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/floegence/floret/v7/storage/spi"
	"io"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/floegence/floret/v7/internal/citation"
	"github.com/floegence/floret/v7/internal/controlstate"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/artifact"
	"github.com/floegence/floret/v7/internal/session/compaction"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
)

type EntryType string

const (
	EntryThreadInfo       EntryType = "thread_info"
	EntryTurnMarker       EntryType = "turn_marker"
	EntryUserMessage      EntryType = "user_message"
	EntryModelContext     EntryType = "model_context"
	EntryAssistantMessage EntryType = "assistant_message"
	EntryToolCall         EntryType = "tool_call"
	EntryToolResult       EntryType = "tool_result"
	EntryModelChange      EntryType = "model_change"
	EntryActiveTools      EntryType = "active_tools_change"
	EntryCompaction       EntryType = "compaction"
	EntryBranchSummary    EntryType = "branch_summary"
	EntryRunFailure       EntryType = "run_failure"
	EntryQueueAdded       EntryType = "queue_added"
	EntryQueueReordered   EntryType = "queue_reordered"
	EntryQueueDeleted     EntryType = "queue_deleted"
	EntryQueuePromoted    EntryType = "queue_promoted"
	EntryInteractionAsked EntryType = "interaction_requested"
	EntryInteractionDone  EntryType = "interaction_resolved"
	EntryCancelRequested  EntryType = "turn_cancel_requested"
	EntryRuntimeRestarted EntryType = "runtime_restarted"
	EntryEffectAttempt    EntryType = "effect_attempt"
	EntryCustom           EntryType = "custom"
)

type TurnMarkerStatus string

const (
	TurnStarted                      TurnMarkerStatus = "started"
	TurnSavePoint                    TurnMarkerStatus = "save_point"
	TurnCompleted                    TurnMarkerStatus = "completed"
	TurnWaiting                      TurnMarkerStatus = "waiting"
	TurnFailed                       TurnMarkerStatus = "failed"
	TurnAborted                      TurnMarkerStatus = "aborted"
	BranchBoundaryTurnFailureMessage                  = "turn interrupted by branch boundary"
)

type SubAgentInputState string

const (
	SubAgentInputPending   SubAgentInputState = "pending"
	SubAgentInputAdmitted  SubAgentInputState = "admitted"
	SubAgentInputCancelled SubAgentInputState = "cancelled"
)

type SubAgentRequestKind string

const (
	SubAgentRequestPublication                     SubAgentRequestKind = "publication"
	SubAgentRequestInput                           SubAgentRequestKind = "input"
	SubAgentRequestPendingToolCompletion           SubAgentRequestKind = "pending_tool_completion"
	SubAgentInputIDMetadataKey                                         = "subagent_input_id"
	SubAgentUserMessageOriginMetadataKey                               = "subagent_user_message_origin"
	SubAgentUserMessageOriginDelegatedMission                          = "delegated_mission"
	SubAgentUserMessageOriginInput                                     = "subagent_input"
	SubAgentUserMessageOriginPendingToolCompletion                     = "pending_tool_completion"
)

func SubAgentUserMessageOrigin(kind SubAgentRequestKind) (string, error) {
	switch kind {
	case SubAgentRequestPublication:
		return SubAgentUserMessageOriginDelegatedMission, nil
	case SubAgentRequestInput:
		return SubAgentUserMessageOriginInput, nil
	case SubAgentRequestPendingToolCompletion:
		return SubAgentUserMessageOriginPendingToolCompletion, nil
	default:
		return "", fmt.Errorf("unsupported subagent request kind %q", kind)
	}
}

type SubAgentInputRecord struct {
	SubAgentInputID    string
	ParentThreadID     string
	ChildThreadID      string
	RequestKind        SubAgentRequestKind
	RequestID          string
	RequestFingerprint string
	Sequence           int64
	State              SubAgentInputState
	Message            session.Message
	HostLabels         map[string]string
	CorrelationLabels  map[string]string
	AdmittedTurnID     string
	AdmittedRunID      string
	CreatedAt          time.Time
	AdmittedAt         time.Time
	CancelledAt        time.Time
}

type ThreadTitleStatus string

const (
	ThreadTitlePending ThreadTitleStatus = "pending"
	ThreadTitleReady   ThreadTitleStatus = "ready"
	ThreadTitleFailed  ThreadTitleStatus = "failed"
)

type ThreadTitleSource string

const (
	ThreadTitleSourceFallback ThreadTitleSource = "fallback"
	ThreadTitleSourceProvider ThreadTitleSource = "provider"
	ThreadTitleSourceHost     ThreadTitleSource = "host"
)

var (
	ErrThreadNotFound           = errors.New("session tree thread not found")
	ErrEntryNotFound            = errors.New("session tree entry not found")
	ErrInvalidParent            = errors.New("session tree invalid parent")
	ErrActiveTurn               = errors.New("session tree thread already has an active turn")
	ErrThreadExists             = errors.New("session tree thread already exists")
	ErrInvalidThreadAuthority   = errors.New("session tree invalid thread authority")
	ErrThreadAuthorityBusy      = errors.New("session tree thread authority is busy")
	ErrThreadClosed             = errors.New("session tree thread is closed")
	ErrThreadDeleted            = errors.New("session tree thread is deleted")
	ErrSubAgentClosing          = errors.New("session tree subagent is closing")
	ErrStaleAuthority           = errors.New("session tree authority proof is stale")
	ErrRecoveryTargetResolved   = errors.New("session tree interrupted recovery target is resolved")
	ErrAuthorityCorrupt         = errors.New("session tree authority state is corrupt")
	ErrForkDestinationConflict  = errors.New("session tree fork destination conflicts with operation marker")
	ErrAgentTodoVersionConflict = errors.New("session tree agent todo version conflict")
	ErrStaleCanonicalTurnCursor = errors.New("session tree canonical turn cursor is stale")
	ErrRequestConflict          = errors.New("session tree request conflicts with the canonical request")
	ErrSubAgentRequestConflict  = fmt.Errorf("subagent request identity conflicts with canonical request: %w", ErrRequestConflict)
	ErrSubAgentInputNotFound    = errors.New("session tree subagent input not found")
	ErrEffectAttemptNotFound    = errors.New("session tree effect attempt not found")
	ErrEffectOutcomeUnknown     = errors.New("session tree effect outcome is unknown")
)

func canonicalTime(value time.Time, now func() time.Time) time.Time {
	if !value.IsZero() {
		return value.UTC()
	}
	return now().UTC()
}

func cloneStringMap(values map[string]string) map[string]string {
	return maps.Clone(values)
}

func terminalTurnMarker(status TurnMarkerStatus) bool {
	switch status {
	case TurnCompleted, TurnFailed, TurnAborted:
		return true
	default:
		return false
	}
}

func isCanonicalUserEntry(entry Entry) bool {
	return entry.Type == EntryUserMessage && entry.Message.Role == session.User && entry.Message.Kind != session.MessageKindControlSignal
}

func unfinishedTurnIDs(path []Entry) ([]string, error) {
	started := make(map[string]bool)
	terminal := make(map[string]bool)
	var order []string
	for _, entry := range path {
		turnID := strings.TrimSpace(entry.TurnID)
		if entry.Type != EntryTurnMarker || turnID == "" {
			continue
		}
		if entry.TurnStatus == TurnStarted && !started[turnID] {
			started[turnID] = true
			order = append(order, turnID)
		}
		if terminalTurnMarker(entry.TurnStatus) {
			terminal[turnID] = true
		}
	}
	var unfinished []string
	for _, turnID := range order {
		if !terminal[turnID] {
			unfinished = append(unfinished, turnID)
		}
	}
	if len(unfinished) > 1 {
		return nil, ErrAuthorityCorrupt
	}
	return unfinished, nil
}

// PrepareBranchBoundaryEntry closes a copied unfinished turn so the fork has
// one idle canonical boundary before it accepts new work.
func PrepareBranchBoundaryEntry(path []Entry, threadID, parentEntryID, entryID, reason string, now time.Time) (Entry, error) {
	unfinished, err := unfinishedTurnIDs(path)
	if err != nil {
		return Entry{}, err
	}
	if len(unfinished) == 0 {
		return Entry{}, nil
	}
	threadID, entryID, reason = strings.TrimSpace(threadID), strings.TrimSpace(entryID), strings.TrimSpace(reason)
	if threadID == "" || entryID == "" || reason == "" {
		return Entry{}, errors.New("branch boundary requires thread, entry, and reason identities")
	}
	runID, err := CurrentRunID(path, unfinished[0])
	if err != nil {
		return Entry{}, err
	}
	entry := Entry{
		ID: entryID, ThreadID: threadID, ParentID: strings.TrimSpace(parentEntryID), Type: EntryTurnMarker,
		TurnID: unfinished[0], RunID: runID, TurnStatus: TurnAborted, CreatedAt: now.UTC(),
		Metadata: map[string]string{
			"authority_kind": "branch_boundary", "reason": reason,
			TurnFailureCodeMetadataKey: TurnFailureInterrupted, "failure_reason": BranchBoundaryTurnFailureMessage,
		},
	}
	entry.Raw = rawForEntry(entry)
	entry.RawHash = stableHash(entry.Raw)
	return entry, nil
}

type AppendCommittedError struct {
	Err error
}

func (e AppendCommittedError) Error() string {
	return fmt.Sprintf("session tree append committed but thread snapshot save failed: %v", e.Err)
}

func (e AppendCommittedError) Unwrap() error {
	return e.Err
}

type ThreadMeta struct {
	ID                      string            `json:"id"`
	OriginRequestKey        string            `json:"origin_request_key,omitempty"`
	OriginFingerprint       string            `json:"origin_fingerprint,omitempty"`
	LeafID                  string            `json:"leaf_id,omitempty"`
	ParentThreadID          string            `json:"parent_thread_id,omitempty"`
	ParentTurnID            string            `json:"parent_turn_id,omitempty"`
	ForkedFromThreadID      string            `json:"forked_from_thread_id,omitempty"`
	ForkedFromEntryID       string            `json:"forked_from_entry_id,omitempty"`
	ReferenceHistory        bool              `json:"reference_history,omitempty"`
	LegacyForkRequestID     string            `json:"fork_operation_id,omitempty"`
	LegacyForkNodeID        string            `json:"fork_operation_node_id,omitempty"`
	TaskName                string            `json:"task_name,omitempty"`
	TaskDescription         string            `json:"task_description,omitempty"`
	AgentPath               string            `json:"agent_path,omitempty"`
	HostProfileRef          string            `json:"host_profile_ref,omitempty"`
	ForkMode                string            `json:"fork_mode,omitempty"`
	Lifecycle               ThreadLifecycle   `json:"lifecycle,omitempty"`
	Archived                bool              `json:"archived,omitempty"`
	Title                   string            `json:"title,omitempty"`
	TitleStatus             ThreadTitleStatus `json:"title_status,omitempty"`
	TitleSource             ThreadTitleSource `json:"title_source,omitempty"`
	TitleUpdatedAt          time.Time         `json:"title_updated_at,omitempty"`
	TitleError              string            `json:"title_error,omitempty"`
	TitleGeneration         int64             `json:"title_generation,omitempty"`
	TitleToken              string            `json:"title_token,omitempty"`
	TitleRequestKey         string            `json:"title_request_key,omitempty"`
	TitleRequestFingerprint string            `json:"title_request_fingerprint,omitempty"`
	CreatedAt               time.Time         `json:"created_at"`
	UpdatedAt               time.Time         `json:"updated_at"`
	LastViewedAt            time.Time         `json:"last_viewed_at,omitempty"`
}

// ValidateThreadMetaAuthority enforces the durable distinction between
// independent root threads and parent-owned SubAgent threads.
func ValidateThreadMetaAuthority(meta ThreadMeta) error {
	if meta.ReferenceHistory && (meta.ForkedFromThreadID == "" || meta.ParentThreadID != "") {
		return fmt.Errorf("%w: reference history requires an independent fork origin", ErrInvalidThreadAuthority)
	}
	id := strings.TrimSpace(meta.ID)
	parentID := strings.TrimSpace(meta.ParentThreadID)
	if id == "" {
		return fmt.Errorf("%w: thread id is required", ErrInvalidThreadAuthority)
	}
	if err := ValidateThreadTitleState(meta); err != nil {
		return err
	}
	lifecycle, err := normalizeThreadLifecycle(meta)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidThreadAuthority, err)
	}
	if lifecycle == ThreadLifecycleDeleted {
		return fmt.Errorf("%w: live thread %q cannot use deleted lifecycle", ErrInvalidThreadAuthority, id)
	}
	if parentID == "" {
		if strings.TrimSpace(meta.ParentTurnID) != "" ||
			strings.TrimSpace(meta.TaskName) != "" ||
			strings.TrimSpace(meta.TaskDescription) != "" ||
			strings.TrimSpace(meta.AgentPath) != "" ||
			strings.TrimSpace(meta.HostProfileRef) != "" ||
			strings.TrimSpace(meta.ForkMode) != "" || meta.Lifecycle == ThreadLifecycleClosing || meta.Lifecycle == ThreadLifecycleClosed {
			return fmt.Errorf("%w: root thread %q contains subagent ownership metadata", ErrInvalidThreadAuthority, id)
		}
	} else {
		if parentID == id {
			return fmt.Errorf("%w: thread %q cannot own itself", ErrInvalidThreadAuthority, id)
		}
		if strings.TrimSpace(meta.TaskName) == "" || strings.TrimSpace(meta.HostProfileRef) == "" {
			return fmt.Errorf("%w: child thread %q requires task name and host profile", ErrInvalidThreadAuthority, id)
		}
	}
	return nil
}

// SameThreadAuthority reports whether an update preserves immutable ownership
// and lineage identity.
func SameThreadAuthority(left, right ThreadMeta) bool {
	return left.OriginRequestKey == right.OriginRequestKey &&
		left.OriginFingerprint == right.OriginFingerprint &&
		left.ParentThreadID == right.ParentThreadID &&
		left.ParentTurnID == right.ParentTurnID &&
		left.ForkedFromThreadID == right.ForkedFromThreadID &&
		left.ForkedFromEntryID == right.ForkedFromEntryID &&
		left.ReferenceHistory == right.ReferenceHistory &&
		left.TaskName == right.TaskName &&
		left.TaskDescription == right.TaskDescription &&
		left.AgentPath == right.AgentPath &&
		left.HostProfileRef == right.HostProfileRef &&
		left.ForkMode == right.ForkMode
}

// ValidateThreadAuthorityGraph requires every SubAgent parent chain to be
// acyclic and terminate at an existing root thread.
func ValidateThreadAuthorityGraph(threads []ThreadMeta) error {
	byID := make(map[string]ThreadMeta, len(threads))
	for _, meta := range threads {
		if err := ValidateThreadMetaAuthority(meta); err != nil {
			return err
		}
		if _, duplicate := byID[meta.ID]; duplicate {
			return fmt.Errorf("%w: duplicate thread %q", ErrInvalidThreadAuthority, meta.ID)
		}
		byID[meta.ID] = meta
	}
	for _, start := range threads {
		seen := map[string]struct{}{}
		current := start
		for {
			if _, duplicate := seen[current.ID]; duplicate {
				return fmt.Errorf("%w: parent cycle includes thread %q", ErrInvalidThreadAuthority, current.ID)
			}
			seen[current.ID] = struct{}{}
			parentID := strings.TrimSpace(current.ParentThreadID)
			if parentID == "" {
				break
			}
			parent, ok := byID[parentID]
			if !ok {
				return fmt.Errorf("%w: thread %q parent %q is missing", ErrInvalidThreadAuthority, current.ID, parentID)
			}
			current = parent
		}
	}
	return nil
}

// ThreadAuthorityTreeIDs returns one root and all descendants owned through
// ParentThreadID after validating the complete authority graph.
func ThreadAuthorityTreeIDs(threads []ThreadMeta, rootThreadID string) ([]string, error) {
	rootThreadID = strings.TrimSpace(rootThreadID)
	if rootThreadID == "" {
		return nil, errors.New("root thread id is required")
	}
	if err := ValidateThreadAuthorityGraph(threads); err != nil {
		return nil, err
	}
	children := make(map[string][]string)
	rootExists := false
	for _, meta := range threads {
		if meta.ID == rootThreadID {
			rootExists = true
		}
		if parentID := strings.TrimSpace(meta.ParentThreadID); parentID != "" {
			children[parentID] = append(children[parentID], meta.ID)
		}
	}
	if !rootExists {
		return nil, ErrThreadNotFound
	}
	for parentID := range children {
		slices.Sort(children[parentID])
	}
	out := make([]string, 0, len(threads))
	var walk func(string)
	walk = func(threadID string) {
		out = append(out, threadID)
		for _, childID := range children[threadID] {
			walk(childID)
		}
	}
	walk(rootThreadID)
	return out, nil
}

type Entry struct {
	// Selected work sources of an owned revision, derived from its frozen old
	// leaf. Never encoded in the journal or sent to the model.
	revisionWork []Entry
	// ProjectedText is transient read metadata, never canonical history.
	ProjectedText           map[string]CanonicalTextFacts `json:"-"`
	bodyFields              map[string]canonicalBodyRef
	contextStatusMetadata   *contextStatusMetadata
	ID                      string                        `json:"id"`
	ThreadID                string                        `json:"thread_id"`
	ParentID                string                        `json:"parent_id,omitempty"`
	PathDepth               int64                         `json:"path_depth"`
	Type                    EntryType                     `json:"type"`
	TurnID                  string                        `json:"turn_id,omitempty"`
	RunID                   string                        `json:"run_id,omitempty"`
	RequestKey              string                        `json:"request_key,omitempty"`
	RequestFingerprint      string                        `json:"request_fingerprint,omitempty"`
	Payload                 json.RawMessage               `json:"payload,omitempty"`
	CreatedAt               time.Time                     `json:"created_at"`
	Message                 session.Message               `json:"message,omitempty"`
	Raw                     string                        `json:"raw,omitempty"`
	RawHash                 string                        `json:"raw_hash,omitempty"`
	TurnStatus              TurnMarkerStatus              `json:"turn_status,omitempty"`
	Provider                string                        `json:"provider,omitempty"`
	Model                   string                        `json:"model,omitempty"`
	CompactionID            string                        `json:"compaction_id,omitempty"`
	PreviousCompactionID    string                        `json:"previous_compaction_id,omitempty"`
	CompactedThroughEntryID string                        `json:"compacted_through_entry_id,omitempty"`
	SummarySchemaVersion    string                        `json:"summary_schema_version,omitempty"`
	CompactionGeneration    int                           `json:"compaction_generation,omitempty"`
	CompactionWindowID      string                        `json:"compaction_window_id,omitempty"`
	FirstKeptEntryID        string                        `json:"first_kept_entry_id,omitempty"`
	GoalContextBaseline     string                        `json:"goal_context_baseline,omitempty"`
	ModelContextBaseline    *session.ModelContextSnapshot `json:"model_context_baseline,omitempty"`
	KeptUserEntryIDs        []string                      `json:"kept_user_entry_ids,omitempty"`
	Summary                 string                        `json:"summary,omitempty"`
	CompactionTrigger       string                        `json:"compaction_trigger,omitempty"`
	CompactionReason        string                        `json:"compaction_reason,omitempty"`
	CompactionPhase         string                        `json:"compaction_phase,omitempty"`
	CompactionOperationID   string                        `json:"compaction_operation_id,omitempty"`
	CompactionRequestID     string                        `json:"compaction_request_id,omitempty"`
	CompactionSource        string                        `json:"compaction_source,omitempty"`
	TokensBefore            int64                         `json:"tokens_before,omitempty"`
	TokensAfterEstimate     int64                         `json:"tokens_after_estimate,omitempty"`
	ContextUsageBefore      contextpolicy.Usage           `json:"context_usage_before,omitempty"`
	ContextUsageAfter       contextpolicy.Usage           `json:"context_usage_after,omitempty"`
	Error                   string                        `json:"error,omitempty"`
	Metadata                map[string]string             `json:"metadata,omitempty"`
}

type AppendOptions struct {
	// Root starts a new root branch in a nonempty immutable journal.
	Root     bool
	ID       string
	ParentID string
	Now      time.Time
}

type ForkPosition string

const (
	ForkAt     ForkPosition = "at"
	ForkBefore ForkPosition = "before"
)

type ForkOptions struct {
	ReferenceHistory     bool
	SourceThreadID       string
	EntryID              string
	EntryIDPinned        bool
	ExpectedSourceLeafID string
	Position             ForkPosition
	NewThreadID          string
	OriginRequestKey     string
	OriginFingerprint    string
	Now                  time.Time
	DestinationMeta      *ForkDestinationMeta
	ArtifactClosure      artifact.Closure
}

// ForkDestinationMeta is the child ownership metadata written atomically with
// a fork destination. A nil value creates an independent root fork.
type ForkDestinationMeta struct {
	ParentThreadID  string          `json:"parent_thread_id"`
	ParentTurnID    string          `json:"parent_turn_id,omitempty"`
	TaskName        string          `json:"task_name,omitempty"`
	TaskDescription string          `json:"task_description,omitempty"`
	AgentPath       string          `json:"agent_path,omitempty"`
	HostProfileRef  string          `json:"host_profile_ref,omitempty"`
	ForkMode        string          `json:"fork_mode,omitempty"`
	Lifecycle       ThreadLifecycle `json:"lifecycle,omitempty"`
}

type ContextOptions struct{}

type ProjectionPurpose string

const (
	ProjectionProviderRequest ProjectionPurpose = "provider_request"
	ProjectionCompaction      ProjectionPurpose = "compaction"
	ProjectionTestUI          ProjectionPurpose = "test_ui"
)

type ContextProjectionOptions struct {
	Purpose ProjectionPurpose
}

type ContextProjection struct {
	Messages []session.Message  `json:"messages"`
	Segments []ProjectedSegment `json:"segments,omitempty"`
}

type ProjectedSegment struct {
	EntryID       string         `json:"entry_id,omitempty"`
	EntryType     EntryType      `json:"entry_type,omitempty"`
	MessageIndex  int            `json:"message_index"`
	Role          session.Role   `json:"role,omitempty"`
	ToolCallID    string         `json:"tool_call_id,omitempty"`
	ToolName      string         `json:"tool_name,omitempty"`
	TokenEstimate int64          `json:"token_estimate,omitempty"`
	ArtifactRefs  []artifact.Ref `json:"artifact_refs,omitempty"`
	UIPreview     string         `json:"ui_preview,omitempty"`
}

// JournalRepo is the durable journal capability used by normal Agent
// execution. It intentionally excludes lifecycle creation, deletion, fork,
// and metadata replacement capabilities.
type JournalRepo interface {
	Thread(context.Context, string) (ThreadMeta, error)
	Append(context.Context, Entry, AppendOptions) (Entry, error)
	Entry(context.Context, string, string) (Entry, error)
	Entries(context.Context, string) ([]Entry, error)
	FindTurnRequest(context.Context, string, string) (Entry, bool, error)
	Path(context.Context, string, string) ([]Entry, error)
	PathPage(context.Context, string, string, string, int) (PathPage, error)
}

// RuntimeJournalRepo is the single low-frequency canonical writer used by the
// v4 ThreadRuntime. It does not expose leases or receipts to hosts.
type RuntimeJournalRepo interface {
	AppendRuntimeFacts(context.Context, string, []Entry) ([]Entry, error)
}

// CanonicalTurnRepo reads all journal entries associated with one exact turn.
// Execution replay authority remains owned by TurnAuthorityRepo.
type CanonicalTurnRepo interface {
	CanonicalTurnEntries(context.Context, string, string, string) ([]Entry, bool, error)
}

// Repo is the internal storage implementation contract. Production runtime
// actors receive narrower capabilities such as JournalRepo instead.
type Repo interface {
	JournalRepo
	CreateThread(context.Context, ThreadMeta) (ThreadMeta, error)
	UpdateThread(context.Context, ThreadMeta) error
	MoveLeaf(context.Context, string, string) error
	Fork(context.Context, ForkOptions) (ThreadMeta, error)
}

type PathPage struct {
	Entries     []Entry
	NextEntryID string
	HasMore     bool
	// NewestOrdinal is the active-path ordinal of Entries[0]. Entries are
	// returned newest first, so later entries decrement this value by one.
	NewestOrdinal int64
}

type ThreadListRepo interface {
	ListThreads(context.Context, ListThreadsOptions) ([]ThreadMeta, error)
}

type ListThreadsOptions struct {
	IncludeArchived bool
	RootOnly        bool
	ParentThreadID  string
	Limit           int
	AfterCreatedAt  time.Time
	AfterID         string
}

func ListThreads(ctx context.Context, repo JournalRepo, opts ListThreadsOptions) ([]ThreadMeta, error) {
	if repo == nil {
		return nil, errors.New("session tree repo is required")
	}
	listRepo, ok := repo.(ThreadListRepo)
	if !ok {
		return nil, errors.New("session tree repo does not support thread listing")
	}
	threads, err := listRepo.ListThreads(ctx, opts)
	if err != nil {
		return nil, err
	}
	return ApplyThreadListOptions(threads, opts), nil
}

func SortThreadsByCreatedAtDesc(threads []ThreadMeta) {
	slices.SortStableFunc(threads, func(left, right ThreadMeta) int {
		switch {
		case left.CreatedAt.After(right.CreatedAt):
			return -1
		case right.CreatedAt.After(left.CreatedAt):
			return 1
		case left.ID < right.ID:
			return -1
		case left.ID > right.ID:
			return 1
		default:
			return 0
		}
	})
}

func ApplyThreadListOptions(threads []ThreadMeta, opts ListThreadsOptions) []ThreadMeta {
	SortThreadsByCreatedAtDesc(threads)
	out := threads[:0]
	for _, meta := range threads {
		if meta.Archived && !opts.IncludeArchived {
			continue
		}
		if opts.RootOnly && strings.TrimSpace(meta.ParentThreadID) != "" {
			continue
		}
		if opts.ParentThreadID != "" && meta.ParentThreadID != opts.ParentThreadID {
			continue
		}
		if !threadAfterListCursor(meta, opts) {
			continue
		}
		out = append(out, meta)
		if opts.Limit > 0 && len(out) >= opts.Limit {
			break
		}
	}
	return out
}

func threadAfterListCursor(meta ThreadMeta, opts ListThreadsOptions) bool {
	afterID := strings.TrimSpace(opts.AfterID)
	if opts.AfterCreatedAt.IsZero() || afterID == "" {
		return true
	}
	if meta.CreatedAt.Before(opts.AfterCreatedAt) {
		return true
	}
	if meta.CreatedAt.Equal(opts.AfterCreatedAt) && meta.ID > afterID {
		return true
	}
	return false
}

type ThreadPublishRepo interface {
	CreateThreadWithInitialEntry(context.Context, ThreadMeta, Entry) (ThreadMeta, Entry, error)
	ForkWithInitialEntry(context.Context, ForkOptions, Entry) (ThreadMeta, Entry, error)
}

type AgentTodoStatus string

// MaxAgentTodoItems is the canonical upper bound for one Agent todo state.
const MaxAgentTodoItems = 40

const (
	AgentTodoPending    AgentTodoStatus = "pending"
	AgentTodoInProgress AgentTodoStatus = "in_progress"
	AgentTodoCompleted  AgentTodoStatus = "completed"
)

type AgentTodoItem struct {
	ID      string          `json:"id"`
	Content string          `json:"content"`
	Status  AgentTodoStatus `json:"status"`
}

// ValidateAgentTodoItems checks canonical todo identity, content, status, and
// state-machine invariants at the storage boundary.
func ValidateAgentTodoItems(items []AgentTodoItem) error {
	if len(items) > MaxAgentTodoItems {
		return fmt.Errorf("agent todo state has %d items, maximum is %d", len(items), MaxAgentTodoItems)
	}
	seen := make(map[string]struct{}, len(items))
	inProgress := 0
	for index, item := range items {
		id := strings.TrimSpace(item.ID)
		content := strings.TrimSpace(item.Content)
		switch item.Status {
		case AgentTodoPending, AgentTodoInProgress, AgentTodoCompleted:
		default:
			return fmt.Errorf("agent todo item %d has unsupported status %q", index, item.Status)
		}
		if id == "" || content == "" {
			return fmt.Errorf("agent todo item %d requires id and content", index)
		}
		if _, duplicate := seen[id]; duplicate {
			return fmt.Errorf("agent todo state repeats item %q", id)
		}
		seen[id] = struct{}{}
		if item.Status == AgentTodoInProgress {
			inProgress++
			if inProgress > 1 {
				return errors.New("agent todo state has more than one in-progress item")
			}
		}
	}
	return nil
}

type AgentTodoState struct {
	ThreadID          string          `json:"thread_id"`
	Version           int64           `json:"version"`
	Items             []AgentTodoItem `json:"items"`
	UpdatedAt         time.Time       `json:"updated_at,omitempty"`
	UpdatedByTurnID   string          `json:"updated_by_turn_id,omitempty"`
	UpdatedByRunID    string          `json:"updated_by_run_id,omitempty"`
	UpdatedByToolCall string          `json:"updated_by_tool_call_id,omitempty"`
}

type AgentTodoStateRepo interface {
	ReadAgentTodoState(context.Context, string) (AgentTodoState, error)
	CompareAndSwapAgentTodoState(context.Context, AgentTodoState, int64) (AgentTodoState, error)
}

type MemoryRepo struct {
	bodyBackend       spi.Backend
	bodyTx            spi.ReadTx
	bodyContext       context.Context
	parentEvents      bool
	mu                sync.Mutex
	mutation          *backendDomainMutation
	querySnapshots    *querySnapshots
	queryReader       *queryMetadataStore
	queryThreadLoader func(string) error
	threads           map[string]ThreadMeta
	entries           map[string][]Entry
	entryOrdinals     map[string]map[string]int
	entryDepths       map[string]map[string]int64
	pathIndexes       map[string][]pathIndexEntry
	turnEntryOrdinals map[string]map[string][]int
	turnEntryCounts   map[string]map[string]int
	turnMarkers       map[string]map[string]turnMarkerIndex
	turnRequests      map[string]map[string][]int
	activeTurns       map[string]map[string]int
	outputSources     map[string]map[string][]int
	now               func() time.Time
	todos             map[string]AgentTodoState
	tombstones        map[string]ThreadTombstone
	providerStates    map[string]ProviderStateRecord
	artifacts         map[string]artifact.Record
	seq               int64
}

func NewMemoryRepo() *MemoryRepo {
	return newMemoryRepo(time.Now)
}

func newMemoryRepo(now func() time.Time) *MemoryRepo {
	if now == nil {
		now = time.Now
	}
	return &MemoryRepo{
		threads:           map[string]ThreadMeta{},
		entries:           map[string][]Entry{},
		entryOrdinals:     map[string]map[string]int{},
		entryDepths:       map[string]map[string]int64{},
		pathIndexes:       map[string][]pathIndexEntry{},
		turnEntryOrdinals: map[string]map[string][]int{},
		turnEntryCounts:   map[string]map[string]int{},
		turnMarkers:       map[string]map[string]turnMarkerIndex{},
		turnRequests:      map[string]map[string][]int{},
		activeTurns:       map[string]map[string]int{},
		outputSources:     map[string]map[string][]int{},
		now:               now,
		todos:             map[string]AgentTodoState{},
		tombstones:        map[string]ThreadTombstone{},
		providerStates:    map[string]ProviderStateRecord{},
		artifacts:         map[string]artifact.Record{},
	}
}

func (r *MemoryRepo) CreateThread(_ context.Context, meta ThreadMeta) (ThreadMeta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.createThreadLocked(meta)
}

func (r *MemoryRepo) createThreadLocked(meta ThreadMeta) (ThreadMeta, error) {
	if meta.ID == "" {
		for {
			r.seq++
			meta.ID = fmt.Sprintf("thread-%d", r.seq)
			if _, ok := r.threads[meta.ID]; !ok {
				break
			}
		}
	} else if _, ok := r.threads[meta.ID]; ok {
		return ThreadMeta{}, ErrThreadExists
	} else if _, ok := r.tombstones[meta.ID]; ok {
		return ThreadMeta{}, ErrThreadDeleted
	}
	var err error
	meta, err = prepareNewThreadMeta(meta, r.now)
	if err != nil {
		return ThreadMeta{}, err
	}
	if parentID := strings.TrimSpace(meta.ParentThreadID); parentID != "" {
		parent, ok := r.threads[parentID]
		if !ok {
			return ThreadMeta{}, fmt.Errorf("%w: parent thread %q", ErrInvalidThreadAuthority, parentID)
		}
		if err := lifecycleRejectsWrite(parent); err != nil {
			return ThreadMeta{}, err
		}
	}
	r.setThreadLocked(meta.ID, meta)
	return meta, nil
}

func (r *MemoryRepo) CreateThreadWithInitialEntry(ctx context.Context, meta ThreadMeta, initial Entry) (ThreadMeta, Entry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	seqBefore := r.seq
	created, err := r.createThreadLocked(meta)
	if err != nil {
		return ThreadMeta{}, Entry{}, err
	}
	initial.ThreadID = created.ID
	saved, err := r.appendLocked(ctx, initial, AppendOptions{Now: created.CreatedAt})
	if err != nil {
		r.deleteThreadLocked(created.ID)
		r.deleteIndexedEntriesLocked(created.ID)
		r.deleteTodoLocked(created.ID)
		r.seq = seqBefore
		return ThreadMeta{}, Entry{}, err
	}
	return r.threads[created.ID], saved, nil
}

func (r *MemoryRepo) ReadAgentTodoState(_ context.Context, threadID string) (AgentTodoState, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.threads[threadID]; !ok {
		return AgentTodoState{}, ErrThreadNotFound
	}
	state, ok := r.todos[threadID]
	if !ok {
		return AgentTodoState{ThreadID: threadID}, nil
	}
	return cloneAgentTodoState(state), nil
}

func (r *MemoryRepo) CompareAndSwapAgentTodoState(ctx context.Context, state AgentTodoState, expectedVersion int64) (AgentTodoState, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ValidateAgentTodoItems(state.Items); err != nil {
		return AgentTodoState{}, err
	}
	if _, ok := r.threads[state.ThreadID]; !ok {
		return AgentTodoState{}, ErrThreadNotFound
	}
	if err := lifecycleRejectsWrite(r.threads[state.ThreadID]); err != nil {
		return AgentTodoState{}, err
	}
	_ = ctx
	current := r.todos[state.ThreadID]
	if current.Version != expectedVersion {
		return AgentTodoState{}, ErrAgentTodoVersionConflict
	}
	state.Version = expectedVersion + 1
	if state.UpdatedAt.IsZero() {
		state.UpdatedAt = time.Now()
	}
	state = cloneAgentTodoState(state)
	r.setTodoLocked(state.ThreadID, state)
	return cloneAgentTodoState(state), nil
}

func (r *MemoryRepo) Thread(_ context.Context, threadID string) (ThreadMeta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	meta, ok := r.threads[threadID]
	if !ok {
		return ThreadMeta{}, ErrThreadNotFound
	}
	if err := ValidateThreadMetaAuthority(meta); err != nil {
		return ThreadMeta{}, err
	}
	return meta, nil
}

func (r *MemoryRepo) ListThreads(_ context.Context, opts ListThreadsOptions) ([]ThreadMeta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]ThreadMeta, 0, len(r.threads))
	for _, meta := range r.threads {
		if err := ValidateThreadMetaAuthority(meta); err != nil {
			return nil, err
		}
		out = append(out, meta)
	}
	return ApplyThreadListOptions(out, opts), nil
}

func (r *MemoryRepo) UpdateThread(ctx context.Context, meta ThreadMeta) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	current, ok := r.threads[meta.ID]
	if !ok {
		return ErrThreadNotFound
	}
	if err := ValidateThreadMetaAuthority(meta); err != nil {
		return err
	}
	if !SameThreadAuthority(current, meta) {
		return fmt.Errorf("%w: thread %q authority is immutable", ErrInvalidThreadAuthority, meta.ID)
	}
	if !SameThreadTitleState(current, meta) {
		return ErrRequestConflict
	}
	if err := lifecycleRejectsWrite(current); err != nil {
		return err
	}
	_ = ctx
	meta.UpdatedAt = nonZeroTime(meta.UpdatedAt)
	r.setThreadLocked(meta.ID, meta)
	return nil
}

func (r *MemoryRepo) Append(ctx context.Context, entry Entry, opts AppendOptions) (Entry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.appendLocked(ctx, entry, opts)
}

func (r *MemoryRepo) AppendRuntimeFacts(ctx context.Context, threadID string, entries []Entry) ([]Entry, error) {
	threadID = strings.TrimSpace(threadID)
	if threadID == "" || len(entries) == 0 {
		return nil, errors.New("runtime journal append requires thread and entries")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.threads[threadID]; !ok {
		if _, deleted := r.tombstones[threadID]; deleted {
			return nil, ErrThreadDeleted
		}
		return nil, ErrThreadNotFound
	}
	writeCtx := ctx
	seen := make(map[string]struct{}, len(entries))
	replayed := make([]Entry, 0, len(entries))
	for _, entry := range entries {
		if strings.TrimSpace(entry.ID) == "" || entry.ThreadID != "" && entry.ThreadID != threadID {
			return nil, errors.New("runtime journal fact requires stable matching identity")
		}
		if _, duplicate := seen[entry.ID]; duplicate {
			return nil, ErrRequestConflict
		}
		seen[entry.ID] = struct{}{}
		var existing *Entry
		if ordinal, found := r.entryOrdinals[threadID][entry.ID]; found {
			if ordinal < 0 || ordinal >= len(r.entries[threadID]) || r.entries[threadID][ordinal].ID != entry.ID {
				return nil, ErrAuthorityCorrupt
			}
			existing = &r.entries[threadID][ordinal]
		}
		if existing != nil {
			if existing.ID != entry.ID || existing.Type != entry.Type || existing.RequestFingerprint != entry.RequestFingerprint || !bytes.Equal(existing.Payload, entry.Payload) {
				return nil, ErrRequestConflict
			}
			replayed = append(replayed, cloneEntry(*existing))
		}
	}
	if len(replayed) != 0 {
		if len(replayed) != len(entries) {
			return nil, ErrAuthorityCorrupt
		}
		return replayed, nil
	}
	for _, entry := range entries {
		if entry.Type != EntrySteeringRequested && entry.Type != EntrySteeringApplied && entry.Type != EntryModelContext {
			continue
		}
		turnID, active := r.runtimeActiveTurnLocked(threadID)
		runID, identityErr := r.activeRunIdentityLocked(threadID, entry.TurnID)
		if !active || turnID != entry.TurnID || identityErr != nil || runID != entry.RunID || r.turnCancellationRequestedLocked(threadID, entry.TurnID) {
			return nil, ErrStaleAuthority
		}
	}
	checkpoint := r.checkpointJournalAppendLocked(threadID)
	committed := false
	defer func() {
		if !committed {
			checkpoint.restore(r)
		}
	}()
	out := make([]Entry, 0, len(entries))
	for _, entry := range entries {
		entry.ThreadID = threadID
		saved, err := r.appendLocked(writeCtx, entry, AppendOptions{ID: entry.ID})
		if err != nil {
			return nil, err
		}
		// Queue metadata never enters model history. Advance only an exact
		// current anchor; this cannot revive state invalidated by another fact.
		switch saved.Type {
		case EntryQueueAdded, EntryQueueReordered, EntryQueueDeleted, EntryModelContext:
			if record, ok := r.providerStates[threadID]; ok && record.LeafEntryID == saved.ParentID {
				record.LeafEntryID, record.UpdatedAt = saved.ID, saved.CreatedAt
				r.setProviderStateLocked(threadID, record)
			}
		}
		out = append(out, saved)
	}
	committed = true
	return out, nil
}

func cloneOrdinalLists(source map[string][]int) map[string][]int {
	cloned := make(map[string][]int, len(source))
	for key, values := range source {
		cloned[key] = append([]int(nil), values...)
	}
	return cloned
}

func (r *MemoryRepo) appendLocked(ctx context.Context, entry Entry, opts AppendOptions) (Entry, error) {
	return r.appendFactLocked(ctx, entry, opts, false)
}

func (r *MemoryRepo) appendFactLocked(ctx context.Context, entry Entry, opts AppendOptions, allowHostWorkSettlement bool) (Entry, error) {
	meta, ok := r.threads[entry.ThreadID]
	if !ok {
		return Entry{}, ErrThreadNotFound
	}
	if err := lifecycleRejectsWrite(meta); err != nil {
		return Entry{}, err
	}
	if turnID := strings.TrimSpace(entry.TurnID); turnID != "" {
		if _, terminal := r.turnTerminalLocked(entry.ThreadID, turnID); terminal && !(allowHostWorkSettlement && isCanonicalPostTerminalTurnEntry(entry)) {
			return Entry{}, ErrStaleAuthority
		}
	}
	_ = ctx
	if err := ValidateNewEntryMessageAttachments(entry); err != nil {
		return Entry{}, err
	}
	if err := ValidateEntryMessageReferences(entry); err != nil {
		return Entry{}, err
	}
	if err := validateCanonicalEntryRunIdentity(entry); err != nil {
		return Entry{}, err
	}
	if entry.Type == EntryTurnMarker && entry.TurnStatus == TurnStarted {
		runID := strings.TrimSpace(entry.RunID)
		if runID == "" {
			return Entry{}, fmt.Errorf("%w: started turn requires run identity", ErrInvalidThreadAuthority)
		}
		if r.hasTurnStartedLocked(entry.ThreadID, entry.TurnID) {
			return Entry{}, ErrRequestConflict
		}
		entry.Metadata = cloneStringMap(entry.Metadata)
		if entry.Metadata == nil {
			entry.Metadata = map[string]string{}
		}
		entry.Metadata["run_id"] = runID
	}
	if opts.ParentID != "" {
		entry.ParentID = opts.ParentID
	} else if entry.ParentID == "" {
		entry.ParentID = meta.LeafID
	}
	if entry.ParentID != "" {
		if _, ok := r.entryOrdinals[entry.ThreadID][entry.ParentID]; !ok {
			return Entry{}, ErrInvalidParent
		}
	}
	if opts.ID != "" {
		entry.ID = opts.ID
	}
	if entry.ID == "" {
		entry.ID = r.nextEntryID(entry.ThreadID)
	} else if _, exists := r.entryOrdinals[entry.ThreadID][entry.ID]; exists {
		return Entry{}, fmt.Errorf("session tree entry id already exists: %s", entry.ID)
	}
	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = opts.Now
	}
	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = time.Now()
	}
	entry.PathDepth = 1
	if entry.ParentID != "" {
		parentDepth, ok := r.entryDepths[entry.ThreadID][entry.ParentID]
		if !ok || parentDepth <= 0 {
			return Entry{}, ErrAuthorityCorrupt
		}
		entry.PathDepth = parentDepth + 1
	}
	admitOutputSources(&entry)
	if err := r.validateNewOutputSourcesLocked(entry); err != nil {
		return Entry{}, err
	}
	if entry.Type == EntryToolResult && entry.Message.ToolResult != nil && entry.Message.ToolResult.ObservedHostWork != "" {
		path, err := r.canonicalPathLocked(ctx, entry.ThreadID, entry.ParentID)
		if err != nil {
			return Entry{}, err
		}
		if _, _, err := hostWorksFromPath(append(path, entry)); err != nil {
			return Entry{}, err
		}
	}
	entry.Raw = rawForEntry(entry)
	entry.RawHash = stableHash(entry.Raw)
	r.appendIndexedEntriesLocked(entry.ThreadID, entry)
	meta.LeafID = entry.ID
	meta.UpdatedAt = entry.CreatedAt
	r.setThreadLocked(entry.ThreadID, meta)
	return cloneEntry(entry), nil
}

func (r *MemoryRepo) hasTurnStartedLocked(threadID, turnID string) bool {
	r.ensureTurnMarkersLocked(threadID)
	return r.turnMarkers[threadID][turnID].started != 0
}

func (r *MemoryRepo) appendIndexedEntriesLocked(threadID string, entries ...Entry) {
	if len(entries) == 0 {
		return
	}
	r.ensureTurnMarkersLocked(threadID)
	r.ensureOutputSourcesLocked(threadID)
	r.stageJournalLocked(threadID, false)
	r.ensurePathIndexLocked(threadID)
	if r.turnEntryOrdinals[threadID] == nil {
		r.turnEntryOrdinals[threadID] = map[string][]int{}
	}
	if r.entryOrdinals[threadID] == nil {
		r.entryOrdinals[threadID] = map[string]int{}
	}
	if r.entryDepths[threadID] == nil {
		r.entryDepths[threadID] = map[string]int64{}
	}
	if r.turnEntryCounts[threadID] == nil {
		r.turnEntryCounts[threadID] = map[string]int{}
	}
	for _, entry := range entries {
		ordinal := len(r.entries[threadID])
		copy := cloneEntry(entry)
		copy.PathDepth = 1
		if copy.ParentID != "" {
			copy.PathDepth = r.entryDepths[threadID][copy.ParentID] + 1
		}
		r.stageEntryIndexesLocked(threadID, copy)
		r.entries[threadID] = append(r.entries[threadID], copy)
		r.entryOrdinals[threadID][copy.ID] = ordinal
		r.entryDepths[threadID][copy.ID] = copy.PathDepth
		r.pathIndexes[threadID] = appendPathIndex(r.pathIndexes[threadID], r.entryOrdinals[threadID], copy)
		r.observeOutputSourcesLocked(threadID, ordinal, copy)
		if strings.TrimSpace(copy.TurnID) != "" {
			r.turnEntryOrdinals[threadID][copy.TurnID] = append(r.turnEntryOrdinals[threadID][copy.TurnID], ordinal)
			r.turnEntryCounts[threadID][copy.TurnID]++
		}
		r.observeTurnMarkerLocked(threadID, ordinal, copy)
	}
}

func (r *MemoryRepo) replaceIndexedEntriesLocked(threadID string, entries []Entry) error {
	return r.replaceIndexedEntriesWithStartedRunIdentityLocked(threadID, entries, func(entry Entry) (string, error) {
		return strings.TrimSpace(entry.RunID), nil
	})
}

func (r *MemoryRepo) replaceIndexedEntriesWithStartedRunIdentityLocked(threadID string, entries []Entry, startedRunIdentity func(Entry) (string, error)) error {
	entryOrdinals := make(map[string]int, len(entries))
	entryDepths := make(map[string]int64, len(entries))
	indexed := map[string][]int{}
	started := map[string]struct{}{}
	cloned := cloneEntries(entries)
	for ordinal, entry := range cloned {
		if entry.ThreadID != threadID {
			return ErrAuthorityCorrupt
		}
		if strings.TrimSpace(entry.ID) == "" {
			return ErrAuthorityCorrupt
		}
		if _, duplicate := entryOrdinals[entry.ID]; duplicate {
			return ErrAuthorityCorrupt
		}
		entryOrdinals[entry.ID] = ordinal
		expectedDepth := int64(1)
		unresolvedParent := false
		if entry.ParentID != "" {
			parentDepth, ok := entryDepths[entry.ParentID]
			if !ok || parentDepth <= 0 {
				// FileRepo keeps metadata readable when a journal is already
				// broken; path and canonical reads still fail on the missing
				// parent instead of repairing or adopting the orphan.
				unresolvedParent = true
			} else {
				expectedDepth = parentDepth + 1
			}
		}
		if !unresolvedParent && entry.PathDepth != expectedDepth {
			return ErrAuthorityCorrupt
		}
		if unresolvedParent {
			entryDepths[entry.ID] = 0
		} else {
			entryDepths[entry.ID] = entry.PathDepth
		}
		// Source ranges are expressed against exact assistant content. The index
		// retains locators, but validation must inspect that complete content.
		referenceEntry := entry
		if len(entry.Message.Sources) > 0 && entry.bodyFields["content"].Bytes > 0 {
			var err error
			referenceEntry, err = r.completeEntryLocked(entry)
			if err != nil {
				return err
			}
		}
		if err := ValidateEntryMessageReferences(referenceEntry); err != nil {
			return ErrAuthorityCorrupt
		}
		turnID := strings.TrimSpace(entry.TurnID)
		if turnID == "" {
			continue
		}
		if entry.Type == EntryTurnMarker && entry.TurnStatus == TurnStarted {
			if _, duplicate := started[turnID]; duplicate {
				return ErrAuthorityCorrupt
			}
			runID, err := startedRunIdentity(entry)
			if err != nil {
				return err
			}
			if runID == "" {
				return ErrAuthorityCorrupt
			}
			started[turnID] = struct{}{}
		}
		indexed[turnID] = append(indexed[turnID], ordinal)
	}
	r.stageJournalLocked(threadID, true)
	r.entries[threadID] = cloned
	r.entryOrdinals[threadID] = entryOrdinals
	r.entryDepths[threadID] = entryDepths
	r.rebuildPathIndexLocked(threadID)
	r.turnEntryOrdinals[threadID] = indexed
	counts := make(map[string]int, len(indexed))
	for turnID, ordinals := range indexed {
		counts[turnID] = len(ordinals)
	}
	r.turnEntryCounts[threadID] = counts
	r.rebuildTurnMarkersLocked(threadID)
	r.rebuildOutputSourcesLocked(threadID)
	return nil
}

func (r *MemoryRepo) deleteIndexedEntriesLocked(threadID string) {
	r.stageJournalLocked(threadID, true)
	delete(r.entries, threadID)
	delete(r.entryOrdinals, threadID)
	delete(r.entryDepths, threadID)
	delete(r.pathIndexes, threadID)
	delete(r.turnEntryOrdinals, threadID)
	delete(r.turnEntryCounts, threadID)
	delete(r.turnMarkers, threadID)
	delete(r.turnRequests, threadID)
	delete(r.activeTurns, threadID)
	delete(r.outputSources, threadID)
}

func (r *MemoryRepo) nextEntryID(threadID string) string {
	for {
		r.seq++
		id := fmt.Sprintf("%s-entry-%d", threadID, r.seq)
		if _, exists := r.entryOrdinals[threadID][id]; !exists {
			return id
		}
	}
}

// entryMetadataLocked resolves an exact journal locator without loading body
// fields. The existing canonical index is the only identity authority.
func (r *MemoryRepo) entryMetadataLocked(threadID, entryID string) (Entry, bool, error) {
	ordinal, ok := r.entryOrdinals[threadID][entryID]
	if !ok {
		return Entry{}, false, nil
	}
	entries := r.entries[threadID]
	if ordinal < 0 || ordinal >= len(entries) {
		return Entry{}, true, ErrAuthorityCorrupt
	}
	entry := entries[ordinal]
	depth, depthOK := r.entryDepths[threadID][entryID]
	if entry.ID != entryID || entry.ThreadID != threadID || !depthOK || depth <= 0 || entry.PathDepth != depth {
		return Entry{}, true, ErrAuthorityCorrupt
	}
	return entry, true, nil
}

func (r *MemoryRepo) Entry(_ context.Context, threadID, entryID string) (Entry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, found, err := r.entryMetadataLocked(threadID, entryID)
	if err != nil {
		return Entry{}, err
	}
	if !found {
		return Entry{}, ErrEntryNotFound
	}
	entry, err = r.completeEntryLocked(entry)
	if err != nil {
		return Entry{}, err
	}
	if err := ValidateEntryIntegrity(entry); err != nil {
		return Entry{}, err
	}
	return cloneEntry(entry), nil
}

func (r *MemoryRepo) Entries(_ context.Context, threadID string) ([]Entry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.threads[threadID]; !ok {
		return nil, ErrThreadNotFound
	}
	return r.completeEntriesLocked(r.entries[threadID])
}

func (r *MemoryRepo) CanonicalTurnEntries(_ context.Context, threadID, turnID, runID string) ([]Entry, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.threads[threadID]; !ok {
		if _, deleted := r.tombstones[threadID]; deleted {
			return nil, false, ErrThreadDeleted
		}
		return nil, false, ErrThreadNotFound
	}
	ordinals := r.turnEntryOrdinals[threadID][turnID]
	if len(ordinals) == 0 {
		return nil, false, nil
	}
	if r.turnEntryCounts[threadID][turnID] != len(ordinals) {
		return nil, true, ErrAuthorityCorrupt
	}
	all := r.entries[threadID]
	entries := make([]Entry, 0, len(ordinals))
	previous := -1
	for _, ordinal := range ordinals {
		if ordinal <= previous || ordinal < 0 || ordinal >= len(all) {
			return nil, true, ErrAuthorityCorrupt
		}
		entry, err := r.completeEntryLocked(all[ordinal])
		if err != nil {
			return nil, true, err
		}
		if entry.ThreadID != threadID || entry.TurnID != turnID {
			return nil, true, ErrAuthorityCorrupt
		}
		if err := ValidateEntryIntegrity(entry); err != nil {
			return nil, true, err
		}
		entries = append(entries, cloneEntry(entry))
		previous = ordinal
	}
	entries = CanonicalTurnEntriesForRead(entries)
	if err := r.validateCanonicalTurnLinksLocked(threadID, entries); err != nil {
		return nil, true, err
	}
	if err := ValidateCanonicalTurnEntries(entries, threadID, turnID, runID); err != nil {
		return nil, true, err
	}
	return entries, true, nil
}

func (r *MemoryRepo) validateCanonicalTurnLinksLocked(threadID string, entries []Entry) error {
	return validateCanonicalTurnLinksWithReader(context.Background(), entries, func(id string) (Entry, error) {
		entry, _, err := r.canonicalTurnEntryLocked(threadID, id)
		return entry, err
	})
}

// CanonicalTurnEntriesForRead excludes retry/fork structural closures when the
// same turn already has its execution terminal. A copied unfinished turn keeps
// its branch boundary as the only canonical terminal.
func CanonicalTurnEntriesForRead(entries []Entry) []Entry {
	hasExecutionTerminal := false
	for _, entry := range entries {
		if entry.Type == EntryTurnMarker && terminalTurnMarker(entry.TurnStatus) && entry.Metadata["authority_kind"] != "branch_boundary" {
			hasExecutionTerminal = true
			break
		}
	}
	if !hasExecutionTerminal {
		return entries
	}
	filtered := make([]Entry, 0, len(entries))
	for _, entry := range entries {
		if entry.Type == EntryTurnMarker && terminalTurnMarker(entry.TurnStatus) && entry.Metadata["authority_kind"] == "branch_boundary" {
			continue
		}
		filtered = append(filtered, entry)
	}
	return filtered
}

func ValidateCanonicalTurnEntries(entries []Entry, threadID, turnID, runID string) error {
	threadID = strings.TrimSpace(threadID)
	turnID = strings.TrimSpace(turnID)
	runID = strings.TrimSpace(runID)
	if threadID == "" || turnID == "" || runID == "" || len(entries) == 0 {
		return ErrAuthorityCorrupt
	}
	seenIDs := make(map[string]int, len(entries))
	startedIndex := -1
	terminalIndex := -1
	storedRunID := ""
	userEntries := 0
	var retrySource *CanonicalTurnRetrySource
	for index, entry := range entries {
		if entry.ThreadID != threadID || entry.TurnID != turnID || strings.TrimSpace(entry.ID) == "" {
			return ErrAuthorityCorrupt
		}
		if _, duplicate := seenIDs[entry.ID]; duplicate {
			return ErrAuthorityCorrupt
		}
		seenIDs[entry.ID] = index
		if isCanonicalUserEntry(entry) {
			userEntries++
		}
		if entry.Type != EntryTurnMarker {
			continue
		}
		if entry.TurnStatus == TurnStarted {
			if startedIndex >= 0 {
				return ErrAuthorityCorrupt
			}
			startedIndex = index
			storedRunID = strings.TrimSpace(entry.RunID)
			var err error
			retrySource, err = CanonicalTurnRetrySourceForStartedEntry(entry)
			if err != nil {
				return err
			}
		}
		// TurnWaiting is an unresolved interaction boundary, not the final
		// outcome of the turn. A later interaction result and one final marker
		// may therefore follow it on the same canonical path.
		if terminalTurnMarker(entry.TurnStatus) && entry.TurnStatus != TurnWaiting {
			if terminalIndex >= 0 {
				return ErrAuthorityCorrupt
			}
			terminalIndex = index
		}
	}
	if startedIndex != 0 || storedRunID == "" || (terminalIndex >= 0 && terminalIndex < startedIndex) {
		return ErrAuthorityCorrupt
	}
	if parentIndex, internal := seenIDs[entries[0].ParentID]; internal && parentIndex >= 0 {
		return ErrAuthorityCorrupt
	}
	for index := 1; index < len(entries); index++ {
		entry := entries[index]
		if terminalIndex >= 0 && index > terminalIndex {
			if !isCanonicalPostTerminalTurnEntry(entry) || strings.TrimSpace(entry.ParentID) == "" || entry.ParentID == entry.ID {
				return ErrAuthorityCorrupt
			}
			if parentIndex, internal := seenIDs[entry.ParentID]; internal && parentIndex >= index {
				return ErrAuthorityCorrupt
			}
			continue
		}
		if entry.ParentID != entries[index-1].ID {
			// A turn projection omits thread-scoped queue facts. The repository
			// verifies path membership; this structural check permits only a
			// forward ordinal gap through a parent outside this projection.
			_, internal := seenIDs[entry.ParentID]
			if internal || entry.ParentID == "" || entry.PathDepth <= entries[index-1].PathDepth+1 {
				return ErrAuthorityCorrupt
			}
		}
	}
	if storedRunID != runID {
		return ErrRequestConflict
	}
	kind := entries[0].Metadata[TurnKindMetadataKey]
	if kind != "" && kind != TurnKindContextCompaction && !conversationContinuation(kind) {
		return ErrAuthorityCorrupt
	}
	if (conversationContinuation(kind)) && userEntries != 0 {
		return ErrAuthorityCorrupt
	}
	if kind == TurnKindContextCompaction && (userEntries != 0 || retrySource != nil) {
		return ErrAuthorityCorrupt
	}
	if retrySource != nil && userEntries != 0 {
		return ErrAuthorityCorrupt
	}
	return nil
}

func isCanonicalPostTerminalTurnEntry(entry Entry) bool {
	if entry.Type == EntryCancelRequested && entry.ID == "host-work-stop:"+StableHash(entry.TurnID)[:32] {
		return entry.Metadata["cancellation_source"] == "user_stop" && entry.Metadata["cancellation_mode"] == "immediate"
	}
	if entry.Type == EntryHostWork {
		return validateHostWorkEntry(entry) == nil
	}
	return entry.Type == EntryCustom &&
		entry.Metadata[PendingToolSettlementKindKey] == PendingToolSettlementKind &&
		strings.TrimSpace(entry.Metadata[PendingToolSettlementFingerprintKey]) != "" &&
		strings.TrimSpace(entry.Message.ToolCallID) != "" &&
		strings.TrimSpace(entry.Message.ToolName) != ""
}

func (r *MemoryRepo) Path(ctx context.Context, threadID, leafID string) ([]Entry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.canonicalPathLocked(ctx, threadID, leafID)
}

func (r *MemoryRepo) PathPage(ctx context.Context, threadID, leafID, beforeEntryID string, limit int) (PathPage, error) {
	if limit <= 0 {
		return PathPage{}, errors.New("path page limit must be positive")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.pathPageLocked(ctx, threadID, leafID, beforeEntryID, limit)
}

func (r *MemoryRepo) MoveLeaf(ctx context.Context, threadID, entryID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	meta, ok := r.threads[threadID]
	if !ok {
		return ErrThreadNotFound
	}
	if err := lifecycleRejectsWrite(meta); err != nil {
		return err
	}
	if entryID != "" && !containsEntry(r.entries[threadID], entryID) {
		return ErrEntryNotFound
	}
	path, err := r.canonicalPathLocked(ctx, threadID, entryID)
	if err != nil {
		return err
	}
	works, _, err := hostWorksFromPath(path)
	if err != nil {
		return err
	}
	if len(works) != 0 && meta.LeafID != entryID {
		previous, err := r.canonicalPathLocked(ctx, threadID, meta.LeafID)
		if err != nil {
			return err
		}
		if err := validateWritableWorkMove(previous, works, func(cancel Entry) (bool, error) { return containsEntry(path, cancel.ID), nil }); err != nil {
			return err
		}
	}
	for _, w := range pendingHostWorks(works) {
		if _, ok := r.entryOrdinals[threadID][hostWorkEntryID(w.ID, true)]; ok {
			return ErrRequestConflict
		}
	}
	meta.LeafID = entryID
	meta.UpdatedAt = time.Now()
	r.setThreadLocked(threadID, meta)
	return nil
}

func (r *MemoryRepo) Fork(ctx context.Context, opts ForkOptions) (ThreadMeta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.forkLocked(ctx, opts)
}

func (r *MemoryRepo) forkLocked(ctx context.Context, opts ForkOptions) (ThreadMeta, error) {
	if opts.Position == "" {
		opts.Position = ForkAt
	}
	sourceMeta, ok := r.threads[opts.SourceThreadID]
	if !ok {
		return ThreadMeta{}, ErrThreadNotFound
	}
	if sourceMeta.IsClosed() {
		return ThreadMeta{}, ErrThreadClosed
	}
	targetID := opts.EntryID
	if targetID == "" && !opts.EntryIDPinned {
		targetID = sourceMeta.LeafID
	}
	if opts.Position == ForkBefore {
		entry, ok := findEntry(r.entries[opts.SourceThreadID], targetID)
		if !ok {
			return ThreadMeta{}, ErrEntryNotFound
		}
		targetID = entry.ParentID
	}
	now := opts.Now
	if now.IsZero() {
		now = time.Now()
	}
	newID := opts.NewThreadID
	if existing, ok := r.threads[newID]; newID != "" && ok {
		if forkDestinationMatches(existing, opts, targetID) {
			return existing, nil
		}
		return ThreadMeta{}, ErrThreadExists
	}
	path, err := r.canonicalPathLocked(context.Background(), opts.SourceThreadID, targetID)
	if err != nil {
		return ThreadMeta{}, err
	}
	if opts.ReferenceHistory {
		path, err = referenceForkPath(ctx, opts.SourceThreadID, path, now)
		if err != nil {
			return ThreadMeta{}, err
		}
	}
	if newID == "" {
		for {
			r.seq++
			newID = fmt.Sprintf("%s-fork-%d", opts.SourceThreadID, r.seq)
			if _, ok := r.threads[newID]; !ok {
				break
			}
		}
	}
	if _, deleted := r.tombstones[newID]; deleted {
		return ThreadMeta{}, ErrForkDestinationConflict
	}
	if len(r.entries[newID]) > 0 {
		return ThreadMeta{}, ErrThreadExists
	}
	closure := artifact.CloneClosure(opts.ArtifactClosure)
	if artifact.IsZeroClosure(closure) {
		closure, err = r.artifactClosureLocked(opts.SourceThreadID, newID, path)
		if err != nil {
			return ThreadMeta{}, err
		}
	}
	if err := r.validateArtifactClosureLocked(opts.SourceThreadID, newID, path, closure); err != nil {
		return ThreadMeta{}, err
	}
	meta := ThreadMeta{
		ID: newID, ForkedFromThreadID: opts.SourceThreadID, ForkedFromEntryID: targetID,
		ReferenceHistory: opts.ReferenceHistory,
		OriginRequestKey: strings.TrimSpace(opts.OriginRequestKey), OriginFingerprint: strings.TrimSpace(opts.OriginFingerprint),
		CreatedAt: now, UpdatedAt: now,
	}
	applyForkDestinationMeta(&meta, opts.DestinationMeta)
	if err := ValidateThreadMetaAuthority(meta); err != nil {
		return ThreadMeta{}, err
	}
	if parentID := strings.TrimSpace(meta.ParentThreadID); parentID != "" {
		parent, ok := r.threads[parentID]
		if !ok {
			return ThreadMeta{}, fmt.Errorf("%w: parent thread %q", ErrInvalidThreadAuthority, parentID)
		}
		if parent.IsClosed() {
			return ThreadMeta{}, ErrThreadClosed
		}
	}
	meta, forkedEntries, oldToNew, err := projectForkPath(ctx, path, meta, now, func() string {
		r.seq++
		return fmt.Sprintf("%s-entry-%d", newID, r.seq)
	})
	if err != nil {
		return ThreadMeta{}, err
	}
	stagedArtifacts, err := r.stageArtifactForkLocked(closure, oldToNew, now)
	if err != nil {
		return ThreadMeta{}, err
	}
	for _, item := range closure.Items {
		entry, ok := memoryEntryByID(forkedEntries, oldToNew[item.SourceEntryID])
		if !ok || entry.Message.ToolResult == nil || entry.Message.ToolResult.FullOutput == nil || !reflect.DeepEqual(*entry.Message.ToolResult.FullOutput, item.Ref) {
			return ThreadMeta{}, ErrAuthorityCorrupt
		}
	}
	var forkedTodo AgentTodoState
	for _, entry := range forkedEntries {
		if entry.Type != EntryUserMessage || fallbackThreadTitle(entry.Message) == "" {
			continue
		}
		meta, _, err = installFallbackThreadTitle(meta, entry.Message, now)
		if err != nil {
			return ThreadMeta{}, err
		}
		break
	}
	hasForkedTodo := false
	if todo, ok := r.todos[opts.SourceThreadID]; ok && !opts.ReferenceHistory {
		todo.ThreadID = newID
		forkedTodo = cloneAgentTodoState(todo)
		hasForkedTodo = true
	}
	if err := r.replaceIndexedEntriesLocked(newID, forkedEntries); err != nil {
		return ThreadMeta{}, err
	}
	r.setThreadLocked(newID, meta)
	for key, record := range stagedArtifacts {
		r.setArtifactLocked(key, record)
	}
	if hasForkedTodo {
		r.setTodoLocked(newID, forkedTodo)
	}
	_ = ctx
	return meta, nil
}

func (r *MemoryRepo) ForkWithInitialEntry(ctx context.Context, opts ForkOptions, initial Entry) (ThreadMeta, Entry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	seqBefore := r.seq
	forked, err := r.forkLocked(ctx, opts)
	if err != nil {
		return ThreadMeta{}, Entry{}, err
	}
	initial.ThreadID = forked.ID
	saved, err := r.appendLocked(ctx, initial, AppendOptions{Now: opts.Now})
	if err != nil {
		r.deleteThreadLocked(forked.ID)
		r.deleteIndexedEntriesLocked(forked.ID)
		r.deleteTodoLocked(forked.ID)
		for key, record := range r.artifacts {
			if record.ThreadID == forked.ID {
				r.deleteArtifactLocked(key)
			}
		}
		r.seq = seqBefore
		return ThreadMeta{}, Entry{}, err
	}
	return r.threads[forked.ID], saved, nil
}

func applyForkDestinationMeta(meta *ThreadMeta, destination *ForkDestinationMeta) {
	if meta == nil || destination == nil {
		return
	}
	meta.ParentThreadID = strings.TrimSpace(destination.ParentThreadID)
	meta.ParentTurnID = strings.TrimSpace(destination.ParentTurnID)
	meta.TaskName = strings.TrimSpace(destination.TaskName)
	meta.TaskDescription = strings.TrimSpace(destination.TaskDescription)
	meta.AgentPath = strings.TrimSpace(destination.AgentPath)
	meta.HostProfileRef = strings.TrimSpace(destination.HostProfileRef)
	meta.ForkMode = strings.TrimSpace(destination.ForkMode)
	meta.Lifecycle = destination.Lifecycle
}

func forkDestinationMatches(meta ThreadMeta, opts ForkOptions, targetID string) bool {
	return strings.TrimSpace(opts.OriginRequestKey) != "" &&
		meta.OriginRequestKey == strings.TrimSpace(opts.OriginRequestKey) &&
		meta.OriginFingerprint == strings.TrimSpace(opts.OriginFingerprint) &&
		meta.ForkedFromThreadID == opts.SourceThreadID &&
		meta.ForkedFromEntryID == targetID &&
		meta.ReferenceHistory == opts.ReferenceHistory &&
		MatchesForkDestinationMeta(meta, opts.DestinationMeta)
}

// MatchesForkDestinationMeta reports whether persisted ownership metadata
// exactly matches the fork plan. It is used for replay idempotency.
func MatchesForkDestinationMeta(meta ThreadMeta, destination *ForkDestinationMeta) bool {
	want := ThreadMeta{}
	applyForkDestinationMeta(&want, destination)
	return meta.ParentThreadID == want.ParentThreadID &&
		meta.ParentTurnID == want.ParentTurnID &&
		meta.TaskName == want.TaskName &&
		meta.TaskDescription == want.TaskDescription &&
		meta.AgentPath == want.AgentPath &&
		meta.HostProfileRef == want.HostProfileRef &&
		meta.ForkMode == want.ForkMode
}

type FileRepo struct {
	root string
	mu   sync.Mutex
	mem  *MemoryRepo
}

func NewFileRepo(root string) *FileRepo {
	return &FileRepo{root: root, mem: NewMemoryRepo()}
}

func (r *FileRepo) CreateThread(ctx context.Context, meta ThreadMeta) (ThreadMeta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.load(ctx); err != nil {
		return ThreadMeta{}, err
	}
	meta, err := r.mem.CreateThread(ctx, meta)
	if err != nil {
		return ThreadMeta{}, err
	}
	return meta, r.saveThread(meta)
}

func (r *FileRepo) ReadAgentTodoState(ctx context.Context, threadID string) (AgentTodoState, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.load(ctx); err != nil {
		return AgentTodoState{}, err
	}
	return r.mem.ReadAgentTodoState(ctx, threadID)
}

func (r *FileRepo) CompareAndSwapAgentTodoState(ctx context.Context, state AgentTodoState, expectedVersion int64) (AgentTodoState, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.load(ctx); err != nil {
		return AgentTodoState{}, err
	}
	updated, err := r.mem.CompareAndSwapAgentTodoState(ctx, state, expectedVersion)
	if err != nil {
		return AgentTodoState{}, err
	}
	if err := r.saveAgentTodoState(updated); err != nil {
		return AgentTodoState{}, err
	}
	return updated, nil
}

func (r *FileRepo) Thread(ctx context.Context, threadID string) (ThreadMeta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.load(ctx); err != nil {
		return ThreadMeta{}, err
	}
	return r.mem.Thread(ctx, threadID)
}

func (r *FileRepo) ListThreads(ctx context.Context, opts ListThreadsOptions) ([]ThreadMeta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.load(ctx); err != nil {
		return nil, err
	}
	return r.mem.ListThreads(ctx, opts)
}

func (r *FileRepo) UpdateThread(ctx context.Context, meta ThreadMeta) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.load(ctx); err != nil {
		return err
	}
	if err := r.mem.UpdateThread(ctx, meta); err != nil {
		return err
	}
	return r.saveThread(meta)
}

func (r *FileRepo) Append(ctx context.Context, entry Entry, opts AppendOptions) (Entry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.load(ctx); err != nil {
		return Entry{}, err
	}
	entry, err := r.mem.Append(ctx, entry, opts)
	if err != nil {
		return Entry{}, err
	}
	if err := r.appendEntry(entry); err != nil {
		return Entry{}, err
	}
	meta, err := r.mem.Thread(ctx, entry.ThreadID)
	if err != nil {
		return Entry{}, err
	}
	if err := r.saveThread(meta); err != nil {
		return entry, AppendCommittedError{Err: err}
	}
	return entry, nil
}

func (r *FileRepo) Entry(ctx context.Context, threadID, entryID string) (Entry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.load(ctx); err != nil {
		return Entry{}, err
	}
	return r.mem.Entry(ctx, threadID, entryID)
}

func (r *FileRepo) Entries(ctx context.Context, threadID string) ([]Entry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.load(ctx); err != nil {
		return nil, err
	}
	return r.mem.Entries(ctx, threadID)
}

func (r *FileRepo) CanonicalTurnEntries(ctx context.Context, threadID, turnID, runID string) ([]Entry, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.load(ctx); err != nil {
		return nil, false, err
	}
	return r.mem.CanonicalTurnEntries(ctx, threadID, turnID, runID)
}

func (r *FileRepo) ListCanonicalTurns(ctx context.Context, opts ListCanonicalTurnsOptions) (CanonicalTurnsPage, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.load(ctx); err != nil {
		return CanonicalTurnsPage{}, err
	}
	return r.mem.ListCanonicalTurns(ctx, opts)
}

func (r *FileRepo) Path(ctx context.Context, threadID, leafID string) ([]Entry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.load(ctx); err != nil {
		return nil, err
	}
	return r.mem.Path(ctx, threadID, leafID)
}

func (r *FileRepo) PathPage(ctx context.Context, threadID, leafID, beforeEntryID string, limit int) (PathPage, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.load(ctx); err != nil {
		return PathPage{}, err
	}
	return r.mem.PathPage(ctx, threadID, leafID, beforeEntryID, limit)
}

func (r *FileRepo) MoveLeaf(ctx context.Context, threadID, entryID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.load(ctx); err != nil {
		return err
	}
	if err := r.mem.MoveLeaf(ctx, threadID, entryID); err != nil {
		return err
	}
	meta, err := r.mem.Thread(ctx, threadID)
	if err != nil {
		return err
	}
	return r.saveThread(meta)
}

func (r *FileRepo) Fork(ctx context.Context, opts ForkOptions) (ThreadMeta, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.load(ctx); err != nil {
		return ThreadMeta{}, err
	}
	if opts.NewThreadID != "" {
		source, err := r.mem.Thread(ctx, opts.SourceThreadID)
		if err != nil {
			return ThreadMeta{}, err
		}
		targetID := opts.EntryID
		if targetID == "" && !opts.EntryIDPinned {
			targetID = source.LeafID
		}
		if opts.Position == ForkBefore {
			entry, err := r.mem.Entry(ctx, opts.SourceThreadID, targetID)
			if err != nil {
				return ThreadMeta{}, err
			}
			targetID = entry.ParentID
		}
		if existing, err := r.mem.Thread(ctx, opts.NewThreadID); err == nil {
			if forkDestinationMatches(existing, opts, targetID) {
				return existing, nil
			}
			return ThreadMeta{}, ErrThreadExists
		} else if !errors.Is(err, ErrThreadNotFound) {
			return ThreadMeta{}, err
		}
	}
	meta, err := r.mem.Fork(ctx, opts)
	if err != nil {
		return ThreadMeta{}, err
	}
	entries, err := r.mem.Entries(ctx, meta.ID)
	if err != nil {
		r.rollbackFork(meta.ID)
		return ThreadMeta{}, err
	}
	var todo *AgentTodoState
	if state, ok := r.mem.todos[meta.ID]; ok {
		cloned := cloneAgentTodoState(state)
		todo = &cloned
	}
	if err := persistFileRepoFork(r.root, meta, entries, todo); err != nil {
		r.rollbackFork(meta.ID)
		return ThreadMeta{}, err
	}
	return meta, nil
}

func (r *FileRepo) rollbackFork(threadID string) {
	delete(r.mem.threads, threadID)
	r.mem.deleteIndexedEntriesLocked(threadID)
	delete(r.mem.todos, threadID)
}

func persistFileRepoFork(root string, meta ThreadMeta, entries []Entry, todo *AgentTodoState) error {
	if err := os.MkdirAll(root, 0o700); err != nil {
		return err
	}
	tempDir, err := os.MkdirTemp(filepath.Dir(root), "."+filepath.Base(root)+"-fork-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tempDir)
	threadJSON, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(tempDir, "thread.json"), threadJSON, 0o600); err != nil {
		return err
	}
	var journal bytes.Buffer
	for _, entry := range entries {
		data, err := json.Marshal(entry)
		if err != nil {
			return err
		}
		journal.Write(data)
		journal.WriteByte('\n')
	}
	if err := os.WriteFile(filepath.Join(tempDir, "entries.jsonl"), journal.Bytes(), 0o600); err != nil {
		return err
	}
	if todo != nil {
		data, err := json.MarshalIndent(todo, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(tempDir, "agent_todos.json"), data, 0o600); err != nil {
			return err
		}
	}
	finalDir := filepath.Join(root, safePath(meta.ID))
	if err := os.Rename(tempDir, finalDir); err != nil {
		return err
	}
	return nil
}

func (r *FileRepo) load(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	threads, err := filepath.Glob(filepath.Join(r.root, "*", "thread.json"))
	if err != nil {
		return err
	}
	mem := NewMemoryRepo()
	type legacyPathDepthMigration struct {
		path    string
		entries []Entry
	}
	var legacyPathDepthMigrations []legacyPathDepthMigration
	for _, path := range threads {
		data, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("read thread metadata %s: %w", path, err)
		}
		var meta ThreadMeta
		if err := json.Unmarshal(data, &meta); err != nil {
			return fmt.Errorf("decode thread metadata %s: %w", path, err)
		}
		if meta.ID == "" {
			return fmt.Errorf("%w: thread metadata %s has empty id", ErrInvalidThreadAuthority, path)
		}
		dir := filepath.Dir(path)
		journalPath := filepath.Join(dir, "entries.jsonl")
		entries, err := readEntries(journalPath)
		if err != nil {
			return fmt.Errorf("read thread entries %s: %w", path, err)
		}
		var migratePathDepth bool
		entries, migratePathDepth, err = stageLegacyFileEntryPathDepths(entries)
		if err != nil {
			return fmt.Errorf("migrate thread entry path depths %s: %w", path, err)
		}
		if migratePathDepth {
			legacyPathDepthMigrations = append(legacyPathDepthMigrations, legacyPathDepthMigration{path: journalPath, entries: entries})
		}
		if len(entries) == 0 && strings.TrimSpace(meta.LeafID) != "" {
			return fmt.Errorf("thread metadata %s references leaf %q without journal entries", path, meta.LeafID)
		}
		repairedMeta := reconcileFileThreadLeaf(meta, entries)
		legacyMemory := NewMemoryRepo()
		legacyMemory.threads[meta.ID] = repairedMeta
		legacyMemory.entries[meta.ID] = entries
		if _, err := repairLegacyFallbackThreadTitles(legacyMemory); err != nil {
			return fmt.Errorf("repair thread title %s: %w", path, err)
		}
		repairedMeta = legacyMemory.threads[meta.ID]
		if err := ValidateThreadMetaAuthority(repairedMeta); err != nil {
			return fmt.Errorf("validate thread metadata %s: %w", path, err)
		}
		if repairedMeta != meta {
			meta = repairedMeta
			if err := r.saveThread(meta); err != nil {
				return err
			}
		}
		mem.threads[meta.ID] = meta
		if err := mem.replaceIndexedEntriesLocked(meta.ID, entries); err != nil {
			return fmt.Errorf("index thread entries %s: %w", path, err)
		}
		todoData, err := os.ReadFile(filepath.Join(dir, "agent_todos.json"))
		if err == nil {
			var todo AgentTodoState
			if err := json.Unmarshal(todoData, &todo); err != nil {
				return fmt.Errorf("decode agent todo state for thread %q: %w", meta.ID, err)
			}
			if todo.ThreadID != meta.ID {
				return fmt.Errorf("agent todo state thread id %q does not match %q", todo.ThreadID, meta.ID)
			}
			if err := ValidateAgentTodoItems(todo.Items); err != nil {
				return fmt.Errorf("invalid agent todo state for thread %q: %w", meta.ID, err)
			}
			mem.todos[meta.ID] = cloneAgentTodoState(todo)
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	metas := make([]ThreadMeta, 0, len(mem.threads))
	for _, meta := range mem.threads {
		metas = append(metas, meta)
	}
	if err := ValidateThreadAuthorityGraph(metas); err != nil {
		return err
	}
	for _, migration := range legacyPathDepthMigrations {
		if err := writeEntriesAtomically(migration.path, migration.entries); err != nil {
			return fmt.Errorf("write migrated thread entry path depths %s: %w", migration.path, err)
		}
	}
	r.mem = mem
	return nil
}

func reconcileFileThreadLeaf(meta ThreadMeta, entries []Entry) ThreadMeta {
	// IMPORTANT: entries.jsonl is the durable append journal. If a process writes
	// an entry but exits before refreshing thread.json, reads must repair the
	// effective leaf instead of treating the stale snapshot as authoritative.
	if len(entries) == 0 {
		return meta
	}
	leafIndex := -1
	if meta.LeafID != "" {
		for i, entry := range entries {
			if entry.ID == meta.LeafID {
				leafIndex = i
				break
			}
		}
	}
	if leafIndex == len(entries)-1 {
		return meta
	}
	if leafIndex < 0 && meta.LeafID != "" {
		if newest, ok := newestRootReachableEntry(entries); ok {
			meta.LeafID = newest.ID
			meta.UpdatedAt = newest.CreatedAt
			return meta
		}
		return meta
	}
	reachable := reachableEntryIDs(entries, meta.LeafID)
	for i := len(entries) - 1; i >= 0; i-- {
		entry := entries[i]
		if meta.LeafID == "" || reachable[entry.ParentID] {
			meta.LeafID = entry.ID
			meta.UpdatedAt = entry.CreatedAt
			return meta
		}
	}
	return meta
}

func newestRootReachableEntry(entries []Entry) (Entry, bool) {
	reachable := map[string]bool{"": true}
	var newest Entry
	found := false
	for _, entry := range entries {
		if !reachable[entry.ParentID] {
			continue
		}
		reachable[entry.ID] = true
		newest = entry
		found = true
	}
	return newest, found
}

func reachableEntryIDs(entries []Entry, leafID string) map[string]bool {
	reachable := map[string]bool{"": leafID == ""}
	for _, entry := range entries {
		if leafID == "" || entry.ID == leafID || reachable[entry.ParentID] {
			reachable[entry.ID] = true
		}
	}
	return reachable
}

func (r *FileRepo) saveThread(meta ThreadMeta) error {
	dir := filepath.Join(r.root, safePath(meta.ID))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	data, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "thread.json"), data, 0o600)
}

func (r *FileRepo) saveAgentTodoState(state AgentTodoState) error {
	dir := filepath.Join(r.root, safePath(state.ThreadID))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "agent_todos.json"), data, 0o600)
}

func (r *FileRepo) appendEntry(entry Entry) error {
	dir := filepath.Join(r.root, safePath(entry.ThreadID))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(dir, "entries.jsonl"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(data, '\n')); err != nil {
		return err
	}
	return f.Sync()
}

func BuildContext(path []Entry, opts ContextOptions) []session.Message {
	messages, _ := BuildContextChecked(path, opts)
	return messages
}

func BuildContextChecked(path []Entry, opts ContextOptions) ([]session.Message, error) {
	projection, err := BuildProviderContext(path)
	return projection.Messages(), err
}

func BuildContextProjection(path []Entry, opts ContextProjectionOptions) ContextProjection {
	projection, _ := BuildContextProjectionChecked(path, opts)
	return projection
}

func BuildContextProjectionChecked(path []Entry, opts ContextProjectionOptions) (ContextProjection, error) {
	if opts.Purpose == "" {
		opts.Purpose = ProjectionProviderRequest
	}
	projection, err := BuildProviderContext(path)
	if err != nil {
		return ContextProjection{}, err
	}
	return ContextProjection{Messages: projection.Messages(), Segments: projectedSegments(projection.Entries, projection.Messages(), opts.Purpose)}, nil
}

func retryProjectedContextPath(path []Entry) ([]Entry, error) {
	if len(path) == 0 {
		return nil, nil
	}
	// Forward-only paths need validation but no second array of entries.
	// Isolate the prefix before the first destructive retry selection.
	projected := path[:0]
	copied := false
	type contextPosition struct {
		pathIndex       int
		projectedLength int
	}
	positions := make(map[string]contextPosition, len(path))
	for index, entry := range path {
		if strings.TrimSpace(entry.ID) == "" {
			return nil, ErrAuthorityCorrupt
		}
		if _, duplicate := positions[entry.ID]; duplicate {
			return nil, ErrAuthorityCorrupt
		}
		if entry.Type == EntryTurnMarker && entry.TurnStatus == TurnStarted {
			retrySource, err := CanonicalTurnRetrySourceForStartedEntry(entry)
			if err != nil {
				return nil, err
			}
			if retrySource != nil {
				source, ok := positions[retrySource.EntryID]
				if !ok || source.pathIndex >= index || validateRetrySourcePathIndex(path, source.pathIndex, retrySource.TurnID, retrySource.EntryID) != nil {
					return nil, ErrAuthorityCorrupt
				}
				if source.projectedLength <= 0 || source.projectedLength > len(projected) || projected[source.projectedLength-1].ID != retrySource.EntryID {
					return nil, ErrAuthorityCorrupt
				}
				if !copied {
					isolated := make([]Entry, len(projected), len(path))
					copy(isolated, projected)
					projected = isolated
					copied = true
				}
				projected, err = selectRetryHistory(projected, source.projectedLength, retrySource.TurnID)
				if err != nil {
					return nil, err
				}
				// A retained fact can itself be a released savepoint parent.
				for i := source.projectedLength; i < len(projected); i++ {
					id := projected[i].ID
					positions[id] = contextPosition{pathIndex: positions[id].pathIndex, projectedLength: i + 1}
				}
			}
		}
		if copied {
			projected = append(projected, entry)
		} else {
			projected = path[:index+1]
		}
		positions[entry.ID] = contextPosition{pathIndex: index, projectedLength: len(projected)}
	}
	return projected, nil
}

// Keep a chronological subsequence. An applied correction can have its request
// before the checkpoint and its resolution after it. The reducer validates the
// pair at the application point, including requests already in the prefix.
func selectRetryHistory(projected []Entry, prefix int, turnID string) ([]Entry, error) {
	suffix := projected[prefix:]
	applied := make(map[string]bool)
	for _, entry := range suffix {
		if entry.Type == EntrySteeringApplied && entry.TurnID == turnID {
			resolution, err := DecodeSteeringResolution(entry)
			if err != nil {
				return nil, err
			}
			applied[resolution.SteeringID] = true
		}
	}
	kept := projected[:prefix]
	for _, entry := range suffix {
		switch entry.Type {
		case EntryParentEvent:
			// Parent event receipts belong to the thread across attempts.
		case EntrySteeringRequested:
			if !applied[entry.ID] {
				continue
			}
		case EntryModelContext, EntryParentEventsAdmitted, EntrySteeringApplied:
			if entry.TurnID != turnID {
				continue
			}
		default:
			continue
		}
		kept = append(kept, entry)
	}
	clear(projected[len(kept):])
	return kept, nil
}

// projectCheckpoint resolves message identities, including derived messages,
// rather than guessing from physical journal adjacency.
func projectCheckpoint(history []session.Message, entry Entry, path []Entry) ([]session.Message, error) {
	return projectCheckpointWithSource(history, entry, nil, func(id string) (session.Message, error) {
		for _, message := range history {
			if message.EntryID == id {
				return message, nil
			}
		}
		source, err := ProjectProviderEntries(path)
		if err != nil {
			return session.Message{}, err
		}
		for _, message := range source {
			if message.EntryID == id {
				return message, nil
			}
		}
		return session.Message{}, ErrAuthorityCorrupt
	})
}

// checkpointSplit returns the number of visible messages covered by the head.
// Both IDs must describe the same cut, including at released projection changes.
func checkpointSplit(history []session.Message, entry Entry, boundaries []resumeBoundary) (int, error) {
	cut, first := -1, -1
	if entry.FirstKeptEntryID == "" {
		first = len(history)
	}
	for i, message := range history {
		if message.Kind == session.MessageKindCompactionSummary || message.Role == "" {
			continue
		}
		if message.EntryID == entry.CompactedThroughEntryID {
			if cut >= 0 {
				return 0, fmt.Errorf("%w: duplicate cut", ErrAuthorityCorrupt)
			}
			cut = i + 1
		}
		if entry.FirstKeptEntryID != "" && message.EntryID == entry.FirstKeptEntryID {
			if first >= 0 {
				return 0, fmt.Errorf("%w: duplicate first kept", ErrAuthorityCorrupt)
			}
			first = i
		}
	}
	// Consecutive retired instructions occupy the same position today. A
	// released boundary naming one must respect the original adjacent IDs.
	for i, marker := range boundaries {
		at := marker.before
		if marker.id == entry.CompactedThroughEntryID {
			next := ""
			if i+1 < len(boundaries) && boundaries[i+1].before == marker.before {
				next = boundaries[i+1].id
			} else if at < len(history) {
				next = history[at].EntryID
			}
			if next != entry.FirstKeptEntryID {
				return 0, ErrAuthorityCorrupt
			}
			return at, nil
		}
		if marker.id == entry.FirstKeptEntryID && cut == at && (i == 0 || boundaries[i-1].before != marker.before) {
			return cut, nil
		}
	}
	if cut < 0 || first < cut || first > len(history) || entry.CompactedThroughEntryID == entry.FirstKeptEntryID {
		return 0, fmt.Errorf("%w: compaction %q has missing or conflicting canonical boundaries", ErrAuthorityCorrupt, entry.ID)
	}
	// Older checkpoints predate derived interruption facts. Keep those facts
	// in the tail while rejecting any gap containing other model messages.
	for _, message := range history[cut:first] {
		if message.Kind != session.MessageKindTurnInterruption {
			return 0, fmt.Errorf("%w: compaction %q skips a canonical message", ErrAuthorityCorrupt, entry.ID)
		}
	}
	return cut, nil
}

func projectCheckpointWithSource(history []session.Message, entry Entry, boundaries []resumeBoundary, userSource func(string) (session.Message, error)) ([]session.Message, error) {
	first, err := checkpointSplit(history, entry, boundaries)
	if err != nil {
		return nil, err
	}
	head := history[:first]
	var baseline *session.ModelContextSnapshot
	for _, message := range head {
		if message.ModelContextSnapshot != nil {
			baseline = message.ModelContextSnapshot
		}
	}
	// The generator carries the prior Goal baseline when compacting the
	// entire context. A partial cut uses the new head after the summary.
	if entry.FirstKeptEntryID != "" && len(head) > 0 && head[0].Kind == session.MessageKindCompactionSummary {
		head = head[1:]
	}
	if !reflect.DeepEqual(baseline, entry.ModelContextBaseline) || session.CurrentGoalContext(head) != entry.GoalContextBaseline {
		return nil, fmt.Errorf("%w: compaction %q has inconsistent context baseline", ErrAuthorityCorrupt, entry.ID)
	}
	return checkpointContextMessages(entry, history[first:], userSource)
}

func checkpointContextMessages(entry Entry, tail []session.Message, userSource func(string) (session.Message, error)) ([]session.Message, error) {
	if err := session.ValidateToolHistory(tail); err != nil {
		return nil, fmt.Errorf("%w: compaction %q retained history: %v", ErrAuthorityCorrupt, entry.ID, err)
	}
	if entry.Summary == "" {
		return nil, fmt.Errorf("%w: compaction %q has an empty summary", ErrAuthorityCorrupt, entry.ID)
	}
	kept := make([]session.Message, 0, len(entry.KeptUserEntryIDs))
	seen := make(map[string]bool, len(entry.KeptUserEntryIDs))
	for _, id := range entry.KeptUserEntryIDs {
		if seen[id] {
			return nil, fmt.Errorf("%w: duplicate retained user", ErrAuthorityCorrupt)
		}
		seen[id] = true
		message, err := userSource(id)
		if err != nil {
			return nil, err
		}
		if message.EntryID != id || message.Role != session.User {
			return nil, fmt.Errorf("%w: compaction %q retained user %q is missing or invalid", ErrAuthorityCorrupt, entry.ID, id)
		}
		kept = append(kept, message)
	}
	summary := compaction.BuildCheckpointMessage(entry.Summary, kept, tail)
	summary.EntryID, summary.ParentEntryID = entry.ID, entry.ParentID
	summary.ModelContextSnapshot = session.CloneModelContext(entry.ModelContextBaseline)
	summary.GoalContextBaseline = entry.GoalContextBaseline
	summary.CompactionOperationID = entry.CompactionOperationID
	summary.CompactionID, summary.CompactionGeneration, summary.CompactionWindowID = entry.CompactionID, entry.CompactionGeneration, entry.CompactionWindowID
	return append([]session.Message{summary}, tail...), nil
}

func projectedSegments(path []Entry, messages []session.Message, purpose ProjectionPurpose) []ProjectedSegment {
	if len(messages) == 0 {
		return nil
	}
	entriesByID := make(map[string]Entry, len(path))
	for _, entry := range path {
		entriesByID[entry.ID] = entry
	}
	segments := make([]ProjectedSegment, 0, len(messages))
	for i, msg := range messages {
		seg := ProjectedSegment{
			EntryID:       msg.EntryID,
			MessageIndex:  i,
			Role:          msg.Role,
			ToolCallID:    msg.ToolCallID,
			ToolName:      msg.ToolName,
			TokenEstimate: contextpolicy.EstimateMessageTokens(msg),
		}
		if purpose == ProjectionTestUI {
			seg.ArtifactRefs = messageArtifactRefs(msg)
			seg.UIPreview = previewMessageContent(msg.Content, 240)
		}
		if entry, ok := entriesByID[msg.EntryID]; ok {
			seg.EntryType = entry.Type
		} else if source, ok := entriesByID[msg.ParentEntryID]; ok && msg.EntryID == source.ID+":result" {
			seg.EntryType = source.Type
		} else if msg.Kind == session.MessageKindCompactionSummary {
			seg.EntryType = EntryCompaction
		}
		segments = append(segments, seg)
	}
	return segments
}

func messageArtifactRefs(msg session.Message) []artifact.Ref {
	if msg.ToolResult == nil || msg.ToolResult.FullOutput == nil {
		return nil
	}
	return []artifact.Ref{*msg.ToolResult.FullOutput}
}

func previewMessageContent(value string, max int) string {
	if max <= 0 || len(value) <= max {
		return value
	}
	return value[:max] + "..."
}

func messagesForEntries(entries []Entry) []session.Message {
	out := make([]session.Message, 0, len(entries))
	for _, entry := range entries {
		if entry.Message.Role == "" {
			continue
		}
		msg := session.CloneMessage(entry.Message)
		msg.EntryID = entry.ID
		msg.ParentEntryID = entry.ParentID
		out = append(out, msg)
	}
	return out
}

type interactionResolutionProjection struct {
	Accepted bool              `json:"accepted"`
	Redacted bool              `json:"redacted,omitempty"`
	Outcome  string            `json:"outcome,omitempty"`
	Approved *bool             `json:"approved,omitempty"`
	Input    map[string]string `json:"input,omitempty"`
	At       time.Time         `json:"at"`
}

type interactionResponseMessage struct {
	Type                  string            `json:"type"`
	Answers               map[string]string `json:"answers,omitempty"`
	SecretAnswersRedacted bool              `json:"secret_answers_redacted,omitempty"`
	Outcome               string            `json:"outcome,omitempty"`
}

func decodeInteractionResolution(entry Entry) (interactionResolutionProjection, error) {
	var resolution interactionResolutionProjection
	decoder := json.NewDecoder(bytes.NewReader(entry.Payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&resolution); err != nil {
		return resolution, fmt.Errorf("%w: invalid interaction resolution: %v", ErrAuthorityCorrupt, err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return resolution, fmt.Errorf("%w: invalid interaction resolution: %v", ErrAuthorityCorrupt, err)
	}
	return resolution, nil
}

func isResumeStart(entry Entry) bool {
	return entry.Type == EntryTurnMarker && entry.TurnStatus == TurnStarted && entry.Metadata[TurnKindMetadataKey] == TurnKindResume
}

func appendProviderVisible(messages []session.Message, entry Entry) ([]session.Message, error) {
	switch entry.Type {
	case EntryReferenceHistory:
		message, err := referenceProviderMessage(entry)
		if err != nil {
			return nil, err
		}
		messages = append(messages, message)
	case EntryTurnMarker:
		// A Retry inherits the source turn kind for execution. Only an explicit
		// Resume admits a new instruction, already present at a retry boundary.
		if isResumeStart(entry) && entry.Metadata[RetrySourceEntryIDMetadataKey] == "" {
			messages = append(messages, session.Message{Role: session.User, Kind: session.MessageKindTurnResume, Content: `{"type":"turn_resume","message":"The user explicitly resumed the stopped task. Continue from the recorded history and confirmed tool results. Do not assume partial output is complete or replay uncertain effects."}`, EntryID: entry.ID, ParentEntryID: entry.ParentID})
		}
		if entry.TurnStatus == TurnAborted {
			outcome := "cancelled"
			if entry.Metadata["recoverable"] == "true" || entry.Metadata[TurnFailureCodeMetadataKey] == TurnFailureInterrupted {
				outcome = "interrupted"
			}
			content, err := json.Marshal(struct {
				Type    string `json:"type"`
				TurnID  string `json:"turn_id"`
				RunID   string `json:"run_id"`
				Outcome string `json:"outcome"`
				Message string `json:"message"`
			}{"turn_interruption", entry.TurnID, entry.RunID, outcome,
				"This execution stopped before normal completion. Retained assistant output may be incomplete. Use recorded tool results to determine confirmed outcomes; do not infer completion or retry safety from partial output."})
			if err != nil {
				return nil, err
			}
			messages = append(messages, session.Message{Role: session.User, Kind: session.MessageKindTurnInterruption, Content: string(content), EntryID: entry.ID, ParentEntryID: entry.ParentID})
		}
	case EntryUserMessage, EntryAssistantMessage, EntryToolCall, EntryToolResult, EntryModelContext, EntryParentEventsAdmitted, EntryHostWorkAdmitted, EntryGoalContext:
		if entry.Message.Role != "" {
			// Drop presentation before cloning, especially for dense tool histories.
			msg := entry.Message
			msg.Activity = nil
			if entry.Type == EntryUserMessage {
				var err error
				msg, err = providerVisibleUserMessage(entry)
				if err != nil {
					return nil, err
				}
				msg.Activity = nil
			} else {
				msg = session.CloneMessage(msg)
			}
			msg.EntryID = entry.ID
			msg.ParentEntryID = entry.ParentID
			messages = append(messages, msg)
			if entry.Type == EntryToolCall {
				result, ok, err := controlstate.ResultMessage(msg)
				if err != nil {
					return nil, err
				}
				if ok {
					messages = append(messages, result)
				}
			}
		}
	case EntryInteractionDone:
		resolution, err := decodeInteractionResolution(entry)
		if err != nil {
			return nil, err
		}
		interactionID := strings.TrimPrefix(entry.ID, "interaction-resolved:")
		if interactionID == entry.ID || strings.TrimSpace(interactionID) == "" {
			return nil, fmt.Errorf("%w: invalid interaction resolution id %q", ErrAuthorityCorrupt, entry.ID)
		}
		if toolInputSource(messages, interactionID) {
			content, err := json.Marshal(interactionResponseMessage{Type: "interaction_response", Answers: resolution.Input, SecretAnswersRedacted: resolution.Redacted, Outcome: resolution.Outcome})
			if err != nil {
				return nil, err
			}
			messages = append(messages, session.Message{Role: session.User, Kind: session.MessageKindControlSignal, Content: string(content), EntryID: entry.ID, ParentEntryID: entry.ParentID})
			break
		}
		toolName := providerToolNameForCall(messages, interactionID)
		isAskUser := false
		for _, message := range messages {
			if message.ToolCallID == interactionID && session.IsAskUserTool(message) {
				isAskUser = true
				break
			}
		}
		if (len(resolution.Input) != 0 || resolution.Redacted) && !isAskUser {
			return nil, fmt.Errorf("%w: interaction resolution %q has no matching ask_user call", ErrAuthorityCorrupt, entry.ID)
		}
		if isAskUser && (len(resolution.Input) != 0 || resolution.Redacted || resolution.Outcome != "") {
			content, err := json.Marshal(interactionResponseMessage{
				Type:                  "interaction_response",
				Answers:               resolution.Input,
				SecretAnswersRedacted: resolution.Redacted,
				Outcome:               resolution.Outcome,
			})
			if err != nil {
				return nil, fmt.Errorf("%w: encode interaction response: %v", ErrAuthorityCorrupt, err)
			}
			status := "success"
			if !resolution.Accepted {
				switch strings.ToLower(strings.TrimSpace(resolution.Outcome)) {
				case "cancelled", "canceled":
					status = "canceled"
				case "failed", "error":
					status = "error"
				default:
					status = "declined"
				}
			}
			messages = append(messages, session.Message{
				Role: session.Tool, Content: string(content), ToolCallID: interactionID, ToolName: toolName,
				EntryID: entry.ID, ParentEntryID: entry.ParentID, ToolResult: &session.ToolResultView{Status: status},
			})
		}
	case EntryBranchSummary:
		if entry.Summary != "" {
			messages = append(messages, session.Message{Role: session.Assistant, Content: entry.Summary, EntryID: entry.ID, ParentEntryID: entry.ParentID})
		}
	}
	return messages, nil
}

func providerToolNameForCall(messages []session.Message, callID string) string {
	callID = strings.TrimSpace(callID)
	for index := len(messages) - 1; index >= 0; index-- {
		message := messages[index]
		if message.Role == session.Assistant && strings.TrimSpace(message.ToolCallID) == callID {
			return strings.TrimSpace(message.ToolName)
		}
	}
	return ""
}

func AppendMessage(ctx context.Context, repo JournalRepo, threadID, turnID string, msg session.Message) (Entry, error) {
	return AppendMessageAt(ctx, repo, threadID, turnID, msg, time.Time{})
}

func AppendMessageAt(ctx context.Context, repo JournalRepo, threadID, turnID string, msg session.Message, observedAt time.Time) (Entry, error) {
	return repo.Append(ctx, Entry{ThreadID: threadID, TurnID: turnID, Type: typeForMessage(msg), Message: msg}, AppendOptions{Now: observedAt})
}

func AppendRunMessage(ctx context.Context, repo JournalRepo, threadID, turnID, runID string, msg session.Message) (Entry, error) {
	return AppendRunMessageAt(ctx, repo, threadID, turnID, runID, msg, time.Time{})
}

func AppendRunMessageAt(ctx context.Context, repo JournalRepo, threadID, turnID, runID string, msg session.Message, observedAt time.Time) (Entry, error) {
	return repo.Append(ctx, Entry{ThreadID: threadID, TurnID: turnID, RunID: runID, Type: typeForMessage(msg), Message: msg}, AppendOptions{Now: observedAt})
}

func AppendCompaction(ctx context.Context, repo JournalRepo, threadID, turnID string, result compaction.Result) (Entry, error) {
	entry, err := CompactionEntry(threadID, turnID, result)
	if err != nil {
		return Entry{}, err
	}
	return repo.Append(ctx, entry, AppendOptions{})
}

func CompactionEntry(threadID, turnID string, result compaction.Result) (Entry, error) {
	if strings.TrimSpace(result.CompactionID) == "" || result.CompactionGeneration <= 0 || strings.TrimSpace(result.CompactionWindowID) == "" {
		return Entry{}, errors.New("compaction result requires id, generation, and window id")
	}
	if strings.TrimSpace(result.OperationID) == "" || strings.TrimSpace(result.RequestID) == "" || strings.TrimSpace(result.Source) == "" {
		return Entry{}, errors.New("compaction result requires operation, request, and source identities")
	}
	for _, key := range []string{"operation_id", "request_id", "source"} {
		if _, exists := result.Details[key]; exists {
			return Entry{}, fmt.Errorf("compaction details must not contain identity alias %q", key)
		}
	}
	return Entry{
		ThreadID:                threadID,
		TurnID:                  turnID,
		Type:                    EntryCompaction,
		CompactionID:            result.CompactionID,
		PreviousCompactionID:    result.PreviousCompactionID,
		CompactedThroughEntryID: result.CompactedThroughEntryID,
		SummarySchemaVersion:    result.SummarySchemaVersion,
		CompactionGeneration:    result.CompactionGeneration,
		CompactionWindowID:      result.CompactionWindowID,
		FirstKeptEntryID:        result.FirstKeptEntryID,
		KeptUserEntryIDs:        append([]string(nil), result.KeptUserEntryIDs...),
		ModelContextBaseline:    session.CloneModelContext(result.ModelContextBaseline),
		GoalContextBaseline:     result.GoalContextBaseline,
		Summary:                 result.Summary,
		CompactionTrigger:       string(result.Trigger),
		CompactionReason:        string(result.Reason),
		CompactionPhase:         string(result.Phase),
		CompactionOperationID:   strings.TrimSpace(result.OperationID),
		CompactionRequestID:     strings.TrimSpace(result.RequestID),
		CompactionSource:        strings.TrimSpace(result.Source),
		TokensBefore:            result.TokensBefore,
		TokensAfterEstimate:     result.TokensAfterEstimate,
		ContextUsageBefore:      result.UsageBefore,
		ContextUsageAfter:       result.UsageAfter,
		Metadata:                mapsClone(result.Details),
	}, nil
}

func AppendTurnMarker(ctx context.Context, repo JournalRepo, threadID, turnID, runID string, status TurnMarkerStatus, metadata map[string]string) (Entry, error) {
	return repo.Append(ctx, Entry{ThreadID: threadID, TurnID: turnID, RunID: runID, Type: EntryTurnMarker, TurnStatus: status, Metadata: metadata}, AppendOptions{})
}

func AppendActiveTools(ctx context.Context, repo JournalRepo, threadID string, metadata map[string]string) (Entry, error) {
	return repo.Append(ctx, Entry{ThreadID: threadID, Type: EntryActiveTools, Metadata: metadata}, AppendOptions{})
}

func AppendFailure(ctx context.Context, repo JournalRepo, threadID, turnID string, message string) (Entry, error) {
	return repo.Append(ctx, Entry{ThreadID: threadID, TurnID: turnID, Type: EntryRunFailure, Error: message}, AppendOptions{})
}

func typeForMessage(msg session.Message) EntryType {
	if msg.Kind == session.MessageKindGoalContext || msg.Kind == session.MessageKindGoalReview {
		return EntryGoalContext
	}
	if msg.Kind == session.MessageKindModelContext {
		return EntryModelContext
	}
	switch msg.Role {
	case session.User:
		return EntryUserMessage
	case session.Tool:
		return EntryToolResult
	case session.Assistant:
		if msg.ToolCallID != "" || msg.ToolName != "" || msg.ToolArgs != "" {
			return EntryToolCall
		}
		return EntryAssistantMessage
	default:
		return EntryCustom
	}
}

func pathLocked(threads map[string]ThreadMeta, entries map[string][]Entry, threadID, leafID string) ([]Entry, error) {
	meta, ok := threads[threadID]
	if !ok {
		return nil, ErrThreadNotFound
	}
	if leafID == "" {
		leafID = meta.LeafID
	}
	if leafID == "" {
		return nil, nil
	}
	byID := map[string]Entry{}
	for _, entry := range entries[threadID] {
		byID[entry.ID] = entry
	}
	var rev []Entry
	seen := map[string]struct{}{}
	for id := leafID; id != ""; {
		if _, duplicate := seen[id]; duplicate {
			return nil, ErrInvalidParent
		}
		seen[id] = struct{}{}
		entry, ok := byID[id]
		if !ok {
			if len(rev) != 0 {
				return nil, ErrInvalidParent
			}
			return nil, ErrEntryNotFound
		}
		if err := ValidateEntryIntegrity(entry); err != nil {
			return nil, err
		}
		rev = append(rev, cloneEntry(entry))
		id = entry.ParentID
	}
	slices.Reverse(rev)
	return rev, nil
}

func readEntries(path string) ([]Entry, error) {
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var entries []Entry
	dec := json.NewDecoder(f)
	for {
		var entry Entry
		if err := dec.Decode(&entry); errors.Is(err, io.EOF) {
			return entries, nil
		} else if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
}

func stageLegacyFileEntryPathDepths(entries []Entry) ([]Entry, bool, error) {
	if len(entries) == 0 {
		return entries, false, nil
	}
	zeroDepths := 0
	for _, entry := range entries {
		if entry.PathDepth == 0 {
			zeroDepths++
		}
	}
	if zeroDepths == 0 {
		return entries, false, nil
	}
	if zeroDepths != len(entries) {
		return nil, false, fmt.Errorf("%w: file journal mixes legacy and canonical path depths", ErrAuthorityCorrupt)
	}
	migrated := cloneEntries(entries)
	depths := make(map[string]int64, len(migrated))
	threadID := strings.TrimSpace(migrated[0].ThreadID)
	if threadID == "" {
		return entries, false, nil
	}
	rootCount := 0
	for index := range migrated {
		entry := &migrated[index]
		if strings.TrimSpace(entry.ID) == "" || entry.ThreadID != threadID {
			return entries, false, nil
		}
		if _, duplicate := depths[entry.ID]; duplicate {
			return entries, false, nil
		}
		if err := ValidateEntryIntegrity(*entry); err != nil {
			return entries, false, nil
		}
		depth := int64(1)
		if entry.ParentID == "" {
			rootCount++
			if rootCount != 1 {
				return entries, false, nil
			}
		} else {
			parentDepth, ok := depths[entry.ParentID]
			if !ok || parentDepth <= 0 {
				return entries, false, nil
			}
			depth = parentDepth + 1
		}
		entry.PathDepth = depth
		depths[entry.ID] = depth
	}
	if rootCount != 1 {
		return entries, false, nil
	}
	return migrated, true, nil
}

func writeEntriesAtomically(path string, entries []Entry) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	temp, err := os.CreateTemp(dir, ".entries-path-depth-*")
	if err != nil {
		return err
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)
	if err := temp.Chmod(0o600); err != nil {
		_ = temp.Close()
		return err
	}
	for _, entry := range entries {
		data, err := json.Marshal(entry)
		if err != nil {
			_ = temp.Close()
			return err
		}
		if _, err := temp.Write(append(data, '\n')); err != nil {
			_ = temp.Close()
			return err
		}
	}
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return err
	}
	if err := temp.Close(); err != nil {
		return err
	}
	return os.Rename(tempPath, path)
}

func PrepareEntry(entry Entry) Entry {
	entry.Raw = rawForEntry(entry)
	entry.RawHash = stableHash(entry.Raw)
	return entry
}

func ValidateEntryMessageReferences(entry Entry) error {
	if entry.ModelContextBaseline != nil {
		normalized, err := session.NormalizeModelContext(entry.ModelContextBaseline)
		if entry.Type != EntryCompaction || err != nil || !session.EqualModelContext(normalized, entry.ModelContextBaseline) {
			return errors.New("invalid model context compaction baseline")
		}
	}
	if entry.Message.ModelContextSnapshot != nil {
		if (entry.Type != EntryUserMessage && entry.Type != EntrySteeringRequested && entry.Type != EntryModelContext) || entry.Message.Role != session.User {
			return errors.New("model context requires canonical input or a typed snapshot record")
		}
		normalized, err := session.NormalizeModelContext(entry.Message.ModelContextSnapshot)
		if err != nil || !session.EqualModelContext(normalized, entry.Message.ModelContextSnapshot) {
			return errors.New("invalid or noncanonical model context")
		}
	}
	if entry.Type == EntryModelContext && (entry.ThreadID == "" || entry.TurnID == "" || entry.RunID == "" || entry.Message.Kind != session.MessageKindModelContext || entry.Message.ModelContextSnapshot == nil || entry.Message.Content != "" || entry.Message.ToolCallID != "" || len(entry.Message.Context) != 0 || len(entry.Message.Attachments) != 0 || len(entry.Message.References) != 0) {
		return errors.New("invalid typed model context record")
	}
	if len(entry.Message.Sources) > 0 {
		if entry.Type != EntryAssistantMessage || entry.Message.Role != session.Assistant {
			return errors.New("sources require canonical assistant text")
		}
		normalized := citation.Fragment(entry.Message.Sources, entry.Message.Content, 0, len(entry.Message.Content), true, nil)
		if len(normalized) != len(entry.Message.Sources) {
			return errors.New("invalid assistant sources")
		}
		for i, source := range normalized {
			if !citation.Equal(source, entry.Message.Sources[i]) {
				return errors.New("invalid assistant source range")
			}
		}
	}

	if entry.Message.Kind == session.MessageKindToolValidationError {
		if (entry.Type != EntryToolCall && entry.Type != EntryToolResult) || entry.Message.ToolCallID == "" || entry.Message.ControlSignal != nil || entry.Message.Activity != nil {
			return errors.New("tool validation feedback requires an unexecuted call/result without control ownership or activity")
		}
	}
	if len(entry.Message.Context) > 0 {
		if (entry.Type != EntryUserMessage && entry.Type != EntrySteeringRequested) || entry.Message.Role != session.User {
			return errors.New("message context is only valid on canonical user input entries")
		}
		if err := session.ValidateMessageContext(entry.Message.Context); err != nil {
			return err
		}
	}
	if len(entry.Message.References) == 0 {
		return nil
	}
	if (entry.Type != EntryUserMessage && entry.Type != EntrySteeringRequested) || entry.Message.Role != session.User {
		return errors.New("message references are only valid on canonical user input entries")
	}
	return session.ValidateMessageReferences(entry.Message.References)
}

func ValidateEntryMessageAttachments(entry Entry) error {
	if err := validateEntryMessageAttachmentPlacement(entry); err != nil {
		return err
	}
	return session.ValidateStoredMessageAttachments(entry.Message.Attachments)
}

func ValidateNewEntryMessageAttachments(entry Entry) error {
	if len(entry.ProjectedText) != 0 {
		return errors.New("projected text metadata cannot be appended as canonical history")
	}
	if err := validateEntryMessageAttachmentPlacement(entry); err != nil {
		return err
	}
	return session.ValidateMessageAttachments(entry.Message.Attachments)
}

func validateEntryMessageAttachmentPlacement(entry Entry) error {
	if len(entry.Message.Attachments) == 0 {
		return nil
	}
	// Archived attachments are opaque host-owned references, not new user input.
	if entry.Type == EntryReferenceHistory {
		_, err := decodeReferenceHistory(entry)
		return err
	}
	if (entry.Type != EntryUserMessage && entry.Type != EntrySteeringRequested) || entry.Message.Role != session.User {
		return errors.New("message attachments are only valid on canonical user input entries")
	}
	return nil
}

func ValidateEntryIntegrity(entry Entry) error {
	if err := validateEntryFactsAndDigest(entry, stableHash(entry.Raw)); err != nil {
		return err
	}
	if rawForEntry(entry) != entry.Raw {
		return ErrAuthorityCorrupt
	}
	return nil
}

// SQLite constructs Raw directly from the restored facts. Other callers must
// additionally verify that the supplied Raw matches those facts.
func validateEntryFactsAndDigest(entry Entry, digest string) error {
	if entry.Type == EntryReferenceHistory {
		if _, err := decodeReferenceHistory(entry); err != nil {
			return err
		}
	}
	if entry.Type == EntryMessageRevision {
		if _, err := DecodeMessageRevision(entry); err != nil {
			return err
		}
	}
	if err := validateToolOutputReference(entry); err != nil {
		return err
	}
	if err := validateHostWorkEntry(entry); err != nil {
		return err
	}
	if _, _, err := OutputTiming(entry); err != nil {
		return err
	}
	if entry.Type == EntryCustom && entry.Metadata["kind"] == HostedToolEntryKind {
		if _, err := HostedToolObservation(entry); err != nil {
			return ErrAuthorityCorrupt
		}
	}
	if err := ValidateEntryMessageAttachments(entry); err != nil {
		return ErrAuthorityCorrupt
	}
	if err := ValidateEntryMessageReferences(entry); err != nil {
		return ErrAuthorityCorrupt
	}
	if strings.TrimSpace(entry.Raw) == "" || strings.TrimSpace(entry.RawHash) == "" || digest != entry.RawHash {
		return ErrAuthorityCorrupt
	}
	return nil
}

func RawForEntry(entry Entry) string {
	return rawForEntry(entry)
}

func StableHash(value string) string {
	return stableHash(value)
}

type canonicalEntryRaw struct {
	Type                    EntryType                     `json:"type"`
	TurnStatus              TurnMarkerStatus              `json:"turn_status,omitempty"`
	Message                 session.Message               `json:"message,omitempty"`
	Provider                string                        `json:"provider,omitempty"`
	Model                   string                        `json:"model,omitempty"`
	CompactionID            string                        `json:"compaction_id,omitempty"`
	PreviousCompactionID    string                        `json:"previous_compaction_id,omitempty"`
	CompactedThroughEntryID string                        `json:"compacted_through_entry_id,omitempty"`
	SummarySchemaVersion    string                        `json:"summary_schema_version,omitempty"`
	CompactionGeneration    int                           `json:"compaction_generation,omitempty"`
	CompactionWindowID      string                        `json:"compaction_window_id,omitempty"`
	FirstKeptEntryID        string                        `json:"first_kept_entry_id,omitempty"`
	GoalContextBaseline     string                        `json:"goal_context_baseline,omitempty"`
	ModelContextBaseline    *session.ModelContextSnapshot `json:"model_context_baseline,omitempty"`
	KeptUserEntryIDs        []string                      `json:"kept_user_entry_ids,omitempty"`
	Summary                 string                        `json:"summary,omitempty"`
	CompactionTrigger       string                        `json:"compaction_trigger,omitempty"`
	CompactionReason        string                        `json:"compaction_reason,omitempty"`
	CompactionPhase         string                        `json:"compaction_phase,omitempty"`
	TokensBefore            int64                         `json:"tokens_before,omitempty"`
	TokensAfterEstimate     int64                         `json:"tokens_after_estimate,omitempty"`
	Error                   string                        `json:"error,omitempty"`
	Metadata                map[string]string             `json:"metadata,omitempty"`
	Payload                 json.RawMessage               `json:"payload,omitempty"`
}

func rawForEntry(entry Entry) string {
	data, _ := json.Marshal(canonicalRawValue(entry))
	return string(data)
}

func canonicalRawValue(entry Entry) canonicalEntryRaw {
	return canonicalEntryRaw{
		Type:                    entry.Type,
		TurnStatus:              entry.TurnStatus,
		Message:                 entry.Message,
		Provider:                entry.Provider,
		Model:                   entry.Model,
		CompactionID:            entry.CompactionID,
		PreviousCompactionID:    entry.PreviousCompactionID,
		CompactedThroughEntryID: entry.CompactedThroughEntryID,
		SummarySchemaVersion:    entry.SummarySchemaVersion,
		CompactionGeneration:    entry.CompactionGeneration,
		CompactionWindowID:      entry.CompactionWindowID,
		FirstKeptEntryID:        entry.FirstKeptEntryID,
		KeptUserEntryIDs:        entry.KeptUserEntryIDs,
		ModelContextBaseline:    entry.ModelContextBaseline,
		GoalContextBaseline:     entry.GoalContextBaseline,
		Summary:                 entry.Summary,
		CompactionTrigger:       entry.CompactionTrigger,
		CompactionReason:        entry.CompactionReason,
		CompactionPhase:         entry.CompactionPhase,
		TokensBefore:            entry.TokensBefore,
		TokensAfterEstimate:     entry.TokensAfterEstimate,
		Error:                   entry.Error,
		Metadata:                entry.Metadata,
		Payload:                 entry.Payload,
	}
}

func stableHash(value string) string {
	return stableHashBytes([]byte(value))
}

func stableHashBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func cloneEntries(entries []Entry) []Entry {
	out := make([]Entry, len(entries))
	for i, entry := range entries {
		out[i] = cloneEntry(entry)
	}
	return out
}

func cloneEntry(entry Entry) Entry {
	entry.Message = session.CloneMessage(entry.Message)
	entry.ModelContextBaseline = session.CloneModelContext(entry.ModelContextBaseline)
	entry.Payload = bytes.Clone(entry.Payload)
	if entry.Metadata != nil {
		entry.Metadata = mapsClone(entry.Metadata)
	}
	if entry.KeptUserEntryIDs != nil {
		entry.KeptUserEntryIDs = append([]string(nil), entry.KeptUserEntryIDs...)
	}
	return entry
}

func cloneAgentTodoState(state AgentTodoState) AgentTodoState {
	state.Items = append([]AgentTodoItem(nil), state.Items...)
	return state
}

func mapsClone(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func findEntry(entries []Entry, id string) (Entry, bool) {
	for _, entry := range entries {
		if entry.ID == id {
			return entry, true
		}
	}
	return Entry{}, false
}

func containsEntry(entries []Entry, id string) bool {
	_, ok := findEntry(entries, id)
	return ok
}

func nonZeroTime(t time.Time) time.Time {
	if t.IsZero() {
		return time.Now()
	}
	return t
}

func safePath(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "_"
	}
	return "id_" + base64.RawURLEncoding.EncodeToString([]byte(value))
}

// ToolInputInteractionID binds a host-requested input to its committed result.
// The identity does not fabricate a provider tool call.
func ToolInputInteractionID(resultEntryID string) string { return "tool-input:" + resultEntryID }

func toolInputSource(messages []session.Message, interactionID string) bool {
	for _, message := range messages {
		if message.Role == session.Tool && message.ToolResult != nil && message.ToolResult.InputRequired != nil && ToolInputInteractionID(message.EntryID) == interactionID {
			return true
		}
	}
	return false
}

// ProjectProviderEntries applies the canonical message rules to newly committed
// entries. Full-history projections use the same implementation.
func ProjectProviderEntries(entries []Entry) ([]session.Message, error) {
	var messages []session.Message
	for _, entry := range entries {
		var err error
		messages, err = appendProviderVisible(messages, entry)
		if err != nil {
			return nil, err
		}
	}
	return messages, nil
}

func prepareNewThreadMeta(meta ThreadMeta, clock func() time.Time) (ThreadMeta, error) {
	now := meta.CreatedAt
	if now.IsZero() {
		now = clock().UTC()
	}
	meta.CreatedAt = now
	meta.UpdatedAt = now
	if strings.TrimSpace(meta.ParentThreadID) != "" && meta.TitleStatus == "" && ValidateCanonicalThreadTitle(meta.TaskName) == nil {
		meta.Title = meta.TaskName
		meta.TitleStatus = ThreadTitleReady
		meta.TitleSource = ThreadTitleSourceHost
		meta.TitleUpdatedAt = now
		meta.TitleGeneration = 1
	}
	if meta.Lifecycle == "" {
		meta.Lifecycle = ThreadLifecycleOpen
	}
	if err := ValidateThreadMetaAuthority(meta); err != nil {
		return ThreadMeta{}, err
	}
	return meta, nil
}
