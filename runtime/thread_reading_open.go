package runtime

import (
	"context"
	"errors"
	"time"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/sessiontree"
	"github.com/floegence/floret/v7/threadquery"
)

type ThreadReadingOpener interface {
	OpenThread(context.Context, threadquery.Scope, identity.ThreadID, int) (ThreadReadingOpening, error)
}

type ThreadReadingOpening struct {
	PauseCount          int                                                  `json:"pause_count,omitempty"`
	Pausing             bool                                                 `json:"pausing,omitempty"`
	TurnContent         *ThreadReadingTurnContent                            `json:"turn_content,omitempty"`
	Failure             *ThreadTurnFailure                                   `json:"failure,omitempty"`
	Cancellation        *ThreadCancellation                                  `json:"cancellation,omitempty"`
	RunProgress         *ThreadRunProgress                                   `json:"run_progress,omitempty"`
	ControlPages        map[ThreadReadingControlSet]ThreadReadingControlPage `json:"control_pages,omitempty"`
	CurrentGoal         *ThreadGoal                                          `json:"current_goal,omitempty"`
	CurrentUsage        *ThreadContextSnapshot                               `json:"current_usage,omitempty"`
	LatestInput         *ThreadInteraction                                   `json:"latest_input,omitempty"`
	HasStopCandidate    bool                                                 `json:"has_stop_candidate"`
	ChildCount          uint64                                               `json:"child_count"`
	Attention           AttentionSummary                                     `json:"attention"`
	Page                ThreadReadingPage                                    `json:"page"`
	Revision            int64                                                `json:"revision"`
	ParentThreadID      identity.ThreadID                                    `json:"parent_thread_id,omitempty"`
	ParentTurnID        identity.TurnID                                      `json:"parent_turn_id,omitempty"`
	TaskName            string                                               `json:"task_name,omitempty"`
	TaskDescription     string                                               `json:"task_description,omitempty"`
	ForkMode            string                                               `json:"fork_mode,omitempty"`
	HostProfileRef      string                                               `json:"host_profile_ref,omitempty"`
	TurnID              identity.TurnID                                      `json:"turn_id,omitempty"`
	RunID               identity.RunID                                       `json:"run_id,omitempty"`
	TurnKind            TurnKind                                             `json:"turn_kind,omitempty"`
	Title               string                                               `json:"title,omitempty"`
	TitleStatus         ThreadTitleStatus                                    `json:"title_status,omitempty"`
	TitleGeneration     int64                                                `json:"title_generation"`
	CreatedAt           time.Time                                            `json:"created_at"`
	UpdatedAt           time.Time                                            `json:"updated_at"`
	Preview             string                                               `json:"preview,omitempty"`
	PreviewAt           time.Time                                            `json:"preview_at,omitzero"`
	Activity            ThreadActivity                                       `json:"activity"`
	LastOutcome         *TurnOutcome                                         `json:"last_outcome,omitempty"`
	FailureCode         ThreadTurnFailureCode                                `json:"failure_code,omitempty"`
	Cancelling          bool                                                 `json:"cancelling,omitempty"`
	Queued              int                                                  `json:"queued"`
	Restored            int                                                  `json:"restored"`
	Pending             int                                                  `json:"pending"`
	Goal                *ThreadReadingGoal                                   `json:"goal,omitempty"`
	ModelContextEntryID string                                               `json:"model_context_entry_id,omitempty"`
	Policy              ThreadContextPolicy                                  `json:"policy,omitzero"`
	UsageTotals         *ThreadTokenUsageTotals                              `json:"usage_totals,omitempty"`
	Confirmed           *ThreadReadingUsage                                  `json:"confirmed,omitempty"`
	Estimate            *ThreadReadingUsage                                  `json:"estimate,omitempty"`
	Compaction          *ThreadReadingNode                                   `json:"compaction,omitempty"`
}

// ThreadReadingGoal identifies the effective Goal mutation and its current status.
type ThreadReadingGoal sessiontree.ReadingGoal

type ThreadReadingTurnContent struct {
	LatestAssistantItemID string `json:"latest_assistant_item_id,omitempty"`
	HasFinalText          bool   `json:"has_final_text"`
}

type ThreadReadingUsage struct {
	Available    bool      `json:"available"`
	Measured     bool      `json:"measured"`
	Tokens       int64     `json:"tokens"`
	WindowTokens int64     `json:"window_tokens"`
	Threshold    int64     `json:"threshold"`
	UsedRatio    float64   `json:"used_ratio"`
	ObservedAt   time.Time `json:"observed_at"`
}

func (service *threadRuntimeService) OpenThread(ctx context.Context, scope threadquery.Scope, id identity.ThreadID, limit int) (ThreadReadingOpening, error) {
	return service.openReading(ctx, scope, id, limit, nil, nil)
}

type readingJoin struct {
	ancestor  bool
	depth     int64
	leaf      string
	facts     ThreadRuntimeFacts
	committed map[string]bool
}

func (service *threadRuntimeService) openReading(ctx context.Context, scope threadquery.Scope, id identity.ThreadID, limit int, resident *sessiontree.ReadingResident, join *readingJoin) (ThreadReadingOpening, error) {
	input := ThreadReadingPageInput{ThreadID: id, Direction: ThreadWindowBefore, Limit: limit}
	source, digest, err := service.readingSourceForResident(ctx, scope, input, false, true, join != nil, resident)
	if err != nil {
		return ThreadReadingOpening{}, err
	}
	if source.Header == nil {
		return ThreadReadingOpening{}, ErrAuthorityCorrupt
	}
	page, err := projectReadingPage(ctx, input, nil, source, digest)
	if err != nil {
		return ThreadReadingOpening{}, err
	}
	header := source.Header
	if join != nil {
		join.ancestor, join.depth, join.leaf, join.committed = header.Joined, header.JoinedDepth, page.LeafID, header.CommittedDrafts
	}
	meta, current := header.Meta, header.Published
	summary, err := summaryFromPublishedRecord(sessiontree.PublishedThreadSummary{Meta: meta, Lifecycle: header.Lifecycle, Queued: current.QueuedCount, Approvals: current.Approvals, Inputs: current.PendingCount - current.Approvals, LatestInput: header.LatestInput})
	if err != nil {
		return ThreadReadingOpening{}, err
	}
	opening := ThreadReadingOpening{
		ChildCount: header.Children, HasStopCandidate: header.StopCandidate,
		Page: page, Revision: current.Revision, ParentThreadID: identity.ThreadID(meta.ParentThreadID), ParentTurnID: identity.TurnID(meta.ParentTurnID),
		TaskName: meta.TaskName, TaskDescription: meta.TaskDescription, ForkMode: meta.ForkMode, HostProfileRef: meta.HostProfileRef,
		TurnID: summary.TurnID, RunID: summary.RunID, TurnKind: summary.TurnKind,
		Title: meta.Title, TitleStatus: ThreadTitleStatus(meta.TitleStatus), TitleGeneration: meta.TitleGeneration,
		CreatedAt: meta.CreatedAt, UpdatedAt: meta.UpdatedAt, Preview: current.Summary,
		Activity: summary.Activity, LastOutcome: summary.LastOutcome, Cancelling: summary.Cancellation != nil, FailureCode: ThreadTurnFailureCode(header.Lifecycle.FailureCode),
		PauseCount: summary.PauseCount, Pausing: summary.Pausing, Cancellation: summary.Cancellation, Failure: summary.Failure, RunProgress: summary.RunProgress,
		Queued: current.QueuedCount, Restored: current.RestoredCount, Pending: current.PendingCount,
		Attention:           AttentionSummary{ApprovalCount: current.Approvals, InputCount: current.PendingCount - current.Approvals},
		Goal:                (*ThreadReadingGoal)(header.Goal),
		ModelContextEntryID: current.ModelSource, Policy: ThreadContextPolicy(header.Context.Policy),
		UsageTotals: threadTokenUsageTotals(header.Context.Totals), Confirmed: (*ThreadReadingUsage)(header.Context.Confirmed), Estimate: (*ThreadReadingUsage)(header.Context.Estimate),
	}
	opening.TurnContent = (*ThreadReadingTurnContent)(header.TurnContent)
	for name, controls := range header.ControlPages {
		set := ThreadReadingControlSet(name)
		version := ThreadReadingControlVersion{ThreadID: id, Set: set, Generation: page.Generation, Revision: current.Revision}
		value, err := projectControlPage(ctx, version, sessiontree.QueryScopeDigest(scope), controls.Sources, controls.More)
		if err != nil {
			return ThreadReadingOpening{}, err
		}
		if opening.ControlPages == nil {
			opening.ControlPages = make(map[ThreadReadingControlSet]ThreadReadingControlPage)
		}
		opening.ControlPages[set] = value
	}
	if header.CurrentGoal != nil {
		opening.CurrentGoal = publicThreadGoal(*header.CurrentGoal)
	}
	if header.Usage != nil {
		usage := runtimeCanonicalContext(*header.Usage, nil, nil, nil)
		opening.CurrentUsage = &usage
	}
	if current.Summary != "" {
		opening.PreviewAt = time.Unix(0, current.SummaryAt).UTC()
	}
	if source := header.LatestInput; source != nil {
		interaction, err := publishedReadingInteraction(source.Entry)
		if err != nil || interaction.ID != source.ID || interaction.Kind != ThreadInteractionInput || interaction.Resolved {
			return ThreadReadingOpening{}, errors.Join(ErrAuthorityCorrupt, err)
		}
		opening.LatestInput = &interaction
	}
	if compact := current.Compaction; compact != nil {
		opening.Compaction = &ThreadReadingNode{Key: ThreadReadingKey{Kind: ThreadReadingCompaction, ID: compact.ID}, Revision: compact.Revision, TurnID: identity.TurnID(compact.Turn), RunID: identity.RunID(compact.Run), CreatedAt: time.Unix(0, compact.At).UTC(), Compaction: (*ThreadReadingCompactionFacts)(header.Compaction)}
	}
	return opening, nil
}
