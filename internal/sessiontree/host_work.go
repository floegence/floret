package sessiontree

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/artifact"
	"github.com/floegence/floret/v7/tools"
)

const (
	EntryHostWork          EntryType = "host_work"
	EntryHostWorkAdmitted  EntryType = "host_work_admitted"
	HostWorkNoticeMaxBytes           = 2048
	HostWorkOutputMaxBytes           = 8 << 20
)

var ErrHostWorkOutputStorage = errors.New("host-work output storage failed")

// HostWork records only facts that outlive the executing process. The journal
// owns identity and settlement; the host owns execution and observes its effects.
type HostWork struct {
	// Derived locators, scoped to the selected path. Neither is a work fact.
	observedAt, carriedAt string
	// OutputStream names the append-only capture owned by this canonical binding.
	// A Fork pins a watermark; it never acquires authority to append.
	OutputStream      string                   `json:"output_stream,omitempty"`
	OutputSnapshot    *OutputSnapshot          `json:"output_snapshot,omitempty"`
	Result            json.RawMessage          `json:"result,omitempty"`
	Inherited         bool                     `json:"inherited,omitempty"`
	ID                string                   `json:"id"`
	ExecutorID        string                   `json:"executor_id"`
	Invocation        EffectInvocationIdentity `json:"invocation"`
	State             string                   `json:"state"`
	Notice            string                   `json:"notice,omitempty"`
	Notify            bool                     `json:"notify,omitempty"`
	OutputUnavailable bool                     `json:"output_unavailable,omitempty"`
	Output            *artifact.Ref            `json:"output,omitempty"`
}

type HostWorkSettlement struct {
	Activity          *tools.ActivityPresentation
	Result            json.RawMessage
	ThreadID          string
	ID                string
	ExecutorID        string
	State             string
	Notice            string
	Notify            bool
	Output            *artifact.FullOutput
	OutputUnavailable bool
	OutputReason      string
}

type HostWorkRepo interface {
	HostWorkStopSources(context.Context, string) ([]HostWorkExecution, error)
	StopHostWork(ctx context.Context, thread string, stop HostWorkStop) error
	BindHostWork(context.Context, HostWork) (HostWork, error)
	SettleHostWork(context.Context, HostWorkSettlement) (HostWork, error)
	HostWorks(context.Context, string) ([]HostWork, error)
	PendingHostWorks(context.Context, string) ([]HostWork, error)
	AdmitHostWork(context.Context, string, string, string) (Entry, error)
	HostWorkContinuationKey(context.Context, string) (string, bool, error)
}

type HostWorkExecution struct{ TurnID, RunID string }

type HostWorkStop struct {
	TurnID      string
	Runs        []string
	SnapshotKey string
	// If nonempty, the caller already admitted cancellation of this exact
	// overlapping turn. It is never permission to stop a replacement.
	AdmittedTurnID string
}

func hostWorkSources(path []Entry, continuationsOnly bool) ([]HostWorkExecution, error) {
	works, admitted, err := hostWorksFromPath(path)
	if err != nil {
		return nil, err
	}
	stopped := map[string]bool{}
	for _, entry := range path {
		if entry.Type == EntryCancelRequested {
			stopped[entry.TurnID] = true
		}
	}
	var sources []HostWorkExecution
	seen := map[HostWorkExecution]bool{}
	for _, w := range works {
		if continuationsOnly && w.State != "bound" && !(w.State == "completed" && w.Notify) {
			continue
		}
		if w.Inherited || w.carriedAt != "" || admitted[w.ID] || stopped[w.Invocation.TurnID] {
			continue
		}
		source := HostWorkExecution{w.Invocation.TurnID, w.Invocation.RunID}
		if !seen[source] {
			seen[source] = true
			sources = append(sources, source)
		}
	}
	return sources, nil
}

func HostWorkStopEntryID(turn string) string { return "host-work-stop:" + StableHash(turn)[:32] }

func hostWorkStops(path []Entry, thread string, stop HostWorkStop) ([]Entry, error) {
	turn, runs := stop.TurnID, stop.Runs
	sources, err := hostWorkSources(path, turn != "")
	if err != nil {
		return nil, err
	}
	var entries []Entry
	seen := map[string]bool{}
	var matched int
	for _, source := range sources {
		if turn != "" {
			if source.TurnID != turn {
				continue
			}
			// The retained cancellation fact covers a turn, not just one run.
			if !slices.Contains(runs, source.RunID) {
				return nil, ErrRequestConflict
			}
			matched++
		}
		if seen[source.TurnID] {
			continue
		}
		seen[source.TurnID] = true
		entries = append(entries, Entry{ID: HostWorkStopEntryID(source.TurnID), ThreadID: thread, TurnID: source.TurnID, RunID: source.RunID, Type: EntryCancelRequested, RequestFingerprint: stop.SnapshotKey, Metadata: map[string]string{"cancellation_source": "user_stop", "cancellation_mode": "immediate"}})
	}
	if turn != "" {
		if matched == 0 || matched != len(runs) {
			return nil, ErrRequestConflict
		}
		// A continuation (or a new user execution) may already have won
		// admission. Never report that it was suppressed by this transaction.
		var active string
		for _, e := range path {
			if e.Type == EntryTurnMarker {
				if e.TurnStatus == TurnStarted {
					active = e.TurnID
				} else if terminalTurnMarker(e.TurnStatus) {
					active = ""
				}
			}
		}
		if active != "" && (active == turn || active != stop.AdmittedTurnID) {
			return nil, ErrRequestConflict
		}
	}
	return entries, nil
}

func hostWorkEntryID(id string, final bool) string {
	prefix := "host-work:"
	if final {
		prefix = "host-work-final:"
	}
	return prefix + StableHash(id)[:32]
}
func decodeHostWork(entry Entry) (HostWork, error) {
	var w HostWork
	if entry.Type != EntryHostWork || json.Unmarshal(entry.Payload, &w) != nil || w.ID == "" || w.ExecutorID == "" || validateEffectInvocation(w.Invocation) != nil || w.Invocation.ThreadID != entry.ThreadID || w.Invocation.TurnID != entry.TurnID || w.Invocation.RunID != entry.RunID {
		return w, ErrAuthorityCorrupt
	}
	if w.State != "bound" && w.State != "completed" && w.State != "unknown" {
		return w, ErrAuthorityCorrupt
	}
	if w.OutputStream != "" && !validateStreamIdentity(w.OutputStream) || w.OutputSnapshot != nil && (!w.Inherited || w.OutputStream == "" || !validOutputSnapshot(*w.OutputSnapshot)) {
		return w, ErrAuthorityCorrupt
	}
	if len(w.Result) > 16384 || len(w.Result) > 0 && !json.Valid(w.Result) || w.Output != nil && w.OutputUnavailable || w.State == "bound" && (len(w.Result) > 0 || w.Notice != "" || w.Notify || w.Output != nil || w.OutputUnavailable) || w.State == "unknown" && (w.Output != nil || !w.OutputUnavailable) {
		return w, ErrAuthorityCorrupt
	}
	if !utf8.ValidString(w.Notice) || len(w.Notice) > HostWorkNoticeMaxBytes || w.State != "bound" && strings.TrimSpace(w.Notice) == "" || w.State == "unknown" && w.Notify {
		return w, ErrAuthorityCorrupt
	}
	if entry.ID != hostWorkEntryID(w.ID, w.State != "bound") {
		return w, ErrAuthorityCorrupt
	}
	if entry.Message.Activity != nil || entry.bodyFields["activity_json"].Bytes > 0 {
		if w.State == "bound" || entry.Message.ToolName != w.Invocation.ToolName || entry.Message.ToolCallID != w.Invocation.ToolCallID || entry.Message.ToolResult == nil {
			return w, ErrAuthorityCorrupt
		}
		if entry.Message.Activity != nil {
			if err := entry.Message.Activity.Validate(); err != nil {
				return w, ErrAuthorityCorrupt
			}
			status, _ := tools.ActivityStatus(entry.Message.Activity)
			if status == "running" || status == "pending" || status != entry.Message.ToolResult.Status {
				return w, ErrAuthorityCorrupt
			}
		}
	}
	if w.Output != nil && (entry.Message.ToolResult == nil || !reflect.DeepEqual(entry.Message.ToolResult.FullOutput, w.Output)) {
		return w, ErrAuthorityCorrupt
	}
	return w, nil
}

func hostWorksFromPath(path []Entry) ([]HostWork, map[string]bool, error) {
	p := newWorkProjection()
	for _, entry := range path {
		if err := p.apply(entry); err != nil {
			return nil, nil, err
		}
	}
	observed := map[string]bool{}
	for _, w := range p.works {
		if w.observedAt != "" {
			observed[w.ID] = true
		}
	}
	return p.works, observed, nil
}

func CompletedWorkForUnknownEffects(entries []CanonicalTurnPathEntry, run string) ([]HostWork, error) {
	unknown := make(map[EffectInvocationIdentity]bool)
	for _, item := range entries {
		entry := item.Entry
		if entry.Type != EntryEffectAttempt || entry.RunID != run {
			continue
		}
		attempt, err := DecodeCanonicalEffectAttempt(entry)
		if err != nil {
			return nil, err
		}
		unknown[attempt.Invocation] = attempt.State == EffectAttemptUnknown
	}
	var result []HostWork
	for _, item := range entries {
		entry := item.Entry
		if entry.Type != EntryHostWork || entry.RunID != run {
			continue
		}
		work, err := decodeHostWork(entry)
		if err != nil {
			return nil, err
		}
		if work.State == "completed" && unknown[work.Invocation] {
			result = append(result, work)
		}
	}
	return result, nil
}

func bindHostWorkEntry(w HostWork, path []Entry) (Entry, error) {
	if w.Inherited || w.State != "bound" || w.Notify || w.Notice != "" || w.Output != nil || w.OutputUnavailable {
		return Entry{}, ErrInvalidThreadAuthority
	}
	raw, _ := json.Marshal(w)
	entry := Entry{ID: hostWorkEntryID(w.ID, false), ThreadID: w.Invocation.ThreadID, TurnID: w.Invocation.TurnID, RunID: w.Invocation.RunID, Type: EntryHostWork, Payload: raw}
	if _, err := decodeHostWork(entry); err != nil {
		return Entry{}, err
	}
	attempt, found, err := effectAttemptByInvocation(path, w.Invocation)
	if err != nil {
		return Entry{}, err
	}
	if !found || attempt.State != EffectAttemptDispatching {
		return Entry{}, ErrInvalidThreadAuthority
	}
	works, _, err := hostWorksFromPath(path)
	if err != nil {
		return Entry{}, err
	}
	for _, old := range works {
		if old.ID == w.ID {
			return Entry{}, ErrRequestConflict
		}
	}
	return entry, nil
}

func settleHostWorkEntry(req HostWorkSettlement, path []Entry) (Entry, HostWork, bool, error) {
	works, _, err := hostWorksFromPath(path)
	if err != nil {
		return Entry{}, HostWork{}, false, err
	}
	var w HostWork
	for _, old := range works {
		if old.ID == req.ID {
			w = old
			break
		}
	}
	if w.ID == "" {
		return Entry{}, w, false, ErrEntryNotFound
	}
	if w.Inherited || req.ExecutorID != w.ExecutorID || req.ThreadID != w.Invocation.ThreadID {
		return Entry{}, w, false, ErrInvalidThreadAuthority
	}
	if w.OutputStream != "" && req.Output != nil {
		return Entry{}, w, false, errors.New("streaming work cannot add a second output snapshot")
	}
	if req.Activity != nil {
		if err := req.Activity.Validate(); err != nil {
			return Entry{}, w, false, err
		}
	}
	next := w
	next.Result = append(json.RawMessage(nil), req.Result...)
	next.State = req.State
	next.Notice = req.Notice
	next.Notify = req.Notify
	next.OutputUnavailable = req.OutputUnavailable
	if next.OutputStream != "" && next.State == "completed" {
		next.OutputUnavailable = false
	}
	next.Output = nil
	if req.Output != nil {
		if len(req.Output.Text) > HostWorkOutputMaxBytes || !utf8.ValidString(req.Output.Text) || req.OutputUnavailable {
			return Entry{}, w, false, errors.New("invalid host-work output")
		}
		ref, e := artifact.RefForEffect("host-work-"+StableHash(w.ID)[:24], w.Invocation.ToolName, *req.Output)
		if e != nil {
			return Entry{}, w, false, e
		}
		next.Output = &ref
	}
	raw, _ := json.Marshal(next)
	entry := Entry{ID: hostWorkEntryID(w.ID, true), ThreadID: req.ThreadID, TurnID: w.Invocation.TurnID, RunID: w.Invocation.RunID, Type: EntryHostWork, Payload: raw}
	entry.Message.ToolName, entry.Message.ToolCallID = w.Invocation.ToolName, w.Invocation.ToolCallID
	entry.Message.Activity = tools.CloneActivityPresentation(req.Activity)
	if req.Activity != nil || next.Output != nil {
		status, _ := tools.ActivityStatus(req.Activity)
		entry.Message.ToolResult = &session.ToolResultView{FullOutput: next.Output, Status: status}
	}
	if next.State == "bound" {
		return Entry{}, w, false, ErrInvalidThreadAuthority
	}
	if _, err := decodeHostWork(entry); err != nil {
		return Entry{}, w, false, err
	}
	if w.State != "bound" {
		var original *tools.ActivityPresentation
		for _, source := range path {
			if source.ID == entry.ID {
				original = source.Message.Activity
			}
			for _, carried := range source.revisionWork {
				if carried.ID == entry.ID {
					original = carried.Message.Activity
				}
			}
		}
		if !reflect.DeepEqual(w, next) || !reflect.DeepEqual(original, req.Activity) {
			return Entry{}, w, false, ErrRequestConflict
		}
		return entry, w, true, nil
	}
	return entry, next, false, nil
}

func hostWorkNotice(w HostWork) string {
	text := w.Notice
	if w.OutputUnavailable {
		if w.OutputStream != "" {
			text += " Final output completeness is unknown; the committed prefix remains readable."
		} else {
			text += " Retained output is unavailable."
		}
	}
	return text + "\n\n"
}

func hostWorkAdmission(path []Entry, threadID, turnID, runID string) (Entry, error) {
	works, admitted, err := hostWorksFromPath(path)
	if err != nil {
		return Entry{}, err
	}
	return hostWorkAdmissionForWorks(works, admitted, threadID, turnID, runID)
}

// Scope the occurrence to the receiving execution. Work identity and the
// continuation key survive a revision; observation belongs to the selected path.
func noticeEntryID(prefix, thread, turn, run string, payload []byte) string {
	identity, _ := json.Marshal([4]string{thread, turn, run, string(payload)})
	return prefix + StableHash(string(identity))[:32]
}

func hostWorkAdmissionForWorks(works []HostWork, admitted map[string]bool, threadID, turnID, runID string) (Entry, error) {
	var batch workNoticeBatch
	for _, w := range works {
		if !admitted[w.ID] && batch.add(w) {
			break
		}
	}
	return batch.entry(threadID, turnID, runID), nil
}

type workNoticeBatch struct {
	ids  []string
	text strings.Builder
}

// add reports when no more entries can be selected, including when the next
// complete notice would cross the byte limit. Never split a notice.
func (b *workNoticeBatch) add(w HostWork) bool {
	if w.State == "bound" || w.observedAt != "" {
		return false
	}
	notice := hostWorkNotice(w)
	if b.text.Len()+len(notice) > 8192 {
		return true
	}
	b.ids = append(b.ids, w.ID)
	b.text.WriteString(notice)
	return b.text.Len() == 8192
}
func (b *workNoticeBatch) entry(threadID, turnID, runID string) Entry {
	if len(b.ids) == 0 {
		return Entry{}
	}
	raw, _ := json.Marshal(b.ids)
	id := noticeEntryID("host-work-admitted:", threadID, turnID, runID, raw)
	return Entry{ID: id, ThreadID: threadID, TurnID: turnID, RunID: runID, Type: EntryHostWorkAdmitted, Payload: raw, Message: session.Message{Role: session.User, Kind: session.MessageKindHostWork, Content: b.text.String()}}
}

// HostWorkContinuation never wakes unknown work or a stopped execution. The
// canonical notice admission is the deduplication fact, including after restart.
func HostWorkContinuation(path []Entry) (string, bool, error) {
	works, admitted, err := hostWorksFromPath(path)
	if err != nil {
		return "", false, err
	}
	active := false
	cancelled := map[string]bool{}
	for _, e := range path {
		if e.Type == EntryCancelRequested {
			cancelled[e.TurnID] = true
		}
		if e.Type == EntryTurnMarker {
			if e.TurnStatus == TurnStarted {
				active = true
			} else if terminalTurnMarker(e.TurnStatus) {
				active = false
			}
		}
	}
	if active {
		return "", false, nil
	}
	for _, w := range works {
		if w.carriedAt == "" && !w.Inherited && w.State == "completed" && w.Notify && !admitted[w.ID] && !cancelled[w.Invocation.TurnID] {
			return "host-work-continuation:" + StableHash(w.ID)[:32], true, nil
		}
	}
	return "", false, nil
}
