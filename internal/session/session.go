package session

import (
	"sync"

	"github.com/floegence/floret/v7/internal/citation"
	"github.com/floegence/floret/v7/internal/session/artifact"
	"github.com/floegence/floret/v7/tools"
)

type Role string

const (
	System    Role = "system"
	User      Role = "user"
	Assistant Role = "assistant"
	Tool      Role = "tool"
)

type MessageKind string

const (
	MessageKindNormal              MessageKind = ""
	MessageKindParentEvents        MessageKind = "parent_events"
	MessageKindHostWork            MessageKind = "host_work"
	MessageKindModelContext        MessageKind = "model_context"
	MessageKindToolValidationError MessageKind = "tool_validation_error"
	MessageKindCompactionSummary   MessageKind = "compaction_summary"
	MessageKindReferenceHistory    MessageKind = "reference_history"
	MessageKindControlSignal       MessageKind = "control_signal"
	// MessageKindTurnInterruption is derived from a canonical terminal, never stored as a message.
	MessageKindTurnInterruption MessageKind = "turn_interruption"
	MessageKindTurnResume       MessageKind = "turn_resume"
)

type ToolResultView struct {
	Omitted           *tools.OutputByteRange `json:"omitted,omitempty"`
	ObservedHostWork  string                 `json:"observed_host_work,omitempty"`
	EffectOutcome     tools.EffectOutcome    `json:"effect_outcome,omitempty"`
	InputRequired     *tools.InputRequest    `json:"input_required,omitempty"`
	Status            string                 `json:"status,omitempty"`
	Truncated         bool                   `json:"truncated,omitempty"`
	OriginalBytes     int                    `json:"original_bytes,omitempty"`
	VisibleBytes      int                    `json:"visible_bytes,omitempty"`
	OriginalLines     int                    `json:"original_lines,omitempty"`
	VisibleLines      int                    `json:"visible_lines,omitempty"`
	Strategy          string                 `json:"strategy,omitempty"`
	ContentSHA256     string                 `json:"content_sha256,omitempty"`
	FullOutput        *artifact.Ref          `json:"full_output,omitempty"`
	OutputRef         string                 `json:"output_ref,omitempty"`
	OutputUnavailable string                 `json:"output_unavailable,omitempty"`
	Attachments       []MessageAttachment    `json:"attachments,omitempty"`
}

type ActivityChip = tools.ActivityChip
type ActivityTargetRef = tools.ActivityTargetRef
type ActivityPresentation = tools.ActivityPresentation

type ControlSignalView struct {
	Builtin     BuiltinTool    `json:"builtin,omitempty"`
	Name        string         `json:"name,omitempty"`
	CallID      string         `json:"call_id,omitempty"`
	Disposition string         `json:"disposition,omitempty"`
	ErrorCode   string         `json:"error_code,omitempty"`
	OutputText  string         `json:"output_text,omitempty"`
	ArgsHash    string         `json:"args_hash,omitempty"`
	Payload     map[string]any `json:"payload,omitempty"`
}

const ControlSignalErrorCodeControlError = "control_error"

// MessageAttachment is one durable host-owned resource reference associated
// with a user message or confirmed tool result. Floret projects the opaque reference but
// never resolves or reads the resource itself.
type MessageAttachment struct {
	ResourceRef string                      `json:"resource_ref"`
	Name        string                      `json:"name"`
	MIMEType    string                      `json:"mime_type"`
	SizeBytes   int64                       `json:"size_bytes,omitempty"`
	TextStats   *MessageAttachmentTextStats `json:"text_stats,omitempty"`
}

type MessageAttachmentTextStats struct {
	UnicodeCodePointCount int64 `json:"unicode_code_points"`
	LogicalLineCount      int64 `json:"logical_lines"`
}

type MessageReferenceKind string

const (
	MessageReferenceText      MessageReferenceKind = "text"
	MessageReferenceFile      MessageReferenceKind = "file"
	MessageReferenceDirectory MessageReferenceKind = "directory"
	MessageReferenceTerminal  MessageReferenceKind = "terminal"
	MessageReferenceProcess   MessageReferenceKind = "process"
	MessageReferenceThread    MessageReferenceKind = "thread"
)

// MessageReference is one durable, user-visible reference associated with a
// user message. ResourceRef remains opaque to Floret.
type MessageReference struct {
	ReferenceID string               `json:"reference_id"`
	Kind        MessageReferenceKind `json:"kind"`
	Label       string               `json:"label"`
	Text        string               `json:"text,omitempty"`
	ResourceRef string               `json:"resource_ref,omitempty"`
	Truncated   bool                 `json:"truncated,omitempty"`
	// ReferencedThreadID identifies the referenced conversation, never the owning thread.
	ReferencedThreadID string `json:"referenced_thread_id,omitempty"`
}

// ModelContextPart is emitted only by the canonical renderer, in memory.
type ModelContextPart struct {
	Key  string
	Text string
}

type Message struct {
	AppliedSteeringRunID string             `json:"-"`
	BuiltinTool          BuiltinTool        `json:"builtin_tool,omitempty"`
	ContentSourceID      string             `json:"content_source_id,omitempty"`
	ReasoningSourceID    string             `json:"reasoning_source_id,omitempty"`
	GoalContextBaseline  string             `json:"goal_context_baseline,omitempty"`
	ModelContextParts    []ModelContextPart `json:"-"`
	Sources              []citation.Source  `json:"sources,omitempty"`
	Role                 Role
	Content              string
	Attachments          []MessageAttachment
	References           []MessageReference    `json:"References,omitempty"`
	Context              []MessageContextItem  `json:"Context,omitempty"`
	ModelContextSnapshot *ModelContextSnapshot `json:"model_context_snapshot,omitempty"`
	Reasoning            string
	ToolCallID           string
	ToolName             string
	ToolArgs             string
	EntryID              string
	ParentEntryID        string
	Kind                 MessageKind
	ToolResult           *ToolResultView
	Activity             *ActivityPresentation `json:"activity,omitempty"`
	ControlSignal        *ControlSignalView    `json:"control_signal,omitempty"`
	CompactionID         string

	CompactionOperationID string `json:"-"`

	CompactionGeneration int
	CompactionWindowID   string
}

type TranscriptStore interface {
	AppendTranscript(runID string, messages ...Message) error
	Transcript(runID string) ([]Message, error)
}

type MemoryStore struct {
	mu   sync.Mutex
	runs map[string][]Message
}

// A turn owns a single detached immutable prefix. The engine only appends
// to its working slice or replaces it after compaction. The store records
// new entries separately, so a stop hook still sees the original transcript.
type turnTranscript struct {
	*MemoryStore
	runID  string
	prefix []Message
}

func NewTurnTranscript(runID string, history []Message) (TranscriptStore, []Message) {
	active := cloneMessages(history, 8)
	return &turnTranscript{NewMemoryStore(), runID, active[:len(active):len(active)]}, active
}

func (s *turnTranscript) Transcript(runID string) ([]Message, error) {
	if runID != s.runID || len(s.prefix) == 0 {
		return s.MemoryStore.Transcript(runID)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tail := s.runs[runID]
	out := cloneMessages(s.prefix, len(tail))
	for _, message := range tail {
		out = append(out, CloneMessage(message))
	}
	return out, nil
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{runs: map[string][]Message{}}
}

func (s *MemoryStore) AppendTranscript(runID string, messages ...Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	history := s.runs[runID]
	if len(history) == 0 && len(messages) > 0 {
		history = make([]Message, 0, len(messages)+8)
	}
	for _, msg := range messages {
		history = append(history, CloneMessage(msg))
	}
	if len(messages) > 0 {
		s.runs[runID] = history
	}
	return nil
}

func (s *MemoryStore) Transcript(runID string) ([]Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return cloneMessages(s.runs[runID], 8), nil
}

func CloneMessages(messages []Message) []Message {
	return cloneMessages(messages, 0)
}

// Leave room for a turn boundary without growing a long transcript when the
// first admitted context or tool message is appended to a fresh snapshot.
func cloneMessages(messages []Message, extra int) []Message {
	if messages == nil {
		return nil
	}
	out := make([]Message, len(messages), len(messages)+extra)
	for i, msg := range messages {
		out[i] = CloneMessage(msg)
	}
	return out
}

func CloneMessage(msg Message) Message {
	msg.ModelContextParts = append([]ModelContextPart(nil), msg.ModelContextParts...)
	msg.Sources = citation.Clone(msg.Sources)
	msg.Attachments = CloneMessageAttachments(msg.Attachments)
	msg.References = append([]MessageReference(nil), msg.References...)
	msg.Context = append([]MessageContextItem(nil), msg.Context...)
	msg.ModelContextSnapshot = CloneModelContext(msg.ModelContextSnapshot)
	if msg.ToolResult != nil {
		view := *msg.ToolResult
		view.InputRequired = tools.CloneInputRequest(view.InputRequired)
		if view.FullOutput != nil {
			ref := *view.FullOutput
			view.FullOutput = &ref
		}
		view.Attachments = CloneMessageAttachments(view.Attachments)
		msg.ToolResult = &view
	}
	msg.Activity = CloneActivityPresentation(msg.Activity)
	msg.ControlSignal = CloneControlSignalView(msg.ControlSignal)
	return msg
}

func CloneControlSignalView(in *ControlSignalView) *ControlSignalView {
	if in == nil {
		return nil
	}
	return &ControlSignalView{
		Builtin:     in.Builtin,
		Name:        in.Name,
		CallID:      in.CallID,
		Disposition: in.Disposition,
		ErrorCode:   in.ErrorCode,
		OutputText:  in.OutputText,
		ArgsHash:    in.ArgsHash,
		Payload:     cloneActivityPayload(in.Payload),
	}
}

func CloneActivityPresentation(in *ActivityPresentation) *ActivityPresentation {
	return tools.CloneActivityPresentation(in)
}

func cloneActivityPayload(in map[string]any) map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]any, len(in))
	for key, value := range in {
		out[key] = cloneActivityPayloadValue(value)
	}
	return out
}

func cloneActivityPayloadValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		return cloneActivityPayload(typed)
	case []any:
		out := make([]any, len(typed))
		for i, item := range typed {
			out[i] = cloneActivityPayloadValue(item)
		}
		return out
	case []string:
		return append([]string(nil), typed...)
	default:
		return typed
	}
}
