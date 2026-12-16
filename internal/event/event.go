package event

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"github.com/floegence/floret/v7/config"
	"github.com/floegence/floret/v7/internal/providerretry"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/floegence/floret/v7/internal/citation"
	"github.com/floegence/floret/v7/internal/outputbody"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/observation"
	"github.com/floegence/floret/v7/tools"
)

type Type = observation.EventType

const (
	StepStart              = observation.EventTypeStepStart
	ProviderRequest        = observation.EventTypeProviderRequest
	ProviderDelta          = observation.EventTypeProviderDelta
	ProviderReasoning      = observation.EventTypeProviderReasoning
	ProviderToolCallStart  = observation.EventTypeProviderToolCallStart
	ProviderToolCallDelta  = observation.EventTypeProviderToolCallDelta
	ProviderToolCallEnd    = observation.EventTypeProviderToolCallEnd
	ProviderUsage          = observation.EventTypeProviderUsage
	ProviderSources        = observation.EventTypeProviderSources
	ProviderFinish         = observation.EventTypeProviderFinish
	ProviderTransport      = observation.EventTypeProviderTransport
	ProviderRetry          = observation.EventTypeProviderRetry
	ToolCall               = observation.EventTypeToolCall
	ToolDispatchStarted    = observation.EventTypeToolDispatchStarted
	ToolActivityUpdated    = observation.EventTypeToolActivityUpdated
	ToolResult             = observation.EventTypeToolResult
	ToolApprovalRequested  = observation.EventTypeToolApprovalRequested
	ToolApprovalApproved   = observation.EventTypeToolApprovalApproved
	ToolApprovalRejected   = observation.EventTypeToolApprovalRejected
	ToolApprovalTimedOut   = observation.EventTypeToolApprovalTimedOut
	ToolApprovalCanceled   = observation.EventTypeToolApprovalCanceled
	HostedToolCall         = observation.EventTypeHostedToolCall
	HostedToolResult       = observation.EventTypeHostedToolResult
	MCPServerConnecting    = observation.EventTypeMCPServerConnecting
	MCPServerReady         = observation.EventTypeMCPServerReady
	MCPServerFailed        = observation.EventTypeMCPServerFailed
	MCPToolsListed         = observation.EventTypeMCPToolsListed
	MCPToolCall            = observation.EventTypeMCPToolCall
	MCPToolResult          = observation.EventTypeMCPToolResult
	SkillDetected          = observation.EventTypeSkillDetected
	SkillLoaded            = observation.EventTypeSkillLoaded
	SkillBlocked           = observation.EventTypeSkillBlocked
	SkillInstallRequired   = observation.EventTypeSkillInstallRequired
	SkillDisclosureApplied = observation.EventTypeSkillDisclosureApplied
	ContextCompact         = observation.EventTypeContextCompact
	ContextCompactDebug    = observation.EventTypeContextCompactDebug
	ContextContinue        = observation.EventTypeContextContinue
	ThreadEntryCommitted   = observation.EventTypeThreadEntryCommitted
	ThreadTitlePending     = observation.EventTypeThreadTitlePending
	ThreadTitleUpdated     = observation.EventTypeThreadTitleUpdated
	ThreadTitleFailed      = observation.EventTypeThreadTitleFailed
	ControlSignal          = observation.EventTypeControlSignal
	BudgetExceeded         = observation.EventTypeBudgetExceeded
	StepEnd                = observation.EventTypeStepEnd
	RunEnd                 = observation.EventTypeRunEnd
)

type Event struct {
	Transport *observation.ProviderTransportProgress `json:"transport,omitempty"`
	// OutputSourceID is assigned by the Engine before publishing any text.
	OutputSourceID  string    `json:"-"`
	OutputOrder     []string  `json:"-"`
	OutputStartedAt time.Time `json:"-"`
	OutputLastAt    time.Time `json:"-"`
	// OutputBody is borrowed only through the internal OutputBodySink boundary.
	OutputBody *outputbody.Body `json:"-"`

	ProviderLastProgressAt *time.Time             `json:"provider_last_progress_at,omitempty"`
	EstimatedOutputTokens  int64                  `json:"estimated_output_tokens,omitempty"`
	ArgumentPreview        *tools.ArgumentPreview `json:"argument_preview,omitempty"`
	ArgumentPreviewUpdated bool                   `json:"argument_preview_updated,omitempty"`
	Retry                  *providerretry.Info    `json:"retry,omitempty"`
	Type                   Type                   `json:"type"`
	TraceID                string                 `json:"trace_id,omitempty"`
	RunID                  string                 `json:"run_id"`
	ThreadID               string                 `json:"thread_id,omitempty"`
	TurnID                 string                 `json:"turn_id,omitempty"`
	PromptScopeID          string                 `json:"prompt_scope_id,omitempty"`
	Step                   int                    `json:"step,omitempty"`
	Provider               string                 `json:"provider,omitempty"`
	Model                  string                 `json:"model,omitempty"`
	Message                string                 `json:"message,omitempty"`
	ToolID                 string                 `json:"tool_id,omitempty"`
	ToolName               string                 `json:"tool_name,omitempty"`
	ToolKind               string                 `json:"tool_kind,omitempty"`
	// ToolCallMessage is the Engine's authoritative local call for journal projection.
	// It never crosses an observation boundary.
	ToolCallMessage *session.Message `json:"-"`
	// CanonicalEntryID links an effect result event to the journal entry that
	// the effect authority already committed. It is internal projection state.
	CanonicalEntryID   string                      `json:"-"`
	Args               string                      `json:"args,omitempty"`
	ArgsHash           string                      `json:"args_hash,omitempty"`
	Result             string                      `json:"result,omitempty"`
	Err                string                      `json:"err,omitempty"`
	FinishReason       string                      `json:"finish_reason,omitempty"`
	RawFinishReason    string                      `json:"raw_finish_reason,omitempty"`
	FinishInferred     bool                        `json:"finish_inferred,omitempty"`
	CompletionReason   string                      `json:"completion_reason,omitempty"`
	ContinuationReason string                      `json:"continuation_reason,omitempty"`
	Duration           int64                       `json:"duration_ms,omitempty"`
	Metrics            any                         `json:"metrics,omitempty"`
	Metadata           any                         `json:"metadata,omitempty"`
	Activity           *tools.ActivityPresentation `json:"activity,omitempty"`
	// ThreadUsageTotals is populated only after a final provider-usage status
	// has been committed to the canonical thread journal.
	ThreadUsageTotals *ThreadUsageTotals  `json:"thread_usage_totals,omitempty"`
	ContextUsage      *ThreadContextUsage `json:"context_usage,omitempty"`
	Artifacts         []Artifact          `json:"artifacts,omitempty"`
	Sources           []SourceRef         `json:"sources,omitempty"`
	Payload           any                 `json:"-"`
	Timestamp         time.Time           `json:"timestamp"`
}

// ThreadContextUsage contains detached, committed context observations.
type ThreadContextUsage struct {
	Confirmed *observation.ContextStatus `json:"confirmed,omitempty"`
	Estimate  *observation.ContextStatus `json:"estimate,omitempty"`
}

func CloneThreadContextUsage(in *ThreadContextUsage) *ThreadContextUsage {
	if in == nil {
		return nil
	}
	out := *in
	if in.Confirmed != nil {
		v := *in.Confirmed
		v.RequestEstimate.Breakdown = cloneContextBreakdown(v.RequestEstimate.Breakdown)
		v.RequestEstimate.Characters = v.RequestEstimate.Characters.Clone()
		out.Confirmed = &v
	}
	if in.Estimate != nil {
		v := *in.Estimate
		v.RequestEstimate.Breakdown = cloneContextBreakdown(v.RequestEstimate.Breakdown)
		v.RequestEstimate.Characters = v.RequestEstimate.Characters.Clone()
		out.Estimate = &v
	}
	return &out
}

type ThreadUsageTotals struct {
	InputTokens      int64 `json:"input_tokens,omitempty"`
	OutputTokens     int64 `json:"output_tokens,omitempty"`
	CacheReadTokens  int64 `json:"cache_read_tokens,omitempty"`
	CacheWriteTokens int64 `json:"cache_write_tokens,omitempty"`
}

type SourceRef = citation.Source

type Artifact struct {
	ID        string `json:"id,omitempty"`
	SafeLabel string `json:"safe_label,omitempty"`
	URL       string `json:"url,omitempty"`
	Kind      string `json:"kind,omitempty"`
	MIME      string `json:"mime,omitempty"`
	SizeBytes int64  `json:"size_bytes,omitempty"`
	SHA256    string `json:"sha256,omitempty"`
	Path      string `json:"path,omitempty"`
}

type Sink interface {
	Emit(Event)
}

type Sensitivity string

const (
	SensitivityPublic Sensitivity = "public"
	SensitivityRaw    Sensitivity = "raw"
)

const sanitizedErrorPresentMetadataKey = "error_present"

type Redactor func(string) string

type SinkPolicy struct {
	AllowRaw bool
	Redactor Redactor
	// PreserveActivityNavigation is for canonical host/UI observation. Targets
	// remain descriptive resource facts; the host must authorize navigation.
	// Diagnostic sinks must leave this disabled.
	PreserveActivityNavigation bool
}

// OutputBodySink is an in-process presentation handoff. Diagnostic sinks receive
// only sanitized events and never retain an attempt's body owner.
type OutputBodySink interface {
	EmitWithOutputBody(Event, outputbody.Reader, error)
}

func Sanitize(e Event) Event {
	return sanitize(e, SinkPolicy{})
}

func SanitizeWithPolicy(e Event, policy SinkPolicy) Event {
	return sanitize(e, policy)
}

func SanitizePathRefs(e Event) Event {
	e.OutputBody = nil
	return sanitizePathRefs(e, false)
}

func sanitize(e Event, policy SinkPolicy) Event {
	e.OutputBody = nil
	if e.Transport != nil {
		copy := *e.Transport
		e.Transport = &copy
	}
	if e.Retry != nil {
		copy := *e.Retry
		e.Retry = &copy
	}
	e = sanitizePathRefs(e, policy.PreserveActivityNavigation)
	if policy.AllowRaw {
		if policy.Redactor != nil {
			e.Message = policy.Redactor(e.Message)
			e.Args = policy.Redactor(e.Args)
			e.Result = policy.Redactor(e.Result)
			e.Err = policy.Redactor(e.Err)
		}
		if e.Type == ThreadEntryCommitted {
			e.Metadata = withoutMetadataKey(e.Metadata, "detail")
		}
		return e
	}
	if e.ArgsHash == "" && e.Args != "" {
		e.ArgsHash = StableHash(e.Args)
	}
	switch e.Type {
	case ProviderDelta, ProviderReasoning:
		e.Message = ""
	case ProviderToolCallStart, ProviderToolCallDelta, ProviderToolCallEnd:
		e.Args = ""
	case ToolCall, ToolDispatchStarted, ToolActivityUpdated, HostedToolCall:
		e.Args = ""
	case ToolResult, HostedToolResult, ToolApprovalRequested, ToolApprovalApproved, ToolApprovalRejected, ToolApprovalTimedOut, ToolApprovalCanceled:
		e.Metadata = withSanitizedMetadataBool(e.Metadata, sanitizedErrorPresentMetadataKey, strings.TrimSpace(e.Err) != "")
		e.Result = ""
		e.Err = ""
	case ControlSignal:
		e.Metadata = withSanitizedMetadataBool(e.Metadata, sanitizedErrorPresentMetadataKey, strings.TrimSpace(e.Err) != "")
		e.Result = ""
		e.Err = ""
	case ContextCompact:
		e.Result = ""
	case ThreadEntryCommitted:
		e.Message = ""
		e.Args = ""
		e.Result = ""
		e.Err = ""
		e.Metadata = withoutMetadataKey(e.Metadata, "detail")
	}
	e.Err = Redact(e.Err)
	e.Message = Redact(e.Message)
	e.Args = ""
	e.Result = Redact(e.Result)
	e.Metadata = sanitizeMetadata(e.Metadata)
	e.Payload = nil
	e.Sources = sanitizeSourceRefs(e.Sources)
	return e
}

func withoutMetadataKey(value any, key string) any {
	key = strings.TrimSpace(key)
	if key == "" {
		return value
	}
	switch v := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for itemKey, item := range v {
			if itemKey == key {
				continue
			}
			out[itemKey] = item
		}
		return out
	case map[string]string:
		out := make(map[string]string, len(v))
		for itemKey, item := range v {
			if itemKey == key {
				continue
			}
			out[itemKey] = item
		}
		return out
	default:
		return value
	}
}

func sanitizePathRefs(e Event, preserveActivityNavigation bool) Event {
	e.ToolCallMessage = nil
	e.ArgumentPreview = e.ArgumentPreview.Clone()
	if e.ArgumentPreview != nil {
		e.ArgumentPreview.DisplayName = safeActivityText(e.ArgumentPreview.DisplayName, 200)
		if e.ArgumentPreview.Additions != nil && *e.ArgumentPreview.Additions < 0 {
			e.ArgumentPreview.Additions = nil
		}
		if e.ArgumentPreview.Deletions != nil && *e.ArgumentPreview.Deletions < 0 {
			e.ArgumentPreview.Deletions = nil
		}
	}
	e.Message = SafePathRefsText(e.Message)
	e.Args = SafePathRefsText(e.Args)
	e.Result = SafePathRefsText(e.Result)
	e.Err = SafePathRefsText(e.Err)
	e.Metadata = sanitizePathMetadata(e.Metadata)
	e.Activity = normalizeActivityPresentation(e.Activity, preserveActivityNavigation)
	e.Sources = sanitizeSourceRefs(e.Sources)
	for i := range e.Artifacts {
		if e.Artifacts[i].Path != "" {
			e.Artifacts[i].Path = SafePathLabel(e.Artifacts[i].Path)
		}
	}
	return e
}

func sanitizeSourceRefs(in []SourceRef) []SourceRef {
	if len(in) == 0 {
		return nil
	}
	out := make([]SourceRef, 0, len(in))
	for _, ref := range in {
		title := safeActivityText(ref.Title, 240)
		url := safeSourceURL(ref.URL)
		if title == "" && url == "" {
			continue
		}
		ref.Title, ref.URL = title, url
		out = append(out, ref)
	}
	return citation.Normalize(out)
}

func safeSourceURL(value string) string {
	value = strings.TrimSpace(SafePathRefsText(value))
	if value == "" {
		return ""
	}
	lower := strings.ToLower(value)
	if strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://") {
		return Redact(value)
	}
	return safeActivityText(value, 500)
}

// NormalizeActivityPresentation detaches and validates canonical presentation
// while protecting credentials without guessing paths in source text.
// Explicit navigation paths and URIs retain
// their exact spelling; they are resource facts, never authorization evidence.
// Use Sanitize for diagnostic output instead.
func NormalizeActivityPresentation(in *tools.ActivityPresentation) *tools.ActivityPresentation {
	return normalizeActivityPresentation(in, true)
}

func normalizeActivityPresentation(in *tools.ActivityPresentation, preserveNavigation bool) *tools.ActivityPresentation {
	if in == nil {
		return nil
	}
	in = tools.CloneActivityPresentation(in)
	out := &tools.ActivityPresentation{
		Label:       activityDisplayText(in.Label, 200, preserveNavigation),
		Description: activityDisplayText(in.Description, 500, preserveNavigation),
		Renderer:    in.Renderer,
		Chips:       sanitizeActivityChips(in.Chips, preserveNavigation),
		TargetRefs:  sanitizeActivityTargetRefs(in.TargetRefs, preserveNavigation),
		Payload:     sanitizeTypedActivityPayload(in.Payload, preserveNavigation),
	}
	if out.Label == "" &&
		out.Description == "" &&
		out.Renderer == "" &&
		len(out.Chips) == 0 &&
		len(out.TargetRefs) == 0 &&
		out.Payload == nil {
		return nil
	}
	if err := out.Validate(); err != nil {
		return nil
	}
	return out
}

func sanitizeTypedActivityPayload(in tools.ActivityPayload, preserveNavigation bool) tools.ActivityPayload {
	sanitizeError := func(in *tools.ActivityError) *tools.ActivityError {
		if in == nil {
			return nil
		}
		message := activityDisplayText(in.Message, 8_000, preserveNavigation)
		if message == "" {
			return nil
		}
		return &tools.ActivityError{Message: message, Code: in.Code}
	}
	sanitizeText := func(value string) string { return activityDisplayText(value, 8_000, preserveNavigation) }
	switch payload := in.(type) {
	case nil:
		return nil
	case tools.StructuredActivityPayload:
		if payload.Goal != nil {
			goal := *payload.Goal
			goal.Text = activitySourceText(goal.Text, preserveNavigation)
			goal.Evidence = activitySourceText(goal.Evidence, preserveNavigation)
			payload.Goal = &goal
		}
		payload.Status = sanitizeText(payload.Status)
		payload.Operation = sanitizeText(payload.Operation)
		payload.DisplayName = sanitizeText(payload.DisplayName)
		payload.Summary = sanitizeText(payload.Summary)
		payload.Error = sanitizeError(payload.Error)
		payload.Inputs = sanitizeStructuredActivityRows(payload.Inputs, preserveNavigation)
		payload.Rows = sanitizeStructuredActivityRows(payload.Rows, preserveNavigation)
		return payload
	case tools.TerminalActivityPayload:
		payload.Operation = sanitizeText(payload.Operation)
		payload.ExecutionLocation = sanitizeText(payload.ExecutionLocation)
		payload.Command = sanitizeText(payload.Command)
		payload.Status = sanitizeText(payload.Status)
		payload.ProcessID = sanitizeText(payload.ProcessID)
		payload.LatestOutput = sanitizeText(payload.LatestOutput)
		payload.Output = sanitizeText(payload.Output)
		payload.Stdout = sanitizeText(payload.Stdout)
		payload.Stderr = sanitizeText(payload.Stderr)
		payload.PendingResult = sanitizeText(payload.PendingResult)
		payload.Error = sanitizeError(payload.Error)
		return payload
	case tools.FileActivityPayload:
		payload.Path = sanitizeText(payload.Path)
		payload.Operation = sanitizeText(payload.Operation)
		payload.Status = sanitizeText(payload.Status)
		payload.Summary = sanitizeText(payload.Summary)
		payload.DisplayName = sanitizeText(payload.DisplayName)
		payload.Content = sanitizeText(payload.Content)
		payload.ChangeType = sanitizeText(payload.ChangeType)
		diff, truncated := boundedActivityDisplayText(payload.UnifiedDiff, 8_000, preserveNavigation)
		payload.UnifiedDiff = diff
		payload.Truncated = payload.Truncated || truncated
		payload.DiffUnavailableReason = sanitizeText(payload.DiffUnavailableReason)
		payload.Error = sanitizeError(payload.Error)
		return payload
	case tools.PatchActivityPayload:
		payload.Path = sanitizeText(payload.Path)
		payload.Diff = sanitizeText(payload.Diff)
		payload.Status = sanitizeText(payload.Status)
		payload.Summary = sanitizeText(payload.Summary)
		payload.InputFormat = sanitizeText(payload.InputFormat)
		payload.NormalizedFormat = sanitizeText(payload.NormalizedFormat)
		if payload.Mutations != nil {
			mutations := append(tools.FileMutationActivityPayloads(nil), (*payload.Mutations)...)
			payload.Mutations = &mutations
			for i := range *payload.Mutations {
				(*payload.Mutations)[i].Target = sanitizeActivityTarget((*payload.Mutations)[i].Target, preserveNavigation)
				(*payload.Mutations)[i].DisplayName = sanitizeText((*payload.Mutations)[i].DisplayName)
				(*payload.Mutations)[i].ChangeType = sanitizeText((*payload.Mutations)[i].ChangeType)
				diff, truncated := boundedActivityDisplayText((*payload.Mutations)[i].UnifiedDiff, 8_000, preserveNavigation)
				(*payload.Mutations)[i].UnifiedDiff = diff
				(*payload.Mutations)[i].Truncated = (*payload.Mutations)[i].Truncated || truncated
				(*payload.Mutations)[i].DiffUnavailableReason = sanitizeText((*payload.Mutations)[i].DiffUnavailableReason)
			}
		}
		payload.Error = sanitizeError(payload.Error)
		return payload
	case tools.WebSearchActivityPayload:
		payload.Operation = sanitizeText(payload.Operation)
		payload.URL = sanitizeText(payload.URL)
		payload.Pattern = sanitizeText(payload.Pattern)
		payload.Query = sanitizeText(payload.Query)
		payload.Status = sanitizeText(payload.Status)
		payload.Error = sanitizeError(payload.Error)
		for i := range payload.Results {
			payload.Results[i].Title = sanitizeText(payload.Results[i].Title)
			payload.Results[i].URL = sanitizeText(payload.Results[i].URL)
			payload.Results[i].Snippet = sanitizeText(payload.Results[i].Snippet)
		}
		return payload
	case tools.WebFetchActivityPayload:
		payload.URL = sanitizeText(payload.URL)
		payload.FinalURL = sanitizeText(payload.FinalURL)
		payload.Status = sanitizeText(payload.Status)
		payload.ContentType = sanitizeText(payload.ContentType)
		payload.Format = sanitizeText(payload.Format)
		payload.ContentPreview = activityDisplayText(payload.ContentPreview, 2_000, preserveNavigation)
		payload.Error = sanitizeError(payload.Error)
		if payload.SiteIcon != nil {
			payload.SiteIcon = &tools.WebFetchActivityIcon{
				ContentType: sanitizeText(payload.SiteIcon.ContentType),
				Data:        append([]byte(nil), payload.SiteIcon.Data...),
			}
		}
		return payload
	case tools.TodosActivityPayload:
		payload.Operation = sanitizeText(payload.Operation)
		for i := range payload.Items {
			payload.Items[i].Text = sanitizeText(payload.Items[i].Text)
			payload.Items[i].Status = sanitizeText(payload.Items[i].Status)
		}
		return payload
	case tools.QuestionActivityPayload:
		payload.PromptID = sanitizeText(payload.PromptID)
		for i := range payload.Questions {
			payload.Questions[i].ID = sanitizeText(payload.Questions[i].ID)
			payload.Questions[i].Question = sanitizeText(payload.Questions[i].Question)
			for j := range payload.Questions[i].Options {
				payload.Questions[i].Options[j].Label = sanitizeText(payload.Questions[i].Options[j].Label)
				payload.Questions[i].Options[j].Description = sanitizeText(payload.Questions[i].Options[j].Description)
			}
		}
		for i := range payload.Answers {
			payload.Answers[i].QuestionID = sanitizeText(payload.Answers[i].QuestionID)
			for j := range payload.Answers[i].Values {
				payload.Answers[i].Values[j] = sanitizeText(payload.Answers[i].Values[j])
			}
		}
		return payload
	case tools.CompletionActivityPayload:
		payload.Status = sanitizeText(payload.Status)
		payload.Summary = sanitizeText(payload.Summary)
		return payload
	case tools.SubAgentActivityPayload:
		payload.Path = sanitizeText(payload.Path)
		payload.TaskName = sanitizeText(payload.TaskName)
		payload.TaskDescription = sanitizeText(payload.TaskDescription)
		payload.Title = sanitizeText(payload.Title)
		payload.HostProfileRef = sanitizeText(payload.HostProfileRef)
		payload.ForkMode = sanitizeText(payload.ForkMode)
		payload.Status = sanitizeText(payload.Status)
		payload.LastMessage = sanitizeText(payload.LastMessage)
		payload.WaitingPrompt = sanitizeText(payload.WaitingPrompt)
		return payload
	case tools.SubAgentOperationActivityPayload:
		payload.Status = sanitizeText(payload.Status)
		for i := range payload.Targets {
			payload.Targets[i].TaskName = sanitizeText(payload.Targets[i].TaskName)
			payload.Targets[i].TaskDescription = sanitizeText(payload.Targets[i].TaskDescription)
			payload.Targets[i].Status = sanitizeText(payload.Targets[i].Status)
		}
		payload.Error = sanitizeError(payload.Error)
		return payload
	default:
		return nil
	}
}

func sanitizeStructuredActivityRows(in []tools.StructuredActivityRow, preserveNavigation bool) []tools.StructuredActivityRow {
	out := append([]tools.StructuredActivityRow(nil), in...)
	for i := range out {
		row := &out[i]
		row.Target = sanitizeActivityTarget(row.Target, preserveNavigation)
		row.Title = activityDisplayText(row.Title, 8_000, preserveNavigation)
		row.Meta = activityDisplayText(row.Meta, 8_000, preserveNavigation)
		row.InvalidUTF8Replaced = row.InvalidUTF8Replaced || !utf8.ValidString(row.Content)
		content := strings.ToValidUTF8(row.Content, "\uFFFD")
		if !preserveNavigation {
			content = SafePathRefsText(content)
		}
		protected := Redact(content)
		row.Redacted = row.Redacted || protected != content
		row.Content = protected
		if row.Format == tools.StructuredActivityRowFormatCode {
			if len(row.Content) > 64<<10 {
				end := 64 << 10
				for end > 0 && !utf8.RuneStart(row.Content[end]) {
					end--
				}
				row.Content = row.Content[:end]
				row.Truncated = true
			}
		} else {
			if len([]rune(row.Content)) > 8_000 {
				row.Truncated = true
				row.Content = string([]rune(row.Content)[:8_000])
			}
		}
	}
	return out
}

func activitySourceText(value string, preserveContent bool) string {
	value = strings.ToValidUTF8(value, "\uFFFD")
	if !preserveContent {
		value = SafePathRefsText(value)
	}
	return Redact(value)
}

// Authorized display preserves host-authored text; diagnostic sinks retain
// their restricted path projection. Neither projection mutates the source.
func activityDisplayText(value string, limit int, preserveContent bool) string {
	text, _ := boundedActivityDisplayText(value, limit, preserveContent)
	return text
}

func safeActivityText(value string, limit int) string {
	return activityDisplayText(value, limit, false)
}

func boundedActivityDisplayText(value string, limit int, preserveContent bool) (string, bool) {
	value = strings.ToValidUTF8(value, "\uFFFD")
	if !preserveContent {
		value = strings.TrimSpace(SafePathRefsText(value))
	}
	// Credential replacement may expand the text. Enforce the display contract
	// on the protected result so a valid payload cannot disappear at validation.
	value = Redact(value)
	if limit > 0 && len([]rune(value)) > limit {
		return string([]rune(value)[:limit]), true
	}
	return value, false
}

func sanitizeActivityChips(in []tools.ActivityChip, preserveContent bool) []tools.ActivityChip {
	if len(in) == 0 {
		return nil
	}
	out := make([]tools.ActivityChip, 0, len(in))
	for _, chip := range in {
		item := tools.ActivityChip{
			Kind:  safeActivityToken(chip.Kind, 64),
			Label: activityDisplayText(chip.Label, 120, preserveContent),
			Value: activityDisplayText(chip.Value, 120, preserveContent),
			Tone:  safeActivityToken(chip.Tone, 32),
		}
		if item.Kind == "" || item.Label == "" {
			continue
		}
		out = append(out, item)
	}
	return out
}

func sanitizeActivityTargetRefs(in []tools.ActivityTargetRef, preserveNavigation bool) []tools.ActivityTargetRef {
	if len(in) == 0 {
		return nil
	}
	out := make([]tools.ActivityTargetRef, 0, len(in))
	for _, ref := range in {
		if item := sanitizeActivityTarget(&ref, preserveNavigation); item != nil {
			out = append(out, *item)
		}
	}
	return out
}

func sanitizeActivityTarget(in *tools.ActivityTargetRef, preserveNavigation bool) *tools.ActivityTargetRef {
	if in == nil {
		return nil
	}
	out := *in
	out.Kind = safeActivityToken(out.Kind, 64)
	out.Label = activityDisplayText(out.Label, 240, preserveNavigation)
	if !preserveNavigation {
		out.URI = safeActivityURI(out.URI)
		out.Path = safeActivityPath(out.Path)
	}
	if out.Line < 0 {
		out.Line = 0
	}
	if out.Kind == "" || out.Label == "" {
		return nil
	}
	return &out
}

func safeActivityToken(value string, limit int) string {
	value = strings.TrimSpace(value)
	if value == "" || len([]rune(value)) > limit {
		return ""
	}
	for _, r := range value {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			continue
		}
		switch r {
		case '_', '-', '.', ':':
			continue
		default:
			return ""
		}
	}
	return value
}

func safeActivityURI(value string) string {
	value = strings.TrimSpace(value)
	if value == "" || len([]rune(value)) > 1000 {
		return ""
	}
	if strings.HasPrefix(value, "http://") ||
		strings.HasPrefix(value, "https://") ||
		strings.HasPrefix(value, "artifact://") {
		return Redact(value)
	}
	return ""
}

func safeActivityPath(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	return SafePathLabel(value)
}

type SerialSink struct {
	mu     sync.Mutex
	Inner  Sink
	Policy SinkPolicy
}

func (s *SerialSink) Emit(e Event) {
	if s == nil || s.Inner == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Inner.Emit(sanitize(e, s.Policy))
}

func NewSerialSink(inner Sink, policy SinkPolicy) *SerialSink {
	return &SerialSink{Inner: inner, Policy: policy}
}

type Recorder struct {
	mu     sync.Mutex
	Events []Event
}

func (r *Recorder) Emit(e Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e.OutputBody = nil
	r.Events = append(r.Events, e)
}

func (r *Recorder) Snapshot() []Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Event(nil), r.Events...)
}

func SafePathLabel(path string) string {
	if path == "" {
		return ""
	}
	base := filepath.Base(path)
	if index := strings.LastIndex(base, `\`); index >= 0 && index+1 < len(base) {
		base = base[index+1:]
	}
	if base == "." || base == string(filepath.Separator) || base == "" {
		base = "artifact"
	}
	sum := sha256.Sum256([]byte(path))
	return base + "#" + hex.EncodeToString(sum[:])[:12]
}

var pathRefPattern = regexp.MustCompile(`(?:~/[^\s,"'<>]+|/[^\s,"'<>]+|[A-Za-z]:\\[^\s,"'<>]+)`)

func SafePathRefsText(value string) string {
	if value == "" {
		return ""
	}
	// Every accepted path spelling contains a slash or a Windows separator.
	// Avoid running the Unicode regexp over large ordinary message bodies.
	if !strings.ContainsAny(value, `/\`) {
		return value
	}
	matches := pathRefPattern.FindAllStringIndex(value, -1)
	if len(matches) == 0 {
		return value
	}
	var out strings.Builder
	last := 0
	for _, match := range matches {
		start, end := match[0], match[1]
		text := value[start:end]
		if preservePathRef(value, start, text) {
			continue
		}
		path := strings.TrimRight(text, ".,;:!?)`]}*")
		if path == "" {
			continue
		}
		out.WriteString(value[last:start])
		out.WriteString(SafePathLabel(path))
		out.WriteString(text[len(path):])
		last = end
	}
	if last == 0 {
		return value
	}
	out.WriteString(value[last:])
	return out.String()
}

func preservePathRef(value string, start int, text string) bool {
	// Bare slashes include code comment delimiters, not private path names.
	if strings.Trim(text, "/") == "" {
		return true
	}
	if strings.HasPrefix(text, "/artifacts/") {
		return true
	}
	if !pathRefStartsAtBoundary(value, start) {
		return true
	}
	if start > 0 && value[start-1] == ':' {
		schemeStart := start - 1
		for schemeStart > 0 {
			r := value[schemeStart-1]
			if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') {
				schemeStart--
				continue
			}
			break
		}
		switch strings.ToLower(value[schemeStart : start-1]) {
		case "http", "https", "ws", "wss":
			return true
		}
	}
	return false
}

func pathRefStartsAtBoundary(value string, start int) bool {
	if start <= 0 || start > len(value) {
		return true
	}
	prev := value[start-1]
	if (prev >= 'a' && prev <= 'z') || (prev >= 'A' && prev <= 'Z') || (prev >= '0' && prev <= '9') {
		return false
	}
	switch prev {
	case '_', '-', '.':
		return false
	default:
		return true
	}
}

func sanitizeMetadata(value any) any {
	switch v := value.(type) {
	case nil:
		return nil
	case string:
		return safeStringLabel(v)
	case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		return v
	case map[string]string:
		out := make(map[string]string, len(v))
		for key, item := range v {
			out[key] = sanitizeMetadataString(key, item)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, item := range v {
			out[key] = sanitizeMetadataWithKey(key, item)
		}
		return out
	case []string:
		out := make([]string, len(v))
		for i, item := range v {
			out[i] = safeStringLabel(item)
		}
		return out
	case []map[string]string:
		out := make([]map[string]string, len(v))
		for i, item := range v {
			out[i] = make(map[string]string, len(item))
			for itemKey, value := range item {
				out[i][itemKey] = sanitizeMetadataString(itemKey, value)
			}
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = sanitizeMetadata(item)
		}
		return out
	default:
		data, err := json.Marshal(v)
		if err != nil {
			return "[redacted]"
		}
		return safeStringLabel(string(data))
	}
}

func withSanitizedMetadataBool(value any, key string, enabled bool) any {
	if !enabled {
		return value
	}
	switch v := value.(type) {
	case nil:
		return map[string]any{key: true}
	case map[string]any:
		out := make(map[string]any, len(v)+1)
		for itemKey, item := range v {
			out[itemKey] = item
		}
		out[key] = true
		return out
	case map[string]string:
		out := make(map[string]any, len(v)+1)
		for itemKey, item := range v {
			out[itemKey] = item
		}
		out[key] = true
		return out
	default:
		return map[string]any{
			"details": sanitizeMetadata(value),
			key:       true,
		}
	}
}

func sanitizePathMetadata(value any) any {
	return sanitizePathMetadataWithKey("", value)
}

func sanitizePathMetadataWithKey(key string, value any) any {
	switch v := value.(type) {
	case nil:
		return nil
	case string:
		if metadataKeyIsPath(key) {
			return SafePathLabel(v)
		}
		return SafePathRefsText(v)
	case map[string]string:
		out := make(map[string]string, len(v))
		for itemKey, item := range v {
			out[itemKey] = sanitizePathMetadataWithKey(itemKey, item).(string)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(v))
		for itemKey, item := range v {
			out[itemKey] = sanitizePathMetadataWithKey(itemKey, item)
		}
		return out
	case []string:
		out := make([]string, len(v))
		for i, item := range v {
			if metadataKeyIsPath(key) {
				out[i] = SafePathLabel(item)
			} else {
				out[i] = SafePathRefsText(item)
			}
		}
		return out
	case []map[string]string:
		out := make([]map[string]string, len(v))
		for i, item := range v {
			out[i] = make(map[string]string, len(item))
			for itemKey, value := range item {
				out[i][itemKey] = sanitizePathMetadataWithKey(itemKey, value).(string)
			}
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = sanitizePathMetadataWithKey(key, item)
		}
		return out
	default:
		return value
	}
}

func metadataKeyIsPath(key string) bool {
	key = strings.ToLower(strings.TrimSpace(key))
	return key == "path" ||
		key == "workdir" ||
		key == "cwd" ||
		key == "dir" ||
		key == "directory" ||
		strings.HasSuffix(key, "_path") ||
		strings.HasSuffix(key, "_dir") ||
		strings.HasSuffix(key, "_directory")
}

func sanitizeMetadataWithKey(key string, value any) any {
	switch v := value.(type) {
	case string:
		return sanitizeMetadataString(key, v)
	case []string:
		out := make([]string, len(v))
		for i, item := range v {
			out[i] = sanitizeMetadataString(key, item)
		}
		return out
	case []map[string]string:
		out := make([]map[string]string, len(v))
		for i, item := range v {
			out[i] = make(map[string]string, len(item))
			for itemKey, value := range item {
				out[i][itemKey] = sanitizeMetadataString(itemKey, value)
			}
		}
		return out
	default:
		if value, ok := metadataUnderlyingString(value); ok {
			return sanitizeMetadataString(key, value)
		}
		return sanitizeMetadata(value)
	}
}

func metadataUnderlyingString(value any) (string, bool) {
	if value == nil {
		return "", false
	}
	rv := reflect.ValueOf(value)
	if !rv.IsValid() || rv.Kind() != reflect.String {
		return "", false
	}
	return rv.String(), true
}

func sanitizeMetadataString(key, value string) string {
	if publicMetadataTextKey(key) && safeMetadataText(value) && Redact(value) == value {
		return value
	}
	if publicMetadataStringKey(key) && safeMetadataToken(value) && Redact(value) == value {
		return value
	}
	return safeStringLabel(value)
}

func publicMetadataTextKey(key string) bool {
	return key == "next_action"
}

func publicMetadataStringKey(key string) bool {
	if strings.HasPrefix(key, "correlation.") || strings.HasPrefix(key, "host.") {
		return true
	}
	switch key {
	case "server_id", "skill_id", "tool_name", "remote_tool", "source_kind", "source_label", "status", "transport", "protocol_version", "failure_category", "next_action", "capability", "permission_mode", "content_hash", "prompt_sha256", "control_disposition", "control_error_code":
		return true
	case "approval_id", "state", "kind", "effect", "effects":
		return true
	case "pending_handle", "pending_state":
		return true
	case "pressure_signal", "pressure_source", "pressure_anchor_reason", "confidence", "estimate_source", "estimate_method", "compaction_trigger", "trigger", "reason", "source":
		return true
	case "operation_id", "request_id", "stage", "phase", "summary_phase", "summary_retry_reason", "summary_count_source", "summary_split_reason", "compaction_id", "compaction_window_id", "previous_compaction_id", "provider_state_kind":
		return true
	default:
		return false
	}
}

func safeMetadataText(value string) bool {
	if len(value) > 240 {
		return false
	}
	for _, r := range value {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			continue
		}
		switch r {
		case '_', '-', '.', ':', ',', ' ', '(', ')':
			continue
		default:
			return false
		}
	}
	return true
}

func safeMetadataToken(value string) bool {
	if len(value) > 240 {
		return false
	}
	for _, r := range value {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			continue
		}
		switch r {
		case '_', '-', '.', ':', ',':
			continue
		default:
			return false
		}
	}
	return true
}

func safeStringLabel(value string) string {
	if value == "" {
		return ""
	}
	redacted := Redact(value)
	return "[redacted]#" + StableHash(redacted)[:12]
}

func cloneContextBreakdown(in config.ContextBreakdown) config.ContextBreakdown {
	if in.Details != nil {
		details := *in.Details
		details.Items = append([]config.ContextTokenDetail(nil), details.Items...)
		in.Details = &details
	}
	return in
}
