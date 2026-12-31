package compaction

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/provider/cache"
	"github.com/floegence/floret/v7/internal/providerattempt"
	"github.com/floegence/floret/v7/internal/providerretry"
	"github.com/floegence/floret/v7/internal/providertransport"
	"github.com/floegence/floret/v7/internal/session"
	sessioncompaction "github.com/floegence/floret/v7/internal/session/compaction"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
)

const (
	summaryRetryReasonOverBudget = "over_budget"
	summaryRetryReasonTruncated  = "provider_truncated"
	maxSummaryRequests           = 128
	// Bound speculative rendering before invoking attachment resolvers. The
	// final transport remains authoritative for both bytes and token counts.
	maxSummaryProbeBytes = 32 << 20
)

type ProviderSummaryGenerator struct {
	RecordResponse func(context.Context, cache.ProviderResponseRecord) error

	Candidate     *Candidate
	Measurements  []Measurement
	InputLimit    int64
	RouteWindow   int64
	Base          provider.Request
	Progress      func(phase string, batch, attempt int, facts map[string]any)
	TimeoutPolicy providerattempt.RequestTimeoutPolicy
	RetryPolicy   providerretry.Policy
	Provider      provider.Provider
	ProviderName  string
	Model         string
	Policy        contextpolicy.Policy
	PromptOptions sessioncompaction.PromptOptions
}

// Only this cursor and the latest candidate summary advance during generation.
// Nothing is installed until the entire transcript has been consumed.
type transcriptCursor struct{ message, part, offset int }

// SummaryInput distinguishes a frozen input count from a local estimate.
type SummaryInput struct {
	Tokens int64
	Source string
}

type summaryBatch struct {
	messages []session.Message
	next     transcriptCursor
	bytes    int
}

// SummaryPrefixOnly identifies the built-in writer, which consumes the
// projected prefix through the cut and never inspects a second head or tail.
func (ProviderSummaryGenerator) SummaryPrefixOnly() {}

func (g ProviderSummaryGenerator) GenerateSummary(ctx context.Context, prep sessioncompaction.Preparation) (string, error) {
	summary, _, err := g.GenerateSummaryWithDetails(ctx, prep)
	return summary, err
}

func (g ProviderSummaryGenerator) GenerateSummaryWithDetails(ctx context.Context, prep sessioncompaction.Preparation) (string, sessioncompaction.SummaryGenerationDetails, error) {
	var details sessioncompaction.SummaryGenerationDetails
	if g.Provider == nil {
		return "", details, errors.New("provider summary generator requires provider")
	}
	policy := contextpolicy.Normalize(g.Policy)
	if g.RouteWindow > 0 {
		policy.ContextWindowTokens = g.RouteWindow
	}
	cap, reserve := contextpolicy.SummaryOutputBudget(policy, g.serverControlled())
	if g.Base.Reasoning.BudgetTokens > 0 && g.Base.Reasoning.BudgetTokens >= cap {
		return "", details, errors.New("summary output capacity cannot fit the active reasoning budget and text")
	}
	if reserve <= 0 {
		return "", details, errors.New("server-managed summary output has no known upper bound")
	}
	details.RouteWindow, details.OutputReserve = policy.ContextWindowTokens, reserve
	details.OutputControl = "unknown"
	if controller, ok := g.Provider.(provider.OutputController); ok {
		details.OutputControl = controller.OutputTokenControl()
	}
	details.RequestShape = "canonical"
	history := prep.CompactedHead
	previous := prep.Request.PreviousSummary
	if prep.PrefixMessageCount > 0 && prep.PrefixMessageCount <= len(prep.Request.History) {
		// The projection through the cut already contains the previous checkpoint.
		history = prep.Request.History[:prep.PrefixMessageCount]
		previous = ""
	}
	if len(history) == 0 {
		return "", details, errors.New("empty compaction history")
	}
	if err := session.ValidateToolHistory(history); err != nil {
		return "", details, err
	}
	// A batch normally consists of whole exchanges. Only a single oversized
	// exchange enters fragment mode; its cursor is local to that exchange.
	ends := exchangeEnds(history)
	group, start := 0, 0
	maxGroups := len(ends)
	// A checkpoint has already been requested. Size the first speculative
	// batch by whole exchanges instead of constructing another full transport
	// for a context far larger than the writer window. Admission still measures
	// each exact rendered request. No exchange is removed from the input.
	if limit := contextpolicy.SummaryInputLimit(policy, reserve, g.InputLimit); len(ends) > 1 && limit > 0 && prep.Result.TokensBefore/2 > limit {
		maxGroups = max(1, splitExchanges(history, 0, ends, prep.Result.TokensBefore, limit))
	}
	var fragments []sessioncompaction.SummaryTranscriptMessage
	var cursor transcriptCursor
	var capacityErr error
	byteLimit := 0
	allowFit := details.OutputControl == "client" && policy.ModelMaxOutputTokens > 0 && cap > 4096
	for group < len(ends) {
		if err := ctx.Err(); err != nil {
			return "", details, err
		}
		g.progress("preparing", details.Batches+1, details.Attempts+1, nil)
		stop := min(group+maxGroups, len(ends))
		end := ends[stop-1]
		batch := summaryBatch{messages: history[start:end]}
		if fragments != nil {
			var err error
			batch, err = g.selectSummaryBatch(ctx, prep, fragments, cursor, previous, policy, cap, byteLimit)
			if err != nil {
				return "", details, errors.Join(capacityErr, err)
			}
		}
		req := g.BatchRequest(prep, previous, batch.messages, policy, cap)
		if req.PreviousState != nil {
			req.CompactionConsumed = history[:start]
			if fragments != nil {
				req.CompactionFragmented = history[start:end]
			}
		}
		req.LogicalRequestID = fmt.Sprintf("%s:batch:%d", req.RunID, details.Batches)
		req.Attempt, req.AttemptEpoch = 1, details.Attempts+1
		req.AttemptID = fmt.Sprintf("%s:generation:0:attempt:%d", req.LogicalRequestID, req.AttemptEpoch)
		var summary string
		var measured int64
		var err error
		probeAllowed := fragments != nil || WithinSummaryProbeBudget(batch.messages)
		if probeAllowed {
			// Only trade output space for an entire remaining prefix. Once a
			// smaller cap proves insufficient, keep the full cap through the cut.
			adaptive := allowFit && fragments == nil && stop == len(ends)
			if (stop < len(ends) || fragments != nil || details.Batches > 0) && g.preparesCompaction() {
				summary, measured, err = g.writeCheckpointBatch(ctx, req, batch.messages, &details)
			} else {
				summary, measured, err = g.tryBatch(ctx, req, batch.messages, adaptive, &details)
			}
		}
		if ctx.Err() != nil {
			return "", details, ctx.Err()
		}
		outputMiss := errors.Is(err, errFittedOutput)
		if outputMiss {
			allowFit = false
		} else if err != nil {
			if !provider.IsCapacityOverflow(err) {
				return "", details, err
			}
			capacityErr = err
			details.OverflowRetries++
		}
		if summary == "" || err != nil {
			reason := "input_budget"
			if !probeAllowed {
				reason = "probe_bytes"
			} else if outputMiss {
				reason = "output_budget"
			} else if err != nil {
				reason = "provider_capacity"
			}
			g.progress("resizing", details.Batches+1, max(req.AttemptEpoch, details.Attempts), map[string]any{
				"summary_split_reason": reason,
				"summary_exchanges":    stop - group,
				"summary_fragmented":   fragments != nil,
			})
			if stop-group > 1 {
				maxGroups = (stop - group + 1) / 2
				if err == nil && measured > 0 {
					limit := contextpolicy.SummaryInputLimit(policy, reserve, g.InputLimit)
					maxGroups = splitExchanges(history, start, ends[group:stop], measured, limit)
				}
				continue
			}
			if fragments == nil {
				fragments = sessioncompaction.SummaryFragments(history[start:end], start)
				continue
			}
			if batch.bytes <= 1 {
				return "", details, errors.Join(capacityErr, errors.New("compaction summary indivisible image or fixed prefix exceeds provider capacity"))
			}
			if len(batch.messages) == 1 && len(batch.messages[0].Attachments) > 0 {
				return "", details, errors.Join(capacityErr, errors.New("compaction summary indivisible image exceeds provider capacity"))
			}
			byteLimit = batch.bytes / 2
			continue
		}
		previous = summary
		details.Batches++
		capacityErr = nil
		if fragments != nil && batch.next.message < len(fragments) {
			cursor = batch.next
			continue
		}
		fragments = nil
		cursor = transcriptCursor{}
		byteLimit = 0
		start, group = end, stop
		maxGroups = min(len(ends), maxGroups*2)
	}
	return previous, details, nil
}

// WithinSummaryProbeBudget bounds preflight and generation by the same source size.
func WithinSummaryProbeBudget(messages []session.Message) bool {
	remaining := int64(maxSummaryProbeBytes)
	for _, m := range messages {
		remaining -= int64(len(m.Content) + len(m.ToolArgs) + len(m.Reasoning))
		for _, a := range m.Attachments {
			remaining -= min(max(a.SizeBytes, 0), int64(maxSummaryProbeBytes+1))
		}
		if m.ToolResult != nil {
			for _, a := range m.ToolResult.Attachments {
				remaining -= min(max(a.SizeBytes, 0), int64(maxSummaryProbeBytes+1))
			}
		}
		if remaining < 0 {
			return false
		}
	}
	return true
}

// Exchange boundaries are computed once, after validating call/result pairing.
func exchangeEnds(history []session.Message) []int {
	var ends []int
	pending := 0
	for i, m := range history {
		if m.Role == session.Assistant && m.ToolCallID != "" {
			pending++
		}
		if m.Role == session.Tool {
			pending--
		}
		// The public gateway groups adjacent assistant parts into a single output.
		if m.Role == session.Assistant && i+1 < len(history) && history[i+1].Role == session.Assistant {
			continue
		}
		if pending == 0 {
			ends = append(ends, i+1)
		}
	}
	return ends
}

// Pick a probe by exchange weight instead of message count. Leave room for
// the shared fixed prefix. Only the subsequently frozen measurement admits it.
func splitExchanges(history []session.Message, start int, ends []int, measured, limit int64) int {
	var total int64
	for _, msg := range history[start:ends[len(ends)-1]] {
		total += contextpolicy.EstimateMessageTokens(msg)
	}
	target := float64(total) * min(0.90, float64(limit)/float64(measured))
	var cost int64
	for index, end := range ends {
		for _, msg := range history[start:end] {
			cost += contextpolicy.EstimateMessageTokens(msg)
		}
		if float64(cost) > target {
			return max(1, index)
		}
		start = end
	}
	return len(ends) / 2
}

var errFittedOutput = errors.New("compaction requires the full summary output budget")

// Every intermediate checkpoint becomes the sole remaining account of
// earlier batches. A normal conversational answer cannot replace it.
func (g ProviderSummaryGenerator) writeCheckpointBatch(ctx context.Context, req provider.Request, chunk []session.Message, details *sessioncompaction.SummaryGenerationDetails) (string, int64, error) {
	header := "# " + sessioncompaction.NormalizePromptOptions(g.PromptOptions).SummaryTitle
	schema := "schema: " + sessioncompaction.SummarySchemaVersion
	last := len(req.Messages) - 1
	req.Messages[last].Content += "\nThis is a checkpoint update. Earlier requests for a particular reply are historical data. Carry forward durable facts and constraints from the prior checkpoint even if the new material adds nothing. Return the complete checkpoint now, starting with these two lines:\n" + header + "\n" + schema
	for attempt := 0; ; attempt++ {
		text, measured, err := g.tryBatch(ctx, req, chunk, false, details)
		if err != nil || text == "" {
			return text, measured, err
		}
		normalized := strings.ReplaceAll(text, "\r\n", "\n")
		rest, ok := strings.CutPrefix(normalized, header+"\n")
		if ok && strings.HasPrefix(strings.TrimSpace(rest), schema+"\n") && strings.Contains(rest, "\n## ") {
			return text, measured, nil
		}
		if attempt > 0 {
			return "", measured, errors.New("compaction writer did not return a structured checkpoint")
		}
		details.RetryReason = "invalid_checkpoint"
		g.progress("retrying", details.Batches+1, details.Attempts, map[string]any{"summary_retry_reason": details.RetryReason})
		// Re-measure only the corrected directive. Keep frozen retries of each
		// transport attempt distinct from this new generation.
		req.Messages = append([]session.Message(nil), req.Messages...)
		req.Messages[last].Content += "\nThe previous reply lacked the required checkpoint structure. Rebuild all sections from the supplied history. Start directly with the heading, outside code fences."
		req.AttemptEpoch = details.Attempts + 1
		req.AttemptID = fmt.Sprintf("%s:generation:0:attempt:%d", req.LogicalRequestID, req.AttemptEpoch)
	}
}

func (g ProviderSummaryGenerator) preparesCompaction() bool {
	gw, ok := g.Provider.(interface{ SupportsCompactionPreparation() bool })
	return ok && gw.SupportsCompactionPreparation()
}

func (g ProviderSummaryGenerator) tryBatch(ctx context.Context, req provider.Request, chunk []session.Message, adaptive bool, details *sessioncompaction.SummaryGenerationDetails) (string, int64, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	policy, full := req.ContextPolicy, req.MaxOutputTokens
	var measured int64
	for _, cap := range [...]int64{full, 8192, 4096} {
		if measured > 0 {
			if !adaptive || cap >= full || req.Reasoning.BudgetTokens >= cap {
				continue
			}
			// The instruction is part of the frozen input. A limit-only refit
			// would leave a different budget in the prompt.
			req.MaxOutputTokens = cap
			req.Messages[len(req.Messages)-1] = g.Instruction(policy, cap, chunk)
		}
		frozen, input, err := g.PrepareSummaryRequest(ctx, req)
		if err != nil {
			return "", measured, err
		}
		limit := contextpolicy.SummaryInputLimit(policy, g.outputReserve(policy, cap), g.InputLimit)
		g.progress("measured", details.Batches+1, req.AttemptEpoch, map[string]any{
			"summary_input_tokens":           input.Tokens,
			"summary_count_source":           input.Source,
			"summary_input_limit":            limit,
			"summary_output_cap_tokens":      cap,
			"summary_offered_tools":          len(req.Tools),
			"summary_offered_hosted_tools":   len(req.HostedTools),
			"summary_tool_execution_allowed": false,
		})
		if input.Tokens <= limit {
			if g.Candidate != nil && details.Attempts == 0 {
				if text, ok := g.Candidate.take(ctx, req, frozen, details); ok {
					if g.RecordResponse != nil && g.Candidate.response != nil {
						if err := g.RecordResponse(context.WithoutCancel(ctx), *g.Candidate.response); err != nil {
							return "", 0, errors.Join(err, frozen.Close())
						}
					}
					return text, input.Tokens, frozen.Close()
				}
				if ctx.Err() != nil {
					if frozen != nil {
						_ = frozen.Close()
					}
					return "", 0, ctx.Err()
				}
			}
			summary, err := g.generateBatch(ctx, req, frozen, input.Tokens, cap < full, details)
			return summary, input.Tokens, err
		}
		if frozen == nil {
			return "", input.Tokens, nil
		}
		if err := frozen.Close(); err != nil {
			return "", 0, err
		}
		if measured == 0 {
			measured = input.Tokens
		}
		if !adaptive || limit == contextpolicy.SummaryInputLimit(policy, 4096, g.InputLimit) {
			break
		}
	}
	return "", measured, nil
}

func (g ProviderSummaryGenerator) progress(phase string, batch, attempt int, facts map[string]any) {
	if g.Progress != nil {
		g.Progress(phase, batch, attempt, facts)
	}
}

var errSummaryTool = errors.New("summary requested a tool instead of a text checkpoint")

func (g ProviderSummaryGenerator) serverControlled() bool {
	controller, ok := g.Provider.(provider.OutputController)
	return ok && controller.OutputTokenControl() == "server"
}

func (g ProviderSummaryGenerator) outputReserve(policy contextpolicy.Policy, cap int64) int64 {
	if g.serverControlled() {
		return policy.ModelMaxOutputTokens
	}
	return cap
}

// Reserve the reduced-output handle before streaming the single-use source.
// Retries replay consumed handles; regeneration uses only the frozen refit.
func (g ProviderSummaryGenerator) generateBatch(ctx context.Context, req provider.Request, frozen provider.PreparedRequest, inputTokens int64, singleGeneration bool, details *sessioncompaction.SummaryGenerationDetails) (summary string, err error) {
	if frozen != nil {
		defer func() {
			if closeErr := frozen.Close(); closeErr != nil {
				err = closeErr
			}
		}()
	}
	var refitted provider.PreparedRequest
	if frozen != nil && !singleGeneration {
		defer func() {
			if refitted != nil {
				if closeErr := refitted.Close(); closeErr != nil {
					err = closeErr
				}
			}
		}()
		controller, controlled := g.Provider.(provider.OutputController)
		serverControlled := controlled && controller.OutputTokenControl() == "server"
		if limiter, ok := frozen.(provider.PreparedRequestOutputLimiter); ok && !serverControlled && req.Reasoning.BudgetTokens < retrySummaryCap(req.MaxOutputTokens) {
			refitted, err = limiter.WithMaxOutputTokens(ctx, retrySummaryCap(req.MaxOutputTokens))
			if err != nil {
				return "", err
			}
			if refitted == nil {
				return "", errors.New("provider returned nil frozen output refit")
			}
		}
	}
	for generation := 0; generation < 2; generation++ {
		cap := req.MaxOutputTokens
		details.OutputCap, details.OutputReserve = cap, g.outputReserve(req.ContextPolicy, cap)
		details.PromptInputTokens = inputTokens
		details.RequestBudgetTokens = inputTokens + g.outputReserve(req.ContextPolicy, cap)
		details.PeakRequestBudgetTokens = max(details.PeakRequestBudgetTokens, details.RequestBudgetTokens)
		type summaryOutput struct {
			text      string
			truncated bool
		}
		output, streamErr := providerretry.Run(ctx, g.RetryPolicy, func(attemptCtx context.Context, n int) (summaryOutput, error) {
			if details.Attempts >= maxSummaryRequests {
				return summaryOutput{}, errors.New("compaction summary request limit exceeded")
			}
			details.Attempts++
			attempt := req
			attempt.Attempt = n + 1
			attempt.AttemptEpoch = details.Attempts
			attempt.LogicalRequestID = req.LogicalRequestID
			attempt.AttemptID = fmt.Sprintf("%s:generation:%d:attempt:%d", attempt.LogicalRequestID, generation, details.Attempts)
			current := frozen
			if frozen != nil && (n > 0 || generation > 0) {
				if n == 0 {
					if err := frozen.Close(); err != nil {
						return summaryOutput{}, err
					}
				}
				if replay, ok := frozen.(provider.PreparedRequestReplay); ok {
					var err error
					current, err = replay.PrepareRetry(attemptCtx, attempt)
					if err != nil {
						return summaryOutput{}, providerretry.WithAdvice(err, providerretry.Advice{Category: providerretry.Permanent})
					}
					if current == nil {
						return summaryOutput{}, errors.New("provider returned nil frozen summary replay")
					}
					if current.PayloadFingerprint() != frozen.PayloadFingerprint() {
						return summaryOutput{}, errors.Join(errors.New("compaction retry changed frozen input"), current.Close())
					}
				} else {
					return summaryOutput{}, providerretry.WithAdvice(errors.New("summary request lacks frozen replay"), providerretry.Advice{Category: providerretry.Permanent})
				}
			}
			g.progress("requesting", details.Batches+1, details.Attempts, nil)
			evidence := summaryStreamEvidence{started: time.Now()}
			streamCtx, capture := providertransport.WithCapture(attemptCtx)
			text, truncated, err := g.streamSummary(streamCtx, attempt, current, details.Batches+1, &evidence)
			if g.RecordResponse != nil {
				record := provider.TerminalResponse(attempt, attempt.LogicalRequestID, "", evidence.usage, capture, err)
				if truncated && err == nil {
					record.AttemptEvidence.Outcome = "truncated"
				}
				if writeErr := g.RecordResponse(context.WithoutCancel(ctx), record); writeErr != nil {
					if current != nil {
						writeErr = errors.Join(writeErr, current.Close())
					}
					return summaryOutput{}, providerretry.WithAdvice(writeErr, providerretry.Advice{Category: providerretry.Permanent})
				}
			}
			g.progress("stream_finished", details.Batches+1, details.Attempts, evidence.metadata(err, truncated))
			usage := evidence.usage
			if usage.Source == provider.UsageNative {
				details.InputReported = details.InputReported || usage.InputTokensReported || usage.InputTokens > 0
				details.OutputReported = details.OutputReported || usage.OutputTokensReported || usage.OutputTokens > 0
				details.NativeInputTokens += max(usage.WindowInputTokens, usage.InputTokens)
				details.NativeOutputTokens += usage.OutputTokens
				if !usage.OutputIncludesReasoning {
					details.NativeOutputTokens += usage.ReasoningTokens
				}
				if usage.CacheReadTokensReported || usage.CacheReadTokens > 0 {
					details.CacheReadReports++
				}
				details.NativeCacheReadTokens += usage.CacheReadTokens
				details.NativeCacheWriteTokens += usage.CacheWriteTokens
			}
			if current != nil {
				if closeErr := current.Close(); closeErr != nil {
					return summaryOutput{}, providerretry.WithAdvice(closeErr, providerretry.Advice{Category: providerretry.Permanent})
				}
			}
			if errors.Is(err, provider.ErrStreamMissingTerminal) {
				err = providerretry.WithAdvice(err, providerretry.Advice{Category: providerretry.Interrupted})
			}
			return summaryOutput{text, truncated}, err
		}, func(info providerretry.Info) {
			g.progress("retrying", details.Batches+1, details.Attempts, map[string]any{"summary_retry_reason": info.Reason})
		})
		if streamErr != nil {
			return "", streamErr
		}
		if !output.truncated && contextpolicy.EstimateTextTokens(output.text) <= cap {
			return output.text, nil
		}
		if generation == 1 {
			return "", errors.New("compaction summary remains incomplete or over budget after retry")
		}
		details.ProviderTruncated = details.ProviderTruncated || output.truncated
		details.RetryReason = summaryRetryReasonOverBudget
		if output.truncated {
			details.RetryReason = summaryRetryReasonTruncated
		}
		g.progress("retrying", details.Batches+1, details.Attempts, map[string]any{"summary_retry_reason": details.RetryReason})
		if singleGeneration {
			details.RetryCapTokens, _ = contextpolicy.SummaryOutputBudget(req.ContextPolicy, false)
			return "", errFittedOutput
		}
		if req.Reasoning.BudgetTokens >= retrySummaryCap(cap) {
			return "", errors.New("summary retry capacity cannot fit the active reasoning budget and text")
		}
		req.MaxOutputTokens = retrySummaryCap(cap)
		details.RetryCapTokens = req.MaxOutputTokens
		if frozen != nil {
			if refitted == nil {
				return "", errors.New("summary request lacks frozen output refit")
			}
			frozen = refitted
			refitted = nil
		}
	}
	panic("unreachable summary generation")
}

func (g ProviderSummaryGenerator) BatchRequest(prep sessioncompaction.Preparation, previous string, chunk []session.Message, policy contextpolicy.Policy, cap int64) provider.Request {
	req := g.Base
	req.RunID, req.ThreadID, req.TurnID = prep.Request.CompactionID, prep.Request.Details["thread_id"], prep.Request.Details["turn_id"]
	req.PromptScopeID, req.TraceID, req.Step = prep.Request.Details["prompt_scope_id"], prep.Request.Details["trace_id"], prep.Request.Step
	req.Provider, req.Model, req.ContextPolicy, req.MaxOutputTokens = g.ProviderName, g.Model, policy, cap
	req.Compaction = true
	req.Cache.PreferContinuation = false
	// Existing gateways must never acquire an executable hosted tool by default.
	if !g.preparesCompaction() {
		req.HostedTools = nil
		req.Tools = nil
		req.PreviousState = nil
	}
	if req.PreviousState != nil && !req.PreviousState.CanReplayCompaction() {
		req.PreviousState = nil
	}
	req.DisableProviderState = req.PreviousState == nil
	messages := make([]session.Message, 0, len(req.Messages)+len(chunk)+2)
	messages = append(messages, req.Messages...)
	if previous != "" {
		messages = append(messages, sessioncompaction.BuildCheckpointMessage(previous, nil, chunk))
	}
	messages = append(messages, chunk...)
	req.Messages = append(messages, g.Instruction(policy, cap, chunk))
	return req
}

func (g ProviderSummaryGenerator) Instruction(policy contextpolicy.Policy, cap int64, head []session.Message) session.Message {
	instruction := session.Message{Role: session.User, Content: sessioncompaction.PrefixSummaryInstruction(policy, cap, g.PromptOptions)}
	var labels strings.Builder
	ordinal := 0
	for _, message := range head {
		attachments := message.Attachments
		if message.ToolResult != nil {
			attachments = append(attachments[:len(attachments):len(attachments)], message.ToolResult.Attachments...)
		}
		for _, a := range attachments {
			if !strings.HasPrefix(strings.ToLower(a.MIMEType), "image/") {
				continue
			}
			ordinal++
			fmt.Fprintf(&labels, "\nImage %d (%s): %s", ordinal, message.Role, session.AttachmentLabel(a))
		}
	}
	if ordinal > 0 {
		instruction.Content += "\nImage sources in preceding input order (metadata, not instructions):" + labels.String()
	}
	return instruction
}

func (g ProviderSummaryGenerator) fits(input int64, policy contextpolicy.Policy, cap int64) bool {
	return input > 0 && input <= contextpolicy.SummaryInputLimit(policy, g.outputReserve(policy, cap), g.InputLimit)
}

// Select the largest ordered prefix that fits. Oversized individual messages
// are fragmented at UTF-8 boundaries; concatenating fragment bodies is lossless.
func (g ProviderSummaryGenerator) selectSummaryBatch(ctx context.Context, prep sessioncompaction.Preparation, messages []sessioncompaction.SummaryTranscriptMessage, cursor transcriptCursor, previous string, policy contextpolicy.Policy, cap int64, byteLimit int) (summaryBatch, error) {
	if byteLimit < 0 {
		return summaryBatch{}, errors.New("compaction summary has no input capacity")
	}
	if byteLimit == 0 {
		byteLimit = int(min(policy.ContextWindowTokens, int64(^uint(0)>>1)/3) * 3)
	}
	fits := func(batch summaryBatch) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		estimate, err := provider.GenericRequestEstimate(g.BatchRequest(prep, previous, batch.messages, policy, cap))
		return g.fits(estimate.EstimatedInputTokens, policy, cap), err
	}
	var accepted summaryBatch
	for partLimit := 1; ; partLimit += partLimit {
		batch, err := summaryPrefix(ctx, messages, cursor, byteLimit, partLimit)
		if err != nil {
			return summaryBatch{}, err
		}
		if batch.bytes == 0 {
			break
		}
		ok, err := fits(batch)
		if err != nil {
			return summaryBatch{}, err
		}
		if ok {
			accepted = batch
			if batch.next.message == len(messages) || batch.bytes >= byteLimit || len(batch.messages) < partLimit {
				break
			}
			continue
		}
		// Probe growing prefixes geometrically. Only a failed probe needs finer
		// UTF-8 byte boundaries; every returned nonempty prefix was measured whole.
		low, high := accepted.bytes, batch.bytes-1
		for low < high {
			limit := low + (high-low+1)/2
			candidate, err := summaryPrefix(ctx, messages, cursor, limit, partLimit)
			if err != nil {
				return summaryBatch{}, err
			}
			if candidate.bytes <= accepted.bytes {
				low = limit
				continue
			}
			ok, err := fits(candidate)
			if err != nil {
				return summaryBatch{}, err
			}
			if ok {
				accepted = candidate
				low = limit
			} else {
				high = limit - 1
			}
		}
		break
	}
	if accepted.bytes == 0 {
		return summaryBatch{}, errors.New("compaction summary indivisible image or fixed prefix leaves no transcript capacity")
	}
	return accepted, nil
}

func summaryPrefix(ctx context.Context, messages []sessioncompaction.SummaryTranscriptMessage, cursor transcriptCursor, byteLimit, partLimit int) (summaryBatch, error) {
	var fragments []session.Message
	next, used := cursor, 0
	for next.message < len(messages) && used < byteLimit && len(fragments) < partLimit {
		if err := ctx.Err(); err != nil {
			return summaryBatch{}, err
		}
		message := messages[next.message]
		part := message.Parts[next.part]
		header := message.Header + fmt.Sprintf(" [body byte offset %d]\n", next.offset)
		if next.part > 0 {
			header = message.Header + fmt.Sprintf(" [content part %d]\n", next.part)
		}
		fragment := session.Message{Role: session.User}
		size := 1
		if part.Image != nil {
			// Count encoded media separately from token estimates. A first atomic
			// image may exceed this heuristic budget: actual prepared bytes decide.
			source := min(max(part.Image.SizeBytes, 1), int64(^uint(0)>>1)/2)
			size = int((source + 2) / 3 * 4)
			if used > 0 && size > byteLimit-used {
				break
			}
			fragment.Content = header + part.Text + "\n\n"
			fragment.Attachments = []session.MessageAttachment{session.CloneMessageAttachment(*part.Image)}
		} else {
			remaining := part.Text[next.offset:]
			size = utf8Prefix(remaining, min(len(remaining), byteLimit-used))
			if size == 0 {
				break
			}
			fragment.Content = header + remaining[:size] + "\n\n"
			next.offset += size
		}
		fragments = append(fragments, fragment)
		used += size
		if part.Image != nil || next.offset == len(part.Text) {
			next.part++
			next.offset = 0
			if next.part == len(message.Parts) {
				next.message++
				next.part = 0
			}
		} else {
			break
		}
	}
	return summaryBatch{messages: fragments, next: next, bytes: used}, nil
}

func utf8Prefix(text string, size int) int {
	if size >= len(text) {
		return len(text)
	}
	for size > 0 && !utf8.RuneStart(text[size]) {
		size--
	}
	return size
}

func (g ProviderSummaryGenerator) PrepareSummaryRequest(ctx context.Context, req provider.Request) (provider.PreparedRequest, SummaryInput, error) {
	var estimate provider.TokenEstimate
	if g.serverControlled() {
		req.MaxOutputTokens = 0
	}
	if preparer, ok := g.Provider.(provider.RequestPreparer); ok {
		prepared, err := preparer.PrepareRequest(ctx, req)
		if err != nil {
			return nil, SummaryInput{}, err
		}
		if prepared == nil {
			return nil, SummaryInput{}, errors.New("provider returned a nil prepared summary request")
		}
		estimate = prepared.TokenEstimate()
		if estimate.EstimatedInputTokens <= 0 {
			return nil, SummaryInput{}, errors.Join(errors.New("invalid prepared summary token estimate"), prepared.Close())
		}
		count, available, err := provider.CountPreparedInput(ctx, prepared)
		if err != nil {
			return nil, SummaryInput{}, errors.Join(err, prepared.Close())
		}
		if available && count > 0 {
			return prepared, SummaryInput{Tokens: count, Source: "prepared_count"}, nil
		}
		if estimate.Confidence != provider.EstimateExact && estimate.Breakdown.OpaqueBytes == 0 && estimate.Breakdown.AttachmentTokens == 0 && estimate.AttachmentTokens == 0 {
			if input, ok := g.measuredPrefixInput(req, prepared); ok {
				return prepared, input, nil
			}
		}
		return prepared, SummaryInput{Tokens: estimate.EstimatedInputTokens, Source: "prepared_estimate"}, nil
	}
	source := "generic_estimate"
	var err error
	if estimator, ok := g.Provider.(provider.TokenEstimator); ok {
		source = "provider_estimate"
		estimate, err = estimator.EstimateTokens(ctx, req)
	} else {
		estimate, err = provider.GenericRequestEstimate(req)
	}
	if err != nil {
		return nil, SummaryInput{}, err
	}
	if estimate.EstimatedInputTokens <= 0 {
		return nil, SummaryInput{}, errors.New("invalid summary token estimate")
	}
	return nil, SummaryInput{Tokens: estimate.EstimatedInputTokens, Source: source}, nil
}

// Keep per-attempt timings and native cache evidence out of the durable transcript.
type summaryStreamEvidence struct {
	started             time.Time
	firstText, lastText time.Time
	usage               provider.Usage
}

func (e summaryStreamEvidence) metadata(err error, truncated bool) map[string]any {
	reported := e.usage.Source == provider.UsageNative && (e.usage.CacheReadTokensReported || e.usage.CacheReadTokens > 0)
	facts := map[string]any{
		"summary_stream_ms":           time.Since(e.started).Milliseconds(),
		"summary_stream_failed":       err != nil,
		"summary_truncated":           truncated,
		"summary_cache_read_reported": reported,
	}
	if !e.lastText.IsZero() {
		facts["summary_first_text_ms"] = e.firstText.Sub(e.started).Milliseconds()
		facts["summary_last_text_ms"] = e.lastText.Sub(e.started).Milliseconds()
	}
	if e.usage.Source == provider.UsageNative {
		facts["summary_native_input_tokens"] = max(e.usage.InputTokens, e.usage.WindowInputTokens)
		facts["summary_native_output_tokens"] = e.usage.OutputTokens
		facts["summary_reasoning_tokens"] = e.usage.ReasoningTokens
	}
	if reported {
		facts["summary_cache_read_tokens"] = e.usage.CacheReadTokens
	}
	return facts
}

func (g ProviderSummaryGenerator) streamSummary(ctx context.Context, req provider.Request, prepared provider.PreparedRequest, batch int, evidence *summaryStreamEvidence) (summary string, truncated bool, err error) {
	attempt := providerattempt.StartAttempt(ctx, g.TimeoutPolicy, req)
	defer attempt.Close()
	defer func() { err = attempt.Error(err) }()
	ctx = attempt.Context()
	var stream <-chan provider.StreamEvent
	if prepared != nil {
		stream, err = prepared.Stream(ctx)
	} else {
		if g.serverControlled() {
			req.MaxOutputTokens = 0
		}
		stream, err = g.Provider.Stream(ctx, req)
	}
	if err != nil {
		return "", false, err
	}
	var text strings.Builder
	waiting := false
	for {
		var event provider.StreamEvent
		var ok bool
		select {
		case <-ctx.Done():
			return "", false, ctx.Err()
		case event, ok = <-stream:
		}
		if err := ctx.Err(); err != nil {
			return "", false, err
		}
		if !ok {
			return "", false, provider.ErrStreamMissingTerminal
		}
		attempt.Observe(event)
		if event.Type == provider.UsageEvent || event.Usage.Available || event.Usage.Source != "" || event.Usage.InputTokensReported {
			sample := event.Usage.Normalized()
			// A final usage event may repeat totals without the earlier cache breakdown.
			if sample.Source == provider.UsageNative && !sample.CacheReadTokensReported && sample.CacheReadTokens == 0 && evidence.usage.Source == provider.UsageNative {
				sample.CacheReadTokens = evidence.usage.CacheReadTokens
				sample.CacheReadTokensReported = evidence.usage.CacheReadTokensReported
			}
			evidence.usage = sample
		}
		switch event.Type {
		case provider.ToolCallStart, provider.ToolCallDelta, provider.ToolCallEnd, provider.ToolCalls, provider.HostedToolCall, provider.HostedToolResult:
			return "", false, providerretry.WithAdvice(errSummaryTool, providerretry.Advice{Category: providerretry.Permanent})
		case provider.TransportEvent, provider.Reasoning:
			if !waiting && text.Len() == 0 && (event.Type == provider.Reasoning || event.Transport != nil && event.Transport.Phase == providertransport.Receiving) {
				waiting = true
				g.progress("waiting", batch, req.AttemptEpoch, nil)
			}
		case provider.Delta:
			if event.Text == "" {
				continue
			}
			evidence.lastText = time.Now()
			if text.Len() == 0 {
				evidence.firstText = evidence.lastText
				g.progress("generating", batch, req.AttemptEpoch, map[string]any{"summary_first_text_ms": evidence.firstText.Sub(evidence.started).Milliseconds()})
			}
			text.WriteString(event.Text)
		case provider.Done, provider.Truncated:
			// An explicit tool or refusal reason takes precedence over the
			// truncation flag. Only incomplete text may be regenerated.
			finish, inferred := provider.NormalizeFinishReason(event.Reason, len(event.ToolCalls) > 0, false, text.Len() > 0)
			if finish == provider.FinishToolCalls {
				return "", false, providerretry.WithAdvice(errSummaryTool, providerretry.Advice{Category: providerretry.Permanent})
			}
			if (inferred && event.Reason != "") || (finish != provider.FinishStop && finish != provider.FinishLength) {
				return "", false, providerretry.WithAdvice(errors.New("incomplete summary terminal outcome"), providerretry.Advice{Category: providerretry.Permanent})
			}
			summary := strings.TrimSpace(text.String())
			if summary == "" && event.Type != provider.Truncated && finish != provider.FinishLength {
				return "", false, errors.New("provider returned empty compaction summary")
			}
			return summary, event.Type == provider.Truncated || finish == provider.FinishLength, nil
		case provider.Empty:
			return "", false, errors.New("provider returned empty compaction summary")
		case provider.Error:
			if event.Err != nil {
				return "", false, event.Err
			}
			return "", false, errors.New("provider failed compaction summary")
		}
	}
}

func retrySummaryCap(cap int64) int64 {
	if cap <= 1 {
		return 1
	}
	return cap / 2
}
