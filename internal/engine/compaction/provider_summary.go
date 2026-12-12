package compaction

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/providerattempt"
	"github.com/floegence/floret/v7/internal/providerretry"
	"github.com/floegence/floret/v7/internal/requestmeasure"
	"github.com/floegence/floret/v7/internal/session"
	sessioncompaction "github.com/floegence/floret/v7/internal/session/compaction"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
)

const (
	summaryRetryReasonOverBudget = "over_budget"
	summaryRetryReasonTruncated  = "provider_truncated"
	maxSummaryRequests           = 128
)

type ProviderSummaryGenerator struct {
	InputLimit    int64
	RouteWindow   int64
	Prefix        func(context.Context, int, provider.Request) (provider.Request, requestmeasure.Prefix, string, error)
	TimeoutPolicy providerattempt.RequestTimeoutPolicy
	RetryPolicy   providerretry.Policy
	Provider      provider.Provider
	ProviderName  string
	Model         string
	Reasoning     provider.ReasoningCapability
	Policy        contextpolicy.Policy
	PromptOptions sessioncompaction.PromptOptions
}

// Only this cursor and the latest candidate summary advance during generation.
// Nothing is installed until the entire transcript has been consumed.
type transcriptCursor struct{ message, part, offset int }

type summaryBatch struct {
	messages []session.Message
	next     transcriptCursor
	bytes    int
}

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
	if reserve <= 0 {
		return "", details, errors.New("server-managed summary output has no known upper bound")
	}
	details.RouteWindow, details.OutputReserve = policy.ContextWindowTokens, reserve
	details.OutputControl = "unknown"
	if controller, ok := g.Provider.(provider.OutputController); ok {
		details.OutputControl = controller.OutputTokenControl()
	}
	details.RequestShape = "isolated"
	if g.Prefix != nil {
		summary, reason, err := g.sharedSummary(ctx, prep, policy, cap, &details)
		if err != nil {
			return "", details, err
		}
		if reason == "" {
			details.RequestShape = "shared_prefix"
			details.Batches++
			return summary, details, nil
		}
		details.IsolationReason = reason
	}
	messages := sessioncompaction.SummaryTranscriptMessages(prep.CompactedHead)
	previous := prep.Request.PreviousSummary
	cursor := transcriptCursor{}
	for cursor.message < len(messages) {
		batch, err := g.selectSummaryBatch(ctx, prep, messages, cursor, previous, policy, cap, 0)
		if err != nil {
			return "", details, err
		}
		for {
			req := g.summaryRequest(prep, previous, batch.messages, policy, cap)
			req.LogicalRequestID = fmt.Sprintf("%s:batch:%d", req.RunID, details.Batches)
			req.Attempt = 1
			req.AttemptEpoch = details.Attempts + 1
			req.AttemptID = fmt.Sprintf("%s:generation:0:attempt:%d", req.LogicalRequestID, req.AttemptEpoch)
			preparationCtx, release := context.WithCancel(ctx)
			prepared, inputTokens, err := g.prepareSummaryRequest(preparationCtx, req)
			if err != nil && !provider.IsCapacityOverflow(err) {
				release()
				return "", details, err
			}
			capacityErr := err
			if err != nil {
				details.OverflowRetries++
			} else if !g.fits(inputTokens, policy, cap) {
				release()
				if prepared != nil {
					if err := prepared.Close(); err != nil {
						return "", details, err
					}
				}
			} else {
				summary, err := g.generateBatch(preparationCtx, req, prepared, inputTokens, &details)
				release()
				if err == nil {
					previous = summary
					cursor = batch.next
					details.Batches++
					break
				}
				if !provider.IsCapacityOverflow(err) {
					return "", details, err
				}
				details.OverflowRetries++
				capacityErr = err
			}
			release()
			if batch.bytes <= 1 {
				return "", details, errors.Join(capacityErr, errors.New("compaction summary indivisible image or fixed prefix exceeds provider capacity"))
			}
			smaller, selectErr := g.selectSummaryBatch(ctx, prep, messages, cursor, previous, policy, cap, batch.bytes/2)
			if selectErr != nil {
				return "", details, errors.Join(capacityErr, selectErr)
			}
			if smaller.next == batch.next {
				return "", details, errors.Join(capacityErr, errors.New("compaction summary indivisible image or fixed prefix exceeds provider capacity"))
			}
			batch = smaller
		}
	}
	if strings.TrimSpace(previous) == "" {
		return "", details, errors.New("provider returned empty compaction summary")
	}
	return previous, details, nil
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

func (g ProviderSummaryGenerator) sharedSummary(ctx context.Context, prep sessioncompaction.Preparation, policy contextpolicy.Policy, cap int64, details *sessioncompaction.SummaryGenerationDetails) (string, string, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	req := g.summaryRequest(prep, "", nil, policy, cap)
	req.Messages = []session.Message{{Role: session.User, Content: sessioncompaction.PrefixSummaryInstruction(policy, cap, g.PromptOptions)}}
	req.LogicalRequestID = req.RunID + ":prefix"
	req.Attempt, req.AttemptEpoch, req.AttemptID = 1, 1, req.LogicalRequestID+":generation:0:attempt:1"
	req, prefix, reason, err := g.Prefix(ctx, prep.PrefixMessageCount, req)
	if provider.IsCapacityOverflow(err) {
		return "", "prefix_capacity", nil
	}
	if err != nil || reason != "" {
		return "", reason, err
	}
	frozen, input, err := g.prepareSummaryRequest(ctx, req)
	if provider.IsCapacityOverflow(err) {
		return "", "summary_capacity", nil
	}
	if err != nil {
		return "", "", err
	}
	if frozen == nil {
		return "", "no_frozen_request", nil
	}
	measured, ok := frozen.(requestmeasure.Prepared)
	if !ok || !prefix.Valid() || measured.InputMeasurementPrefix().ItemCount != prefix.ItemCount+1 {
		return "", "summary_wire_changed", frozen.Close()
	}
	if _, ok := measured.MeasurementSuffix(prefix); !ok {
		return "", "summary_wire_changed", frozen.Close()
	}
	if !g.fits(input, policy, cap) {
		return "", "summary_capacity", frozen.Close()
	}
	text, err := g.generateBatch(ctx, req, frozen, input, details)
	if errors.Is(err, errSummaryTool) {
		return "", "summary_tool_call", nil
	}
	if provider.IsCapacityOverflow(err) {
		details.OverflowRetries++
		return "", "provider_capacity", nil
	}
	return text, "", err
}

// Reserve the reduced-output handle before streaming the single-use source.
// Retries replay consumed handles; regeneration uses only the frozen refit.
func (g ProviderSummaryGenerator) generateBatch(ctx context.Context, req provider.Request, frozen provider.PreparedRequest, inputTokens int64, details *sessioncompaction.SummaryGenerationDetails) (summary string, err error) {
	if frozen != nil {
		defer func() {
			if closeErr := frozen.Close(); closeErr != nil {
				err = closeErr
			}
		}()
	}
	var refitted provider.PreparedRequest
	if frozen != nil {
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
			var usage provider.Usage
			text, truncated, err := g.streamSummary(attemptCtx, attempt, current, &usage)
			if usage.Source == provider.UsageNative {
				details.InputReported = details.InputReported || usage.InputTokensReported || usage.InputTokens > 0
				details.OutputReported = details.OutputReported || usage.OutputTokensReported || usage.OutputTokens > 0
				details.NativeInputTokens += max(usage.WindowInputTokens, usage.InputTokens)
				details.NativeOutputTokens += usage.OutputTokens
				if !usage.OutputIncludesReasoning {
					details.NativeOutputTokens += usage.ReasoningTokens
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
		}, nil)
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

func (g ProviderSummaryGenerator) summaryRequest(prep sessioncompaction.Preparation, previous string, fragments []session.Message, policy contextpolicy.Policy, cap int64) provider.Request {
	messages := []session.Message{
		{Role: session.System, Content: sessioncompaction.SummaryWriterSystemPromptWithOptions(g.PromptOptions)},
		{Role: session.User, Content: sessioncompaction.SummaryPromptWithTranscript(previous, "", policy, cap, g.PromptOptions)},
	}
	for len(fragments) > 0 {
		last := &messages[len(messages)-1]
		if len(last.Attachments) != 0 || len(fragments[0].Attachments) != 0 {
			messages = append(messages, session.CloneMessage(fragments[0]))
			fragments = fragments[1:]
			continue
		}
		var text strings.Builder
		text.WriteString(last.Content)
		for len(fragments) > 0 && len(fragments[0].Attachments) == 0 {
			text.WriteString(fragments[0].Content)
			fragments = fragments[1:]
		}
		last.Content = text.String()
	}
	return provider.Request{
		RunID: prep.Request.CompactionID, ThreadID: prep.Request.Details["thread_id"], TurnID: prep.Request.Details["turn_id"],
		PromptScopeID: prep.Request.Details["prompt_scope_id"], TraceID: prep.Request.Details["run_id"], Step: prep.Request.Step,
		Provider: g.ProviderName, Model: g.Model, ContextPolicy: policy, MaxOutputTokens: cap, DisableProviderState: true,
		Reasoning: provider.ShortRequestReasoningSelection(g.Reasoning), Messages: messages,
	}
}

func summaryRequestFits(input int64, policy contextpolicy.Policy, cap int64) bool {
	margin := contextpolicy.SafetyMargin(policy.ContextWindowTokens)
	return input >= 0 && cap < policy.ContextWindowTokens && input <= policy.ContextWindowTokens-cap-margin
}

func (g ProviderSummaryGenerator) fits(input int64, policy contextpolicy.Policy, cap int64) bool {
	return (g.InputLimit <= 0 || input <= g.InputLimit) && summaryRequestFits(input, policy, g.outputReserve(policy, cap))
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
		estimate, err := provider.GenericRequestEstimate(g.summaryRequest(prep, previous, batch.messages, policy, cap))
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

func (g ProviderSummaryGenerator) prepareSummaryRequest(ctx context.Context, req provider.Request) (provider.PreparedRequest, int64, error) {
	var estimate provider.TokenEstimate
	if g.serverControlled() {
		req.MaxOutputTokens = 0
	}
	if preparer, ok := g.Provider.(provider.RequestPreparer); ok {
		prepared, err := preparer.PrepareRequest(ctx, req)
		if err != nil {
			return nil, 0, err
		}
		if prepared == nil {
			return nil, 0, errors.New("provider returned a nil prepared summary request")
		}
		estimate = prepared.TokenEstimate()
		if estimate.EstimatedInputTokens <= 0 {
			return nil, 0, errors.Join(errors.New("invalid prepared summary token estimate"), prepared.Close())
		}
		if counter, ok := prepared.(interface {
			CountPreparedInput(context.Context) (int64, bool)
		}); ok {
			check, stop := context.WithTimeout(ctx, 5*time.Second)
			count, available := counter.CountPreparedInput(check)
			stop()
			if err := ctx.Err(); err != nil {
				return nil, 0, errors.Join(err, prepared.Close())
			}
			if available && count > 0 {
				return prepared, count, nil
			}
		}
		return prepared, estimate.EstimatedInputTokens, nil
	}
	var err error
	if estimator, ok := g.Provider.(provider.TokenEstimator); ok {
		estimate, err = estimator.EstimateTokens(ctx, req)
	} else {
		estimate, err = provider.GenericRequestEstimate(req)
	}
	if err != nil {
		return nil, 0, err
	}
	if estimate.EstimatedInputTokens <= 0 {
		return nil, 0, errors.New("invalid summary token estimate")
	}
	return nil, estimate.EstimatedInputTokens, nil
}

func (g ProviderSummaryGenerator) streamSummary(ctx context.Context, req provider.Request, prepared provider.PreparedRequest, usage ...*provider.Usage) (summary string, truncated bool, err error) {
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
		if len(usage) != 0 && (event.Type == provider.UsageEvent || event.Usage.Available || event.Usage.Source != "" || event.Usage.InputTokensReported) {
			*usage[0] = event.Usage.Normalized()
		}
		switch event.Type {
		case provider.ToolCallStart, provider.ToolCallDelta, provider.ToolCallEnd, provider.ToolCalls, provider.HostedToolCall, provider.HostedToolResult:
			return "", false, providerretry.WithAdvice(errSummaryTool, providerretry.Advice{Category: providerretry.Permanent})
		case provider.Delta:
			text.WriteString(event.Text)
		case provider.Done, provider.Truncated:
			finish, _ := provider.NormalizeFinishReason(event.Reason, len(event.ToolCalls) > 0, event.Type == provider.Truncated, text.Len() > 0)
			if finish == provider.FinishToolCalls {
				return "", false, errSummaryTool
			}
			if finish != provider.FinishStop && finish != provider.FinishLength {
				return "", false, errors.New("incomplete summary terminal outcome")
			}
			summary := strings.TrimSpace(text.String())
			if summary == "" {
				return "", false, errors.New("provider returned empty compaction summary")
			}
			return summary, finish == provider.FinishLength, nil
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
