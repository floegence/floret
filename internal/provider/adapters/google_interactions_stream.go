package adapters

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/provider/catalog"
	"github.com/floegence/floret/v7/internal/providerretry"
	"github.com/floegence/floret/v7/internal/providertransport"
)

type googleInteractionsResponse struct {
	ID     string            `json:"id"`
	Status string            `json:"status"`
	Steps  []json.RawMessage `json:"steps"`
	Usage  *googleUsage      `json:"usage,omitempty"`
	Errors []json.RawMessage `json:"errors,omitempty"`
}

type googleUsage struct {
	InputTokens       *int64 `json:"total_input_tokens,omitempty"`
	OutputTokens      *int64 `json:"total_output_tokens,omitempty"`
	ThoughtTokens     *int64 `json:"total_thought_tokens,omitempty"`
	TotalTokens       *int64 `json:"total_tokens,omitempty"`
	CachedInputTokens *int64 `json:"total_cached_tokens,omitempty"`
}

type googleStreamEvent struct {
	EventType   string                      `json:"event_type"`
	Index       int                         `json:"index"`
	Step        json.RawMessage             `json:"step,omitempty"`
	Delta       json.RawMessage             `json:"delta,omitempty"`
	Status      string                      `json:"status,omitempty"`
	Interaction *googleInteractionsResponse `json:"interaction,omitempty"`
	Error       json.RawMessage             `json:"error,omitempty"`
}

type googleCallStream struct {
	ID      string
	Name    string
	Args    strings.Builder
	Initial map[string]any
	Started bool
	Ended   bool
}

type googleStepStream struct {
	Type      string
	Text      strings.Builder
	Reasoning strings.Builder
	Signature string
	Call      *googleCallStream
	Started   bool
	Ended     bool
}

type googleStreamOutput struct {
	responseID string
	steps      map[int]*googleStepStream
}

func (p GoogleInteractionsProvider) streamGoogleInteractions(ctx context.Context, prepared *googlePrepared) (<-chan provider.StreamEvent, error) {
	client := p.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, p.Endpoint, bytes.NewReader(prepared.body))
	if err != nil {
		return nil, err
	}
	request.Header.Set("x-goog-api-key", p.APIKey)
	request.Header.Set("content-type", "application/json")
	request.Header.Set("accept", "text/event-stream")
	providertransport.Report(ctx, providertransport.HTTPSSE, false, int64(len(prepared.body)))
	response, err := client.Do(request)
	if err != nil {
		return nil, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		defer response.Body.Close()
		raw, readErr := io.ReadAll(io.LimitReader(response.Body, (8<<20)+1))
		if response.StatusCode == http.StatusRequestEntityTooLarge || response.StatusCode == http.StatusBadRequest && looksLikeContextOverflow(raw) {
			return nil, errors.Join(provider.ErrContextOverflow, protocolFailure("google-interactions", response.StatusCode, response.Header, raw, time.Now(), readErr))
		}
		return nil, protocolFailure("google-interactions", response.StatusCode, response.Header, raw, time.Now(), readErr)
	}
	stream := make(chan provider.StreamEvent)
	go func() {
		defer close(stream)
		defer response.Body.Close()
		emit := func(event provider.StreamEvent) bool {
			select {
			case stream <- event:
				return true
			case <-ctx.Done():
				return false
			}
		}
		if !emit(provider.StreamEvent{Type: provider.TransportEvent, Transport: &providertransport.Observation{Transport: providertransport.HTTPSSE, Phase: providertransport.Receiving}}) {
			return
		}
		var result googleInteractionsResponse
		var output googleStreamOutput
		var streamErr error
		if strings.Contains(response.Header.Get("Content-Type"), "text/event-stream") {
			result, output, streamErr = readGoogleInteractionsSSE(response.Body, emit)
		} else {
			raw, readErr := io.ReadAll(io.LimitReader(response.Body, (8<<20)+1))
			if len(raw) > 8<<20 {
				streamErr = errors.New("Google Interactions response exceeds limit")
			} else if readErr != nil {
				streamErr = readErr
			} else if err := json.Unmarshal(raw, &result); err != nil {
				streamErr = fmt.Errorf("decode Google Interactions response: %w", err)
			}
		}
		if ctx.Err() != nil {
			return
		}
		if streamErr != nil {
			if errors.Is(streamErr, provider.ErrStreamMissingTerminal) {
				streamErr = providerretry.WithAdvice(streamErr, providerretry.Advice{Category: providerretry.Interrupted})
			}
			_ = emit(provider.StreamEvent{Type: provider.Error, Err: streamErr, Reason: streamErr.Error()})
			return
		}
		usage := normalizeGoogleUsage(result.Usage, p.CostModel)
		if usage.Available && !emit(provider.StreamEvent{Type: provider.UsageEvent, Usage: usage}) {
			return
		}
		if result.Status == "incomplete" {
			if len(result.Steps) > 0 {
				if err := emitGoogleResponseOutput(result.Steps, output, emit); err != nil {
					_ = emit(provider.StreamEvent{Type: provider.Error, Err: err, Reason: err.Error()})
					return
				}
			}
			if err := endGoogleStreamCalls(output, emit); err != nil {
				_ = emit(provider.StreamEvent{Type: provider.Error, Err: err, Reason: err.Error()})
				return
			}
			_ = emit(provider.StreamEvent{Type: provider.Truncated, Reason: result.Status, ResponseID: result.ID})
			return
		}
		if err := emitGoogleResponseOutput(result.Steps, output, emit); err != nil {
			_ = emit(provider.StreamEvent{Type: provider.Error, Err: err, Reason: err.Error()})
			return
		}
		calls, err := googleToolCalls(result.Steps, output, emit)
		if err != nil {
			_ = emit(provider.StreamEvent{Type: provider.Error, Err: err, Reason: err.Error()})
			return
		}
		if !googleSuccessfulStatus(result.Status, len(calls)) {
			err := fmt.Errorf("Google Interactions completed with unsupported status %q", result.Status)
			_ = emit(provider.StreamEvent{Type: provider.Error, Err: err, Reason: err.Error()})
			return
		}
		state, err := (*provider.State)(nil), error(nil)
		if prepared.stateAllowed {
			state, err = commitGoogleHistory(prepared.history, prepared.stateIdentity, googleReplaySteps(result.Steps))
		}
		if err != nil {
			_ = emit(provider.StreamEvent{Type: provider.Error, Err: err, Reason: err.Error()})
			return
		}
		if len(calls) > 0 {
			if !emit(provider.StreamEvent{Type: provider.ToolCalls, ToolCalls: calls}) {
				return
			}
		}
		if !emit(provider.StreamEvent{Type: provider.TransportEvent, Transport: &providertransport.Observation{Transport: providertransport.HTTPSSE, Phase: providertransport.Completed}}) {
			return
		}
		if len(calls) > 0 {
			_ = emit(provider.StreamEvent{Type: provider.Done, Reason: "tool_calls", ResponseID: result.ID, ResponseState: state})
			return
		}
		if len(googleReplaySteps(result.Steps)) == 0 {
			_ = emit(provider.StreamEvent{Type: provider.Empty, ResponseID: result.ID})
			return
		}
		_ = emit(provider.StreamEvent{Type: provider.Done, Reason: "stop", ResponseID: result.ID, ResponseState: state})
	}()
	return stream, nil
}

func readGoogleInteractionsSSE(reader io.Reader, emit func(provider.StreamEvent) bool) (googleInteractionsResponse, googleStreamOutput, error) {
	reader = io.LimitReader(reader, (32<<20)+1)
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64<<10), 8<<20)
	result := googleInteractionsResponse{}
	output := googleStreamOutput{steps: map[int]*googleStepStream{}}
	var data strings.Builder
	total := 0
	terminal := false
	cancelled := false
	process := func(raw string) error {
		if raw == "[DONE]" {
			return nil
		}
		total += len(raw)
		if total > 32<<20 {
			return errors.New("Google Interactions stream exceeds limit")
		}
		if terminal {
			return errors.New("Google Interactions event after terminal")
		}
		var event googleStreamEvent
		if err := json.Unmarshal([]byte(raw), &event); err != nil {
			return fmt.Errorf("decode Google Interactions stream event: %w", err)
		}
		switch event.EventType {
		case "interaction.created":
			if event.Interaction != nil {
				output.responseID = event.Interaction.ID
			}
		case "step.start":
			if err := startGoogleStep(event.Index, event.Step, &output, emit); err != nil {
				return err
			}
		case "step.delta":
			if err := applyGoogleStepDelta(event.Index, event.Delta, &output, emit); err != nil {
				return err
			}
		case "step.stop":
			step := output.steps[event.Index]
			if step == nil || !step.Started || step.Ended {
				return errors.New("Google Interactions stopped an unknown or completed output step")
			}
			if call := step.Call; call != nil && call.Started && !call.Ended && (call.Initial != nil || call.Args.Len() > 0) {
				if !emit(provider.StreamEvent{Type: provider.ToolCallEnd, ToolCallStream: provider.ToolCallStream{ID: call.ID, Name: call.Name}}) {
					cancelled = true
				}
				call.Ended = true
			}
			step.Ended = true
		case "interaction.status_update":
			if event.Status != "" {
				result.Status = event.Status
			} else if event.Interaction != nil && event.Interaction.Status != "" {
				result.Status = event.Interaction.Status
			}
		case "interaction.completed":
			if event.Interaction == nil {
				return errors.New("Google Interactions completion omitted interaction")
			}
			result = *event.Interaction
			output.responseID = result.ID
			terminal = true
		case "error":
			return googleInteractionStreamError(event.Error)
		case "":
			return errors.New("Google Interactions stream event omitted event_type")
		default:
			return fmt.Errorf("unsupported Google Interactions event type %q", event.EventType)
		}
		return nil
	}
	var processErr error
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			if data.Len() > 0 {
				processErr = process(strings.TrimSpace(data.String()))
				data.Reset()
				if processErr != nil || cancelled {
					break
				}
			}
			continue
		}
		if strings.HasPrefix(line, ":") || !strings.HasPrefix(line, "data:") {
			continue
		}
		if data.Len() > 0 {
			data.WriteByte('\n')
		}
		data.WriteString(strings.TrimSpace(strings.TrimPrefix(line, "data:")))
	}
	if processErr == nil && data.Len() > 0 && !cancelled {
		processErr = process(strings.TrimSpace(data.String()))
	}
	if cancelled {
		return result, output, context.Canceled
	}
	if processErr != nil {
		return result, output, processErr
	}
	if err := scanner.Err(); err != nil {
		return result, output, err
	}
	if !terminal {
		return result, output, provider.ErrStreamMissingTerminal
	}
	if len(result.Steps) == 0 && result.Status != "incomplete" {
		steps, err := googleAssembledSteps(output)
		if err != nil {
			return result, output, err
		}
		result.Steps = steps
	} else if len(result.Steps) > 0 {
		if err := verifyGoogleStreamSteps(result.Steps, output); err != nil {
			return result, output, err
		}
	}
	return result, output, nil
}

func startGoogleStep(index int, raw json.RawMessage, output *googleStreamOutput, emit func(provider.StreamEvent) bool) error {
	var step struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &step); err != nil {
		return fmt.Errorf("decode Google Interactions step start: %w", err)
	}
	if step.Type != "model_output" && step.Type != "thought" && step.Type != "function_call" {
		return fmt.Errorf("unsupported Google Interactions output step %q", step.Type)
	}
	if output.steps[index] != nil {
		return errors.New("duplicate Google Interactions output step start")
	}
	state := &googleStepStream{Type: step.Type, Started: true}
	switch step.Type {
	case "model_output":
		var value googleModelOutputStep
		if err := decodeGoogleJSON(raw, &value); err != nil {
			return fmt.Errorf("decode Google Interactions model output start: %w", err)
		}
		if hasGoogleProviderError(value.Error) {
			return errors.New("Google Interactions model output step reported an error")
		}
		for _, content := range value.Content {
			if content.Type != "text" {
				return fmt.Errorf("unsupported Google Interactions output content %q", content.Type)
			}
			state.Text.WriteString(content.Text)
			if content.Text != "" && !emit(provider.StreamEvent{Type: provider.Delta, Text: content.Text}) {
				return context.Canceled
			}
		}
	case "thought":
		var value googleThoughtStep
		if err := decodeGoogleJSON(raw, &value); err != nil {
			return fmt.Errorf("decode Google Interactions thought start: %w", err)
		}
		state.Signature = value.Signature
		for _, content := range value.Summary {
			if content.Type != "text" {
				return fmt.Errorf("unsupported Google Interactions thought summary %q", content.Type)
			}
			state.Reasoning.WriteString(content.Text)
			if content.Text != "" && !emit(provider.StreamEvent{Type: provider.Reasoning, Text: content.Text}) {
				return context.Canceled
			}
		}
	case "function_call":
		var call googleFunctionCallStep
		if err := decodeGoogleJSON(raw, &call); err != nil {
			return fmt.Errorf("decode Google Interactions function call: %w", err)
		}
		if strings.TrimSpace(call.ID) == "" || strings.TrimSpace(call.Name) == "" {
			return errors.New("Google Interactions function call omitted ID or name")
		}
		state.Call = &googleCallStream{ID: call.ID, Name: call.Name, Initial: call.Arguments, Started: true}
		if !emit(provider.StreamEvent{Type: provider.ToolCallStart, ToolCallStream: provider.ToolCallStream{ID: call.ID, Name: call.Name}}) {
			return context.Canceled
		}
		if call.Arguments != nil {
			arguments, err := json.Marshal(call.Arguments)
			if err != nil {
				return errors.New("Google Interactions initial function arguments are not encodable")
			}
			if !emit(provider.StreamEvent{Type: provider.ToolCallDelta, ToolCallStream: provider.ToolCallStream{ID: call.ID, Name: call.Name}, Text: string(arguments)}) {
				return context.Canceled
			}
		}
	}
	output.steps[index] = state
	return nil
}

func applyGoogleStepDelta(index int, raw json.RawMessage, output *googleStreamOutput, emit func(provider.StreamEvent) bool) error {
	var delta struct {
		Type      string          `json:"type"`
		Text      string          `json:"text"`
		Arguments string          `json:"arguments"`
		Content   json.RawMessage `json:"content"`
	}
	if err := json.Unmarshal(raw, &delta); err != nil {
		return fmt.Errorf("decode Google Interactions step delta: %w", err)
	}
	step := output.steps[index]
	if step == nil || !step.Started || step.Ended {
		return errors.New("Google Interactions delta arrived outside an output step")
	}
	switch delta.Type {
	case "text":
		if step.Type != "model_output" {
			return errors.New("Google Interactions text delta is not part of model output")
		}
		if delta.Text != "" {
			step.Text.WriteString(delta.Text)
			if !emit(provider.StreamEvent{Type: provider.Delta, Text: delta.Text}) {
				return context.Canceled
			}
		}
	case "thought_summary":
		if step.Type != "thought" {
			return errors.New("Google Interactions thought summary is not part of a thought step")
		}
		var content struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if err := json.Unmarshal(delta.Content, &content); err != nil || content.Type != "text" {
			return errors.New("Google Interactions thought summary delta is not text")
		}
		if content.Text != "" {
			step.Reasoning.WriteString(content.Text)
			if !emit(provider.StreamEvent{Type: provider.Reasoning, Text: content.Text}) {
				return context.Canceled
			}
		}
	case "arguments_delta":
		call := step.Call
		if step.Type != "function_call" || call == nil || !call.Started {
			return errors.New("Google Interactions function arguments arrived before call identity")
		}
		if call.Initial != nil {
			return errors.New("Google Interactions streamed function arguments after complete initial arguments")
		}
		call.Args.WriteString(delta.Arguments)
		if delta.Arguments != "" && !emit(provider.StreamEvent{Type: provider.ToolCallDelta, ToolCallStream: provider.ToolCallStream{ID: call.ID, Name: call.Name}, Text: delta.Arguments}) {
			return context.Canceled
		}
	case "thought_signature":
		if step.Type != "thought" {
			return errors.New("Google Interactions thought signature is not part of a thought step")
		}
		var signature struct {
			Signature string `json:"signature"`
		}
		if err := json.Unmarshal(raw, &signature); err != nil || strings.TrimSpace(signature.Signature) == "" {
			return errors.New("Google Interactions thought signature delta omitted signature")
		}
		if step.Signature != "" && step.Signature != signature.Signature {
			return errors.New("Google Interactions thought signature changed during streaming")
		}
		step.Signature = signature.Signature
	default:
		return fmt.Errorf("unsupported Google Interactions step delta %q", delta.Type)
	}
	return nil
}

func emitGoogleResponseOutput(steps []json.RawMessage, output googleStreamOutput, emit func(provider.StreamEvent) bool) error {
	for index, raw := range steps {
		var head struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(raw, &head); err != nil {
			return fmt.Errorf("decode Google Interactions output step: %w", err)
		}
		switch head.Type {
		case "model_output":
			var step googleModelOutputStep
			if err := json.Unmarshal(raw, &step); err != nil {
				return fmt.Errorf("decode Google Interactions model output: %w", err)
			}
			if hasGoogleProviderError(step.Error) {
				return errors.New("Google Interactions model output step reported an error")
			}
			var final strings.Builder
			for _, content := range step.Content {
				if content.Type != "text" {
					return fmt.Errorf("unsupported Google Interactions output content %q", content.Type)
				}
				final.WriteString(content.Text)
			}
			var observed *strings.Builder
			if streamed := output.steps[index]; streamed != nil {
				observed = &streamed.Text
			}
			if err := emitGoogleStreamSuffix(observed, final.String(), provider.Delta, emit); err != nil {
				return err
			}
		case "thought":
			var step googleThoughtStep
			if err := decodeGoogleJSON(raw, &step); err != nil {
				return fmt.Errorf("decode Google Interactions thought step: %w", err)
			}
			if streamed := output.steps[index]; streamed != nil && streamed.Signature != "" && streamed.Signature != step.Signature {
				return errors.New("Google Interactions thought signature differs from completed response")
			}
			var final strings.Builder
			for _, content := range step.Summary {
				if content.Type != "text" {
					return fmt.Errorf("unsupported Google Interactions thought summary %q", content.Type)
				}
				final.WriteString(content.Text)
			}
			var observed *strings.Builder
			if streamed := output.steps[index]; streamed != nil {
				observed = &streamed.Reasoning
			}
			if err := emitGoogleStreamSuffix(observed, final.String(), provider.Reasoning, emit); err != nil {
				return err
			}
		case "function_call":
			continue
		default:
			return fmt.Errorf("unsupported Google Interactions response step %q", head.Type)
		}
	}
	return nil
}

func emitGoogleStreamSuffix(observed *strings.Builder, final string, kind provider.EventType, emit func(provider.StreamEvent) bool) error {
	seen := ""
	if observed != nil {
		seen = observed.String()
	}
	if !strings.HasPrefix(final, seen) {
		return errors.New("Google Interactions streamed output differs from completed response")
	}
	suffix := strings.TrimPrefix(final, seen)
	if suffix != "" && !emit(provider.StreamEvent{Type: kind, Text: suffix}) {
		return context.Canceled
	}
	return nil
}

func googleToolCalls(steps []json.RawMessage, output googleStreamOutput, emit func(provider.StreamEvent) bool) ([]provider.ToolCall, error) {
	var calls []provider.ToolCall
	seen := map[string]struct{}{}
	for index, raw := range steps {
		var head struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(raw, &head); err != nil {
			return nil, fmt.Errorf("decode Google Interactions function step: %w", err)
		}
		if head.Type != "function_call" {
			continue
		}
		var call googleFunctionCallStep
		if err := decodeGoogleJSON(raw, &call); err != nil {
			return nil, fmt.Errorf("decode Google Interactions function call: %w", err)
		}
		if call.ID == "" || call.Name == "" || call.Arguments == nil {
			return nil, errors.New("Google Interactions function call omitted ID, name, or arguments")
		}
		if _, ok := seen[call.ID]; ok {
			return nil, fmt.Errorf("Google Interactions returned duplicate function call ID %q", call.ID)
		}
		seen[call.ID] = struct{}{}
		arguments, err := json.Marshal(call.Arguments)
		if err != nil {
			return nil, errors.New("Google Interactions function arguments are not encodable")
		}
		step := output.steps[index]
		var streamed *googleCallStream
		if step != nil {
			streamed = step.Call
		}
		if streamed == nil {
			streamed = &googleCallStream{ID: call.ID, Name: call.Name}
			if step == nil {
				step = &googleStepStream{Type: "function_call"}
				output.steps[index] = step
			}
			step.Call = streamed
			if !emit(provider.StreamEvent{Type: provider.ToolCallStart, ToolCallStream: provider.ToolCallStream{ID: call.ID, Name: call.Name}}) {
				return nil, context.Canceled
			}
		} else if streamed.ID != call.ID || streamed.Name != call.Name {
			return nil, errors.New("Google Interactions function call changed identity during streaming")
		}
		if streamed.Args.Len() > 0 {
			streamedArguments, err := parseGoogleArguments(streamed.Args.String())
			if err != nil || googleInteractionsHash(streamedArguments) != googleInteractionsHash(call.Arguments) {
				return nil, errors.New("Google Interactions streamed function arguments differ from completed response")
			}
		} else if streamed.Initial != nil && googleInteractionsHash(streamed.Initial) != googleInteractionsHash(call.Arguments) {
			return nil, errors.New("Google Interactions initial function arguments differ from completed response")
		} else if len(arguments) > 0 && streamed.Initial == nil {
			if !emit(provider.StreamEvent{Type: provider.ToolCallDelta, ToolCallStream: provider.ToolCallStream{ID: call.ID, Name: call.Name}, Text: string(arguments)}) {
				return nil, context.Canceled
			}
		}
		if !streamed.Ended {
			if !emit(provider.StreamEvent{Type: provider.ToolCallEnd, ToolCallStream: provider.ToolCallStream{ID: call.ID, Name: call.Name}}) {
				return nil, context.Canceled
			}
			streamed.Ended = true
		}
		if step != nil {
			step.Ended = true
		}
		calls = append(calls, provider.ToolCall{ID: call.ID, Name: call.Name, Args: string(arguments)})
	}
	return calls, nil
}

func googleInteractionStreamError(json.RawMessage) error {
	return errors.New("Google Interactions stream returned an error event")
}

func endGoogleStreamCalls(output googleStreamOutput, emit func(provider.StreamEvent) bool) error {
	for _, step := range output.steps {
		if step.Call == nil || !step.Call.Started || step.Call.Ended {
			continue
		}
		if !emit(provider.StreamEvent{Type: provider.ToolCallEnd, ToolCallStream: provider.ToolCallStream{ID: step.Call.ID, Name: step.Call.Name}}) {
			return context.Canceled
		}
		step.Call.Ended = true
	}
	return nil
}

func googleAssembledSteps(output googleStreamOutput) ([]json.RawMessage, error) {
	if len(output.steps) == 0 {
		return nil, nil
	}
	indices := make([]int, 0, len(output.steps))
	for index := range output.steps {
		indices = append(indices, index)
	}
	slices.Sort(indices)
	steps := make([]json.RawMessage, 0, len(indices))
	for expected, index := range indices {
		if index != expected {
			return nil, errors.New("Google Interactions output step indices are not contiguous")
		}
		step := output.steps[index]
		if !step.Started || !step.Ended {
			return nil, errors.New("Google Interactions completed an unfinished output step")
		}
		var value any
		switch step.Type {
		case "model_output":
			modelOutput := googleModelOutputStep{Type: step.Type}
			if step.Text.Len() > 0 {
				modelOutput.Content = []googleInteractionContent{{Type: "text", Text: step.Text.String()}}
			}
			value = modelOutput
		case "thought":
			if strings.TrimSpace(step.Signature) == "" {
				return nil, errors.New("Google Interactions thought step omitted signature")
			}
			thought := googleThoughtStep{Type: step.Type, Signature: step.Signature}
			if step.Reasoning.Len() > 0 {
				thought.Summary = []googleInteractionContent{{Type: "text", Text: step.Reasoning.String()}}
			}
			value = thought
		case "function_call":
			if step.Call == nil || strings.TrimSpace(step.Call.ID) == "" || strings.TrimSpace(step.Call.Name) == "" {
				return nil, errors.New("Google Interactions function call step omitted identity")
			}
			arguments := step.Call.Initial
			if step.Call.Args.Len() > 0 {
				var err error
				arguments, err = parseGoogleArguments(step.Call.Args.String())
				if err != nil {
					return nil, err
				}
			}
			if arguments == nil {
				return nil, errors.New("Google Interactions function call step omitted arguments")
			}
			value = googleFunctionCallStep{Type: step.Type, ID: step.Call.ID, Name: step.Call.Name, Arguments: arguments}
		default:
			return nil, fmt.Errorf("unsupported Google Interactions output step %q", step.Type)
		}
		raw, err := json.Marshal(value)
		if err != nil {
			return nil, err
		}
		steps = append(steps, raw)
	}
	return steps, nil
}

func verifyGoogleStreamSteps(response []json.RawMessage, output googleStreamOutput) error {
	if len(output.steps) == 0 {
		return nil
	}
	if len(output.steps) > len(response) {
		return errors.New("Google Interactions streamed output differs from completed response")
	}
	for index := 0; index < len(output.steps); index++ {
		streamed := output.steps[index]
		if streamed == nil || index >= len(response) {
			return errors.New("Google Interactions streamed output has a gap")
		}
		if !streamed.Started || !streamed.Ended {
			return errors.New("Google Interactions completed an unfinished output step")
		}
		expectedType, err := googleOutputStepType(response[index])
		if err != nil {
			return err
		}
		if expectedType != streamed.Type {
			return errors.New("Google Interactions streamed output differs from completed response")
		}
		switch expectedType {
		case "thought":
			var expected googleThoughtStep
			if err := decodeGoogleJSON(response[index], &expected); err != nil {
				return err
			}
			if streamed.Signature != "" && expected.Signature != streamed.Signature {
				return errors.New("Google Interactions streamed thought differs from completed response")
			}
		case "function_call":
			var expected googleFunctionCallStep
			if err := decodeGoogleJSON(response[index], &expected); err != nil {
				return err
			}
			if streamed.Call == nil || expected.ID != streamed.Call.ID || expected.Name != streamed.Call.Name {
				return errors.New("Google Interactions streamed function call differs from completed response")
			}
			if streamed.Call.Args.Len() > 0 {
				arguments, err := parseGoogleArguments(streamed.Call.Args.String())
				if err != nil || googleInteractionsHash(arguments) != googleInteractionsHash(expected.Arguments) {
					return errors.New("Google Interactions streamed function arguments differ from completed response")
				}
			}
		}
	}
	return nil
}

func googleOutputStepType(raw json.RawMessage) (string, error) {
	var value struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &value); err != nil || value.Type == "" {
		return "", errors.New("Google Interactions output step omitted type")
	}
	return value.Type, nil
}

func parseGoogleArguments(raw string) (map[string]any, error) {
	var arguments map[string]any
	if err := decodeGoogleJSON([]byte(raw), &arguments); err != nil || arguments == nil {
		return nil, errors.New("Google Interactions function arguments must be a JSON object")
	}
	return arguments, nil
}

func decodeGoogleJSON(raw []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		if err == nil {
			return errors.New("multiple JSON values")
		}
		return err
	}
	return nil
}

func googleReplaySteps(steps []json.RawMessage) []json.RawMessage {
	var replay []json.RawMessage
	for _, raw := range steps {
		var head struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(raw, &head) != nil {
			continue
		}
		switch head.Type {
		case "model_output", "thought", "function_call":
			replay = append(replay, bytes.Clone(raw))
		}
	}
	return replay
}

func googleSuccessfulStatus(status string, calls int) bool {
	return status == "completed" || status == "requires_action" && calls > 0
}

func normalizeGoogleUsage(value *googleUsage, model catalog.Model) provider.Usage {
	if value == nil {
		return provider.Usage{}
	}
	usage := provider.Usage{InputTokenScope: "provider_execution"}
	if value.InputTokens != nil {
		usage.InputTokens, usage.InputTokensReported = *value.InputTokens, true
	}
	if value.OutputTokens != nil {
		usage.OutputTokens, usage.OutputTokensReported = *value.OutputTokens, true
	}
	if value.ThoughtTokens != nil {
		usage.ReasoningTokens = *value.ThoughtTokens
	}
	if value.CachedInputTokens != nil {
		usage.CacheReadTokensReported = true
		usage.CacheReadTokens = *value.CachedInputTokens
	}
	if value.TotalTokens != nil {
		usage.TotalTokens, usage.TotalTokensReported = *value.TotalTokens, true
	}
	usage.Available = usage.InputTokensReported || usage.OutputTokensReported || usage.TotalTokensReported
	if usage.Available {
		usage.CostUSD = catalog.CostForUsage(model, usage)
	}
	return usage.Normalized()
}
