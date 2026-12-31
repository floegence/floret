package engine

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/provider/cache"
	"github.com/floegence/floret/v7/internal/requestestimate"
	"github.com/floegence/floret/v7/internal/requestmeasure"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
)

type measuredPrepared struct {
	payload  []byte
	identity string
}

func (*measuredPrepared) Stream(context.Context) (<-chan provider.StreamEvent, error) {
	panic("must not dispatch")
}
func (*measuredPrepared) TokenEstimate() provider.TokenEstimate { return provider.TokenEstimate{} }
func (*measuredPrepared) PayloadFingerprint() string            { return "frozen" }
func (*measuredPrepared) Close() error                          { return nil }
func (p *measuredPrepared) InputMeasurementPrefix() requestmeasure.Prefix {
	prefix, _ := requestmeasure.RenderedPrefix(p.payload, "openai_responses", p.identity, "input")
	return prefix
}
func (p *measuredPrepared) MeasurementSuffix(prefix requestmeasure.Prefix) ([]byte, bool) {
	return requestmeasure.RenderedSuffix(p.payload, "openai_responses", p.identity, prefix)
}

func measurementFixture(t *testing.T) (provider.Request, []session.Message, provider.Usage) {
	t.Helper()
	history := []session.Message{{EntryID: "user", Role: session.User, Content: "question"}}
	p := &measuredPrepared{payload: []byte(`{"model":"model","input":[{"role":"user","content":"question"}]}`), identity: "account:connection"}
	req := provider.Request{Provider: "test", Model: "model", RunID: "run", Step: 1, AttemptID: "attempt", PromptScopeID: "scope", Prepared: p,
		ContextPolicy:   contextpolicy.Policy{ContextWindowTokens: 525000, ReservedOutputTokens: 1000},
		RequestEstimate: contextpolicy.RequestEstimate{EstimatedInputTokens: 464496, Source: "rendered_proxy_bpe_content_v5", Method: contextpolicy.EstimateMethodProviderRenderedPayload, Confidence: contextpolicy.EstimateApproximate}}
	if err := cache.ValidateCanonicalLineage(t.Context(), nil, "scope", &req.RawPlan, "system", nil, nil, nil, history, nil); err != nil {
		t.Fatal(err)
	}
	usage := provider.Usage{Source: provider.UsageNative, Available: true, InputTokensReported: true, InputTokenScope: "provider_execution", InputTokens: 5526, CacheReadTokens: 412160,
		OutputTokensReported: true, OutputTokens: 2149, ReasoningTokens: 1345, OutputIncludesReasoning: true,
		Measurement: &requestmeasure.Evidence{AttemptID: "attempt", CompleteInput: true, OpaqueInput: true, Input: p.InputMeasurementPrefix(), ResponseID: "response"}}
	return req, history, usage
}

func TestCompactionRecordsInputReferenceAcrossProtocolPrefixChange(t *testing.T) {
	req, history, usage := measurementFixture(t)
	tracker := NewContextPressureTracker(req.PromptScopeID)
	tracker.ObserveSuccess(req, history, usage, "response")
	req.Prepared = &measuredPrepared{payload: []byte(`{"model":"model","input":[{"role":"user","content":"replacement"}]}`), identity: "account:connection"}
	req.ContextPressure = tracker.Project(req, history)
	snapshot := compactionRequestSnapshot(req, tracker)
	if snapshot.CalibrationInvalidReason != "protocol_prefix_changed" || snapshot.CalibrationRequestID != "" || snapshot.Pressure.ProjectedInputTokens != req.RequestEstimate.EstimatedInputTokens || snapshot.ProviderInput == nil || snapshot.ProviderInput.Tokens != 417686 || snapshot.ProviderInput.Scope != "provider_execution" {
		t.Fatalf("unexpected compaction evidence: %+v", snapshot)
	}
	req.Model = "other"
	if compactionRequestSnapshot(req, tracker).ProviderInput != nil {
		t.Fatal("provider input crossed model identity")
	}
}

func TestResponseBoundaryCountsOnlyFrozenSuffix(t *testing.T) {
	for _, inclusive := range []bool{true, false} {
		req, history, usage := measurementFixture(t)
		usage.OutputIncludesReasoning = inclusive
		// Huge ciphertext remains a protocol fact, never a transport-length estimate.
		responsePayload, _ := json.Marshal(map[string]any{"model": "model", "input": []any{map[string]any{"role": "user", "content": "question"}, map[string]any{"type": "reasoning", "encrypted_content": strings.Repeat("A", 300000)}, map[string]any{"type": "function_call", "call_id": "tool", "name": "read", "arguments": "{}"}}})
		usage.Measurement.ResponseEnd, _ = requestmeasure.RenderedPrefix(responsePayload, "openai_responses", "account:connection", "response_end")
		tr := NewContextPressureTracker("scope")
		tr.ObserveSuccess(req, history, usage, "response")
		committed := append(history, session.Message{EntryID: "call", Role: session.Assistant, Content: "tool_call", ToolCallID: "tool", ToolName: "read", ToolArgs: "{}"})
		anchor := tr.ObserveCommittedResponse(req, committed, usage, "response")
		wantBase := int64(419835)
		if !inclusive {
			wantBase += 1345
		}
		if anchor.WindowInputTokens != wantBase || anchor.MeasurementPrefix.Boundary != "response_end" {
			t.Fatalf("anchor=%+v", anchor)
		}
		var body map[string]any
		json.Unmarshal(responsePayload, &body)
		body["input"] = append(body["input"].([]any), map[string]any{"type": "function_call_output", "call_id": "tool", "output": strings.Repeat("large result ", 1000)})
		raw, _ := json.Marshal(body)
		next := req
		next.Prepared = &measuredPrepared{payload: raw, identity: "account:connection"}
		next.RequestEstimate.EstimatedInputTokens = 474100
		suffix, _ := next.Prepared.(requestmeasure.Prepared).MeasurementSuffix(anchor.MeasurementPrefix)
		counted, err := requestestimate.Count(next.Provider, next.Model, "openai_responses", suffix)
		if err != nil {
			t.Fatal(err)
		}
		got := tr.Project(next, committed)
		if got.ProjectedInputTokens != wantBase+counted.Prefix+counted.Messages+counted.Tools || got.CompactionNeeded || got.Confidence == contextpolicy.EstimateExact {
			t.Fatalf("pressure=%+v reason=%s", got, tr.anchorReason)
		}
		// A restarted tracker uses the same durable anchor, not a reconstructed bill.
		restarted := NewContextPressureTracker("scope")
		restarted.SetAnchor(anchor, tr.anchorRequest)
		if after := restarted.Project(next, committed); after != got {
			t.Fatalf("restart changed projection: %+v != %+v", after, got)
		}
		next.Prepared = &measuredPrepared{payload: raw, identity: "different connection"}
		if changed := tr.Project(next, committed); changed.ProjectedInputTokens != 474100 || !changed.CompactionNeeded {
			t.Fatalf("identity mismatch accepted: %+v", changed)
		}
		committed[1].ToolArgs = "changed"
		next.Prepared = &measuredPrepared{payload: raw, identity: "account:connection"}
		if changed := tr.Project(next, committed); changed.ProjectedInputTokens != 474100 || tr.anchorReason != "history_changed" {
			t.Fatalf("edited output accepted: %+v %s", changed, tr.anchorReason)
		}
	}
}

func TestMeasurementQualificationRejectsUnprovenUsage(t *testing.T) {
	for _, name := range []string{"attempt", "scope", "opaque", "negative", "overflow", "aggregated", "missing_output", "negative_output", "output_overflow", "wrong_response", "missing_boundary"} {
		t.Run(name, func(t *testing.T) {
			req, history, usage := measurementFixture(t)
			usage.Measurement.ResponseEnd = usage.Measurement.Input
			usage.Measurement.ResponseEnd.Boundary = "response_end"
			switch name {
			case "attempt":
				usage.Measurement.AttemptID = "failed-attempt"
			case "scope":
				usage.Measurement.CompleteInput = false
			case "opaque":
				req.RequestEstimate.Breakdown.OpaqueBytes = 100
				usage.Measurement.OpaqueInput = false
			case "negative":
				usage.InputTokens = -1
			case "overflow":
				usage.InputTokens = math.MaxInt64
			case "aggregated":
				usage = usage.Add(usage)
			case "missing_output":
				usage.OutputTokensReported = false
			case "negative_output":
				usage.OutputTokens = -1
			case "output_overflow":
				usage.OutputTokens = math.MaxInt64
			case "wrong_response":
				usage.Measurement.ResponseID = "other"
			case "missing_boundary":
				usage.Measurement.ResponseEnd = requestmeasure.Prefix{}
			}
			tr := NewContextPressureTracker("scope")
			tr.ObserveSuccess(req, history, usage, "response")
			if anchor := tr.ObserveCommittedResponse(req, history, usage, "response"); anchor.InputMeasurementQualified {
				t.Fatalf("invalid response measurement accepted: %+v", anchor)
			}
		})
	}
}

func TestOpaqueSuffixKeepsNativeBaseWithoutCountingCiphertext(t *testing.T) {
	req, history, usage := measurementFixture(t)
	tr := NewContextPressureTracker("scope")
	tr.ObserveSuccess(req, history, usage, "response")
	req.RequestEstimate.EstimatedInputTokens = 474100
	var projected int64
	for _, size := range []int{10, 300000} {
		req.Prepared = &measuredPrepared{identity: "account:connection", payload: []byte(`{"model":"model","input":[{"role":"user","content":"question"},{"type":"reasoning","encrypted_content":"` + strings.Repeat("A", size) + `"},{"role":"user","content":"next"}]}`)}
		got := tr.Project(req, history)
		if got.Source != contextpolicy.PressureSourceUsageAnchoredDelta || got.Confidence != contextpolicy.EstimateApproximate || got.ProjectedInputTokens <= usage.Normalized().WindowInputTokens || got.CompactionNeeded || projected != 0 && got.ProjectedInputTokens != projected {
			t.Fatalf("opaque bytes changed pressure: %+v", got)
		}
		projected = got.ProjectedInputTokens
	}
}

func TestExecutionReferenceEstimatesOnlyNewInput(t *testing.T) {
	req, history, usage := measurementFixture(t)
	req.ContextPolicy = contextpolicy.Policy{ContextWindowTokens: 322700, ModelMaxOutputTokens: 128000}
	req.RequestEstimate.EstimatedInputTokens = 290030
	req.RequestEstimate.Breakdown.OpaqueBytes = 331928
	prepared := req.Prepared.(*measuredPrepared)
	prepared.payload = []byte(`{"tools":[{"type":"web_search"}],"input":[{"type":"reasoning","encrypted_content":"old"}]}`)
	usage.InputTokens, usage.CacheReadTokens = 8686, 222720
	usage.Measurement.Input = prepared.InputMeasurementPrefix()
	usage.Measurement.Input.Boundary = "execution_input"
	usage.Measurement.CompleteInput, usage.Measurement.OpaqueInput = false, false
	tracker := NewContextPressureTracker("scope")
	observed, _ := tracker.ObserveSuccess(req, history, usage, "response")
	if observed.WindowInputTokens != 231406 || observed.Confidence == contextpolicy.EstimateExact {
		t.Fatalf("execution total not retained as a reference: %+v", observed)
	}
	req.RequestEstimate.EstimatedInputTokens = 291179
	for _, tc := range []struct {
		name, suffix string
		compact      bool
	}{
		{"identical", "", false}, {"small", `,{"role":"user","content":"next"}`, false},
		{"large", `,{"role":"user","content":"` + strings.Repeat(" token", 65000) + `"}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req.Prepared = &measuredPrepared{identity: prepared.identity, payload: []byte(strings.TrimSuffix(string(prepared.payload), "]}") + tc.suffix + "]}")}
			got := tracker.Project(req, history)
			if got.Source != contextpolicy.PressureSourceUsageAnchoredDelta || got.Confidence != contextpolicy.EstimateApproximate || got.CompactionNeeded != tc.compact || got.ProjectedInputTokens < 231406 || tc.suffix == "" && got.ProjectedInputTokens != 231406 {
				t.Fatalf("reference projection %+v (%s)", got, tracker.anchorReason)
			}
		})
	}
}

func TestMeasuredZeroAndThresholdBoundaries(t *testing.T) {
	for _, tokens := range []int64{0, 472499, 472500, 524000, 524001} {
		req, history, usage := measurementFixture(t)
		usage.InputTokens, usage.CacheReadTokens, usage.WindowInputTokens = tokens, 0, tokens
		tr := NewContextPressureTracker("scope")
		_, anchor := tr.ObserveSuccess(req, history, usage, "response")
		if !anchor.InputMeasurementQualified {
			t.Fatal("explicit input zero or valid count rejected")
		}
		got := tr.Project(req, history)
		if got.ProjectedInputTokens != tokens || got.CompactionNeeded != (tokens >= 472500) || got.HardLimitExceeded != (tokens >= 524000) {
			t.Fatalf("tokens=%d got=%+v", tokens, got)
		}
	}
}

func TestRestoredMeasurementRequiresCommittedMatchingAttempt(t *testing.T) {
	req, history, usage := measurementFixture(t)
	req.RawPlan.MeasurementPrefix = req.Prepared.(requestmeasure.Prepared).InputMeasurementPrefix()
	usage.Measurement.ResponseEnd = usage.Measurement.Input
	usage.Measurement.ResponseEnd.Boundary = "response_end"
	tr := NewContextPressureTracker("scope")
	tr.ObserveSuccess(req, history, usage, "response")
	anchor := tr.ObserveCommittedResponse(req, history, usage, "response")
	request := cache.ProviderRequestRecord{ID: anchor.RequestID, PromptScopeID: "scope", AttemptID: req.AttemptID, MeasurementPrefix: usage.Measurement.Input}
	response := cache.ProviderResponseRecord{RequestID: anchor.RequestID, PromptScopeID: "scope", AttemptID: req.AttemptID, ProviderResponseID: "response", Measurement: usage.Measurement, PressureAnchor: anchor, WindowInputTokens: usage.Normalized().WindowInputTokens, InputTokens: usage.InputTokens, CacheReadTokens: usage.CacheReadTokens, OutputTokens: usage.OutputTokens, ReasoningTokens: usage.ReasoningTokens, OutputTokensReported: true, InputTokensReported: true, InputTokenScope: usage.InputTokenScope, OutputIncludesReasoning: true, UsageAvailable: true, UsageSource: "native", MeasurementCommitted: true}
	for _, name := range []string{"valid", "attempt", "commit", "budget", "evidence"} {
		t.Run(name, func(t *testing.T) {
			current := response
			evidence := *response.Measurement
			current.Measurement = &evidence
			switch name {
			case "attempt":
				current.AttemptID = "failed"
			case "commit":
				current.MeasurementCommitted = false
			case "budget":
				current.OutputTokens++
			case "evidence":
				current.Measurement.CompleteInput = false
			}
			store := cache.NewMemoryStore()
			store.AppendProviderRequest(t.Context(), request)
			store.AppendProviderResponse(t.Context(), current)
			restored := NewContextPressureTracker("scope")
			e := &Engine{prompt: store}
			if err := e.restorePressureAnchor(t.Context(), restored, Options{PromptScopeID: "scope", ProviderName: req.Provider, Model: req.Model}); err != nil {
				t.Fatal(err)
			}
			if restored.anchor.InputMeasurementQualified != (name == "valid") {
				t.Fatalf("restored invalid measurement: %+v", restored.anchor)
			}
		})
	}
}

func TestPartialVisibleReplayUsesOnlyInputReference(t *testing.T) {
	req, history, usage := measurementFixture(t)
	usage.Measurement.Input.Boundary = requestmeasure.ExecutionInputBoundary
	usage.Measurement.CompleteInput, usage.Measurement.OpaqueInput = false, false
	prepared := req.Prepared.(*measuredPrepared)
	full := []byte(`{"model":"model","input":[{"role":"user","content":"question"},{"type":"reasoning","encrypted_content":"opaque"},{"role":"assistant","content":"answer"}]}`)
	usage.Measurement.ResponseEnd, _ = requestmeasure.RenderedPrefix(full, "openai_responses", prepared.identity, "response_end")
	tracker := NewContextPressureTracker("scope")
	tracker.ObserveSuccess(req, history, usage, "response")
	committed := append(history, session.Message{EntryID: "answer", Role: session.Assistant, Content: "answer"})
	anchor := tracker.ObserveCommittedResponse(req, committed, usage, "response")
	if anchor.MeasurementPrefix.Boundary != "response_end" {
		t.Fatal("missing output boundary")
	}
	req.Prepared = &measuredPrepared{identity: prepared.identity, payload: []byte(`{"model":"model","input":[{"role":"user","content":"question"},{"role":"assistant","content":"answer"},{"role":"user","content":"next"}]}`)}
	got := tracker.Project(req, committed)
	if got.Source != contextpolicy.PressureSourceUsageAnchoredDelta || got.ProjectedInputTokens <= usage.Normalized().WindowInputTokens || got.ProjectedInputTokens >= anchor.WindowInputTokens || tracker.projectedBoundary != "input" {
		t.Fatalf("double-counted removed output: %+v", got)
	}
}

func TestNativeOnlyReferenceRequiresCommittedMatchingInput(t *testing.T) {
	req, history, usage := measurementFixture(t)
	req.RawPlan.MeasurementPrefix = usage.Measurement.Input
	usage.Measurement = nil
	tracker := NewContextPressureTracker("scope")
	_, anchor := tracker.ObserveSuccess(req, history, usage, "")
	record := tracker.anchorRequest
	record.AttemptID = req.AttemptID
	response := cache.ProviderResponseRecord{RequestID: record.ID, AttemptID: record.AttemptID, InputTokensReported: true, InputTokenScope: usage.InputTokenScope, InputTokens: usage.InputTokens, CacheReadTokens: usage.CacheReadTokens, WindowInputTokens: usage.Normalized().WindowInputTokens, UsageAvailable: true, UsageSource: "native", MeasurementCommitted: true}
	for _, frozen := range []bool{false, true} {
		if !frozen {
			anchor.MeasurementPrefix = requestmeasure.Prefix{}
		} else {
			anchor.MeasurementPrefix = req.RawPlan.MeasurementPrefix
		}
		record.MeasurementPrefix = anchor.MeasurementPrefix
		if !validStoredMeasurement(anchor, record, response) {
			t.Fatalf("valid reference rejected: frozen=%t", frozen)
		}
		for name, change := range map[string]func(*cache.ProviderResponseRecord){
			"uncommitted": func(r *cache.ProviderResponseRecord) { r.MeasurementCommitted = false },
			"attempt":     func(r *cache.ProviderResponseRecord) { r.AttemptID = "retry" },
			"request":     func(r *cache.ProviderResponseRecord) { r.RequestID = "other" },
			"count":       func(r *cache.ProviderResponseRecord) { r.WindowInputTokens++ },
			"output_only": func(r *cache.ProviderResponseRecord) { r.InputTokensReported = false },
		} {
			invalid := response
			change(&invalid)
			if validStoredMeasurement(anchor, record, invalid) {
				t.Fatalf("accepted %s reference: frozen=%t", name, frozen)
			}
		}
	}
}

func TestRestoredSummaryInputReference(t *testing.T) {
	req, history, usage := measurementFixture(t)
	req.RawPlan.MeasurementPrefix = usage.Measurement.Input
	usage.Measurement.Input.Boundary = requestmeasure.ExecutionInputBoundary
	usage.Measurement.CompleteInput, usage.Measurement.OpaqueInput = false, false
	tr := NewContextPressureTracker("scope")
	_, anchor := tr.ObserveSuccess(req, history, usage, "response")
	if len(tr.summaryMeasurements()) != 1 {
		t.Fatal("missing live reference")
	}
	request := cache.ProviderRequestRecord{ID: anchor.RequestID, PromptScopeID: "scope", AttemptID: req.AttemptID, MeasurementPrefix: req.RawPlan.MeasurementPrefix, Provider: req.Provider, Model: req.Model}
	response := cache.ProviderResponseRecord{RequestID: anchor.RequestID, PromptScopeID: "scope", AttemptID: req.AttemptID, ProviderResponseID: "response", Measurement: usage.Measurement, PressureAnchor: anchor, WindowInputTokens: usage.Normalized().WindowInputTokens, InputTokens: usage.InputTokens, CacheReadTokens: usage.CacheReadTokens, InputTokensReported: true, InputTokenScope: usage.InputTokenScope, UsageAvailable: true, UsageSource: "native", MeasurementCommitted: true}
	for _, name := range []string{"valid", "attempt", "commit", "missing", "opaque", "hosted", "media", "overlay"} {
		t.Run(name, func(t *testing.T) {
			r, c := request, response
			switch name {
			case "attempt":
				c.AttemptID = "different"
			case "commit":
				c.MeasurementCommitted = false
			case "missing":
				c.Measurement = nil
			case "opaque":
				r.RequestEstimate.Breakdown.OpaqueBytes = 1
			case "hosted":
				r.TurnSurface.HostedTools = []cache.HostedToolDefinition{{Name: "search"}}
			case "media":
				r.RequestEstimate.Breakdown.AttachmentTokens = 1
			case "overlay":
				r.HasEphemeralOverlay = true
			}
			store := cache.NewMemoryStore()
			store.AppendProviderRequest(t.Context(), r)
			store.AppendProviderResponse(t.Context(), c)
			restored := NewContextPressureTracker("scope")
			e := &Engine{prompt: store}
			if err := e.restorePressureAnchor(t.Context(), restored, Options{PromptScopeID: "scope", ProviderName: req.Provider, Model: req.Model}); err != nil {
				t.Fatal(err)
			}
			results := restored.summaryMeasurements()
			if (len(results) > 0) != (name == "valid") || len(results) > 0 && results[0] != tr.summaryMeasurements()[0] {
				t.Fatalf("unexpected summary reference %+v", results)
			}
		})
	}
}
