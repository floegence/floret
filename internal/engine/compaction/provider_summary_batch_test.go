package compaction

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/floegence/floret/v7/internal/provider"
	"github.com/floegence/floret/v7/internal/providerretry"
	"github.com/floegence/floret/v7/internal/session"
	sessioncompaction "github.com/floegence/floret/v7/internal/session/compaction"
	"github.com/floegence/floret/v7/internal/session/contextpolicy"
)

type summaryProviderFunc func(context.Context, provider.Request) (<-chan provider.StreamEvent, error)

func BenchmarkSelectLongSummaryBatch(b *testing.B) {
	for _, count := range []int{64, 256} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			generator := ProviderSummaryGenerator{ProviderName: "openai", Model: "gpt-4o"}
			policy := contextpolicy.Policy{ContextWindowTokens: 128000, ReservedSummaryTokens: 1200}
			history := make([]session.Message, count)
			for index := range history {
				history[index] = session.Message{Role: session.Assistant, Content: fmt.Sprintf("Observed checkpoint %d: %s", index, strings.Repeat("verified state; ", 10))}
			}
			messages := sessioncompaction.SummaryFragments(history, 0)
			b.ReportAllocs()
			for iteration := 0; b.Loop(); iteration++ {
				batch, err := generator.selectSummaryBatch(b.Context(), sessioncompaction.Preparation{}, messages, transcriptCursor{}, fmt.Sprint(iteration), policy, policy.ReservedSummaryTokens, 0)
				if err != nil || batch.next.message != count {
					b.Fatalf("cursor=%+v error=%v", batch.next, err)
				}
			}
		})
	}
}

func (f summaryProviderFunc) Stream(ctx context.Context, req provider.Request) (<-chan provider.StreamEvent, error) {
	return f(ctx, req)
}
func summaryEvents(text string) <-chan provider.StreamEvent {
	ch := make(chan provider.StreamEvent, 2)
	ch <- provider.StreamEvent{Type: provider.Delta, Text: text}
	ch <- provider.StreamEvent{Type: provider.Done}
	close(ch)
	return ch
}

// Reconstruct only successful transcript fragments. This checks full coverage,
// ordering, and byte-exact preservation independently of the batch algorithm.
func assertCompleteSummaryTranscript(t *testing.T, requests []provider.Request, messages []session.Message) {
	t.Helper()
	pattern := regexp.MustCompile(`(?m)^Message ([0-9]+): [^\n]+ \[body byte offset ([0-9]+)\]\n`)
	bodies := make([]string, len(messages))
	whole := make([]bool, len(messages))
	next := 0
	for _, req := range requests {
		if err := session.ValidateToolHistory(req.Messages); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(req.Messages[len(req.Messages)-1].Content, "Summarize only") {
			t.Fatal("missing trailing instruction")
		}
		for _, m := range req.Messages[:len(req.Messages)-1] {
			if m.Kind == session.MessageKindCompactionSummary {
				continue
			}
			transcript := m.Content
			if !utf8.ValidString(transcript) {
				t.Fatal("invalid UTF-8")
			}
			matches := pattern.FindAllStringSubmatchIndex(transcript, -1)
			if len(matches) == 0 {
				if next >= len(messages) || !reflect.DeepEqual(m, messages[next]) {
					t.Fatal("canonical message changed", next)
				}
				whole[next] = true
				next++
				continue
			}
			for index, match := range matches {
				ordinal, _ := strconv.Atoi(transcript[match[2]:match[3]])
				offset, _ := strconv.Atoi(transcript[match[4]:match[5]])
				if ordinal <= 0 || ordinal > len(bodies) || whole[ordinal-1] || offset != len(bodies[ordinal-1]) {
					t.Fatal("fragment gap, duplicate, or order mismatch")
				}
				end := len(transcript)
				if index+1 < len(matches) {
					end = matches[index+1][0]
				}
				body := strings.TrimSuffix(transcript[match[1]:end], "\n\n")
				if ordinal < next || ordinal > next+1 {
					t.Fatal("fragment order")
				}
				next = ordinal
				bodies[ordinal-1] += body
			}
		}
	}
	for index, message := range messages {
		if whole[index] {
			continue
		}
		want := "Content:\n" + message.Content
		if message.ToolArgs != "" {
			want += "\nTool arguments:\n" + message.ToolArgs
		}
		if message.Reasoning != "" {
			want += "\nReasoning:\n" + message.Reasoning
		}
		if bodies[index] != want {
			t.Fatalf("message %d was not preserved byte-for-byte: got %d bytes, want %d", index, len(bodies[index]), len(want))
		}
	}
}

func TestProviderSummaryBatchesWithoutDroppingOrDuplicatingContent(t *testing.T) {
	policy := contextpolicy.Policy{ContextWindowTokens: 4000, ReservedSummaryTokens: 100}
	messages := []session.Message{
		{Role: session.User, Content: "FIRST " + strings.Repeat("中文事实\n", 4000) + " LAST", References: nil},
		{Role: session.Assistant, Content: "\n```go\n    preserve indentation\n```", ToolName: "terminal", ToolCallID: "call-1", ToolArgs: strings.Repeat("argument ", 2200), Reasoning: "why this decision holds"},
		{Role: session.Tool, Content: strings.Repeat("result\n", 3000) + " VERIFIED_END", ToolName: "terminal", ToolCallID: "call-1"},
	}
	var requests []provider.Request
	p := summaryProviderFunc(func(_ context.Context, req provider.Request) (<-chan provider.StreamEvent, error) {
		if summaryTestRequestEstimate(t, req)+req.MaxOutputTokens >= policy.ContextWindowTokens {
			t.Fatal("summary request exceeded window")
		}
		if len(req.Tools) != 0 || req.PreviousState != nil {
			t.Fatal("summary gained tools or continuation")
		}
		previous := "Original decisions"
		if len(requests) > 0 {
			previous = fmt.Sprintf("candidate %d", len(requests))
		}
		if sessioncompaction.ExtractCheckpointSummary(req.Messages[0].Content) != previous {
			t.Fatal("batch did not carry exactly the latest summary")
		}
		requests = append(requests, req)
		return summaryEvents(fmt.Sprintf("candidate %d", len(requests))), nil
	})
	summary, details, err := (ProviderSummaryGenerator{Provider: p, Policy: policy}).GenerateSummaryWithDetails(t.Context(), sessioncompaction.Preparation{Request: sessioncompaction.Request{PreviousSummary: "Original decisions"}, CompactedHead: messages})
	if err != nil {
		t.Fatal(err)
	}
	if details.Batches < 3 || details.Attempts != len(requests) || summary != fmt.Sprintf("candidate %d", len(requests)) {
		t.Fatalf("summary=%q details=%+v", summary, details)
	}
	assertCompleteSummaryTranscript(t, requests, messages)
}

func TestProviderSummaryFitsGrowingPrefixesAndContinuesAtExactCursor(t *testing.T) {
	policy := contextpolicy.Policy{ContextWindowTokens: 4000, ReservedSummaryTokens: 150}
	history := make([]session.Message, 200)
	for index := range history {
		history[index] = session.Message{Role: session.User, Content: fmt.Sprintf("Observation %d\n%s", index, strings.Repeat("确定😀 ", 8))}
	}
	var requests []provider.Request
	generator := ProviderSummaryGenerator{Policy: policy, ProviderName: "openai", Model: "gpt-4o"}
	generator.Provider = summaryProviderFunc(func(_ context.Context, request provider.Request) (<-chan provider.StreamEvent, error) {
		if summaryTestRequestEstimate(t, request)+request.MaxOutputTokens+contextpolicy.SafetyMargin(policy.ContextWindowTokens) > policy.ContextWindowTokens {
			t.Fatal("selected prefix exceeds the input budget")
		}
		requests = append(requests, request)
		return summaryEvents("checkpoint"), nil
	})
	_, details, err := generator.GenerateSummaryWithDetails(t.Context(), sessioncompaction.Preparation{CompactedHead: history})
	if err != nil || details.Batches < 2 || details.Batches != len(requests) {
		t.Fatalf("batches=%d dispatched=%d error=%v", details.Batches, len(requests), err)
	}
	assertCompleteSummaryTranscript(t, requests, history)
}

func TestProviderSummaryOverflowShrinksSameUnconsumedBatch(t *testing.T) {
	policy := contextpolicy.Policy{ContextWindowTokens: 5000, ReservedSummaryTokens: 100}
	messages := []session.Message{{Role: session.User, Content: strings.Repeat("input\n", 1800) + " FINAL_FACT"}}
	var accepted []provider.Request
	attempts := 0
	p := summaryProviderFunc(func(_ context.Context, req provider.Request) (<-chan provider.StreamEvent, error) {
		attempts++
		if len(req.Messages[len(req.Messages)-2].Content) > 5000 {
			return nil, provider.ErrContextOverflow
		}
		accepted = append(accepted, req)
		return summaryEvents("retained facts"), nil
	})
	overflows, finished := 0, 0
	g := ProviderSummaryGenerator{Provider: p, Policy: policy, Progress: func(phase string, batch, attempt int, facts map[string]any) {
		if phase == "stream_finished" {
			finished++
			wantBatch := len(accepted)
			if facts["summary_stream_failed"] == true {
				wantBatch++
			}
			if attempt != finished || batch != wantBatch {
				t.Fatalf("batch %d attempt %d finished %d accepted %d", batch, attempt, finished, len(accepted))
			}
		}
		if phase == "resizing" && facts["summary_split_reason"] == "provider_capacity" {
			overflows++
			if attempt != attempts || batch != len(accepted)+1 {
				t.Fatal("overflow was attributed to a different request")
			}
		}
	}}
	_, details, err := g.GenerateSummaryWithDetails(t.Context(), sessioncompaction.Preparation{CompactedHead: messages})
	if err != nil {
		t.Fatal(err)
	}
	if details.OverflowRetries == 0 || details.Attempts != attempts || finished != attempts || overflows != details.OverflowRetries {
		t.Fatalf("details=%+v attempts=%d", details, attempts)
	}
	assertCompleteSummaryTranscript(t, accepted, messages)
}

func TestProviderSummaryFailureOrCancellationBetweenBatchesReturnsNoCandidate(t *testing.T) {
	for _, cancelled := range []bool{false, true} {
		t.Run(fmt.Sprint(cancelled), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			failure := errors.New("second batch failed")
			p := summaryProviderFunc(func(_ context.Context, _ provider.Request) (<-chan provider.StreamEvent, error) {
				calls++
				if calls == 2 {
					if cancelled {
						cancel()
						return nil, context.Canceled
					}
					return nil, failure
				}
				return summaryEvents("intermediate candidate"), nil
			})
			summary, _, err := (ProviderSummaryGenerator{Provider: p, Policy: contextpolicy.Policy{ContextWindowTokens: 3000, ReservedSummaryTokens: 100}}).GenerateSummaryWithDetails(ctx, sessioncompaction.Preparation{CompactedHead: []session.Message{{Role: session.User, Content: strings.Repeat("long input ", 5000)}}})
			want := failure
			if cancelled {
				want = context.Canceled
			}
			if summary != "" || !errors.Is(err, want) || calls != 2 {
				t.Fatalf("summary=%q err=%v calls=%d", summary, err, calls)
			}
		})
	}
}

func TestProviderSummaryImpossiblePrefixAndPersistentOverflowAreBounded(t *testing.T) {
	for _, window := range []int64{100, 3000} {
		t.Run(fmt.Sprint(window), func(t *testing.T) {
			calls := 0
			p := summaryProviderFunc(func(context.Context, provider.Request) (<-chan provider.StreamEvent, error) {
				calls++
				return nil, provider.ErrContextOverflow
			})
			summary, _, err := (ProviderSummaryGenerator{Provider: p, Policy: contextpolicy.Policy{ContextWindowTokens: window, ReservedSummaryTokens: 100}}).GenerateSummaryWithDetails(t.Context(), sessioncompaction.Preparation{CompactedHead: []session.Message{{Role: session.User, Content: "fact"}}})
			if err == nil || summary != "" || calls > 8 || window == 100 && calls != 0 {
				t.Fatalf("summary=%q err=%v calls=%d", summary, err, calls)
			}
		})
	}
}

type summaryPreparedProvider struct {
	prepared  []*summaryPrepared
	failClose bool
}
type summaryPrepared struct {
	request provider.Request
	closed  bool
	owner   *summaryPreparedProvider
}

func (p *summaryPreparedProvider) Stream(context.Context, provider.Request) (<-chan provider.StreamEvent, error) {
	panic("must stream the prepared request")
}
func (p *summaryPreparedProvider) PrepareRequest(_ context.Context, req provider.Request) (provider.PreparedRequest, error) {
	h := &summaryPrepared{request: req, owner: p}
	p.prepared = append(p.prepared, h)
	return h, nil
}
func (p *summaryPrepared) Stream(context.Context) (<-chan provider.StreamEvent, error) {
	return summaryEvents("complete checkpoint"), nil
}
func (p *summaryPrepared) TokenEstimate() provider.TokenEstimate {
	e, _ := provider.GenericRequestEstimate(p.request)
	e.EstimatedInputTokens *= 2
	return e
}
func (*summaryPrepared) PayloadFingerprint() string { return "prepared-summary" }
func (p *summaryPrepared) Close() error {
	p.closed = true
	if p.owner.failClose {
		return errors.New("close failed")
	}
	return nil
}

func TestProviderSummaryUsesRenderedEstimateAndClosesEveryHandle(t *testing.T) {
	for _, failClose := range []bool{false, true} {
		t.Run(fmt.Sprint(failClose), func(t *testing.T) {
			p := &summaryPreparedProvider{failClose: failClose}
			summary, _, err := (ProviderSummaryGenerator{Provider: p, Policy: contextpolicy.Policy{ContextWindowTokens: 5000, ReservedSummaryTokens: 100}}).GenerateSummaryWithDetails(t.Context(), sessioncompaction.Preparation{CompactedHead: []session.Message{{Role: session.User, Content: strings.Repeat("complete history ", 2000)}}})
			if failClose && (err == nil || summary != "") || !failClose && err != nil {
				t.Fatalf("summary=%q err=%v", summary, err)
			}
			if !failClose && len(p.prepared) < 2 {
				t.Fatal("rendered estimate did not shrink the candidate")
			}
			for _, h := range p.prepared {
				if !h.closed {
					t.Fatal("prepared handle leaked")
				}
			}
		})
	}
}

func TestProviderSummaryRequestLimitNeverReturnsPartialCheckpoint(t *testing.T) {
	calls := 0
	p := summaryProviderFunc(func(context.Context, provider.Request) (<-chan provider.StreamEvent, error) {
		calls++
		return summaryEvents("facts"), nil
	})
	summary, details, err := (ProviderSummaryGenerator{Provider: p, Policy: contextpolicy.Policy{ContextWindowTokens: 1600, ReservedSummaryTokens: 100}}).GenerateSummaryWithDetails(t.Context(), sessioncompaction.Preparation{CompactedHead: []session.Message{{Role: session.User, Content: strings.Repeat("history ", 100000)}}})
	if summary != "" || err == nil || details.Attempts != maxSummaryRequests || calls != maxSummaryRequests {
		t.Fatalf("summary=%q details=%+v calls=%d err=%v", summary, details, calls, err)
	}
}

func TestProviderSummaryRejectsMissingTerminalAndEmptyOutput(t *testing.T) {
	for _, missingTerminal := range []bool{false, true} {
		t.Run(fmt.Sprint(missingTerminal), func(t *testing.T) {
			p := summaryProviderFunc(func(context.Context, provider.Request) (<-chan provider.StreamEvent, error) {
				ch := make(chan provider.StreamEvent, 1)
				if missingTerminal {
					ch <- provider.StreamEvent{Type: provider.Delta, Text: "partial"}
				} else {
					ch <- provider.StreamEvent{Type: provider.Done}
				}
				close(ch)
				return ch, nil
			})
			summary, details, err := (ProviderSummaryGenerator{RetryPolicy: providerretry.Policy{Disabled: true}, Provider: p, Policy: contextpolicy.Policy{ContextWindowTokens: 4000, ReservedSummaryTokens: 100}}).GenerateSummaryWithDetails(t.Context(), sessioncompaction.Preparation{CompactedHead: []session.Message{{Role: session.User, Content: "facts"}}})
			if err == nil || summary != "" || details.Attempts != 1 {
				t.Fatalf("summary=%q details=%+v err=%v", summary, details, err)
			}
			if missingTerminal && !errors.Is(err, provider.ErrStreamMissingTerminal) {
				t.Fatalf("classification=%v", err)
			}
		})
	}
}

func TestSummaryRequiresSuccessfulTerminalForEveryBatch(t *testing.T) {
	for _, reason := range []string{"end_turn", "stop", "model_context_window_exceeded", "pause_turn", "refusal", "unknown", "new_reason", "error", "content_filter", "cancelled"} {
		t.Run(reason, func(t *testing.T) {
			calls := 0
			wire := summaryProviderFunc(func(context.Context, provider.Request) (<-chan provider.StreamEvent, error) {
				calls++
				terminal := "end_turn"
				if calls == 2 {
					terminal = reason
				}
				events := make(chan provider.StreamEvent, 2)
				events <- provider.StreamEvent{Type: provider.Delta, Text: "candidate"}
				events <- provider.StreamEvent{Type: provider.Done, Reason: terminal}
				close(events)
				return events, nil
			})
			policy := contextpolicy.Policy{ContextWindowTokens: 4000, ReservedSummaryTokens: 100}
			generator := ProviderSummaryGenerator{Provider: wire, Policy: policy}
			prep, err := sessioncompaction.Prepare(t.Context(), sessioncompaction.Request{Policy: policy, History: []session.Message{
				{EntryID: "source", Role: session.User, Content: strings.Repeat("old fact ", 4000)},
				{EntryID: "tail", Role: session.Assistant, Content: "tail"},
			}}, generator)
			if reason == "end_turn" || reason == "stop" {
				if err != nil || calls < 2 || prep.Result.Summary != "candidate" {
					t.Fatalf("positive control: calls=%d summary=%q err=%v", calls, prep.Result.Summary, err)
				}
			} else if calls != 2 || err == nil || prep.Result.Summary != "" || len(prep.ActiveMessages) != 0 {
				t.Fatalf("incomplete batch: calls=%d summary=%q err=%v", calls, prep.Result.Summary, err)
			}
		})
	}
}

func TestProviderSummaryRetriesOnlyFailedBatch(t *testing.T) {
	policy := contextpolicy.Policy{ContextWindowTokens: 4000, ReservedSummaryTokens: 100}
	retry := providerretry.DefaultPolicy()
	retry.BaseDelay = time.Microsecond
	retry.MaxDelay = time.Microsecond
	retry.Jitter = 0
	var accepted []provider.Request
	var failed *provider.Request
	calls := 0
	p := summaryProviderFunc(func(_ context.Context, req provider.Request) (<-chan provider.StreamEvent, error) {
		calls++
		if calls == 2 {
			snapshot := req
			failed = &snapshot
			return nil, providerretry.WithAdvice(errors.New("overload"), providerretry.Advice{Category: providerretry.Transient})
		}
		if calls == 3 && (failed.Messages[1].Content != req.Messages[1].Content || req.AttemptEpoch != failed.AttemptEpoch+1) {
			t.Fatal("failed batch changed or attempt did not advance")
		}
		accepted = append(accepted, req)
		return summaryEvents("summary"), nil
	})
	messages := []session.Message{{Role: session.User, Content: strings.Repeat("retained facts ", 4000)}}
	summary, details, err := (ProviderSummaryGenerator{Provider: p, Policy: policy, RetryPolicy: retry}).GenerateSummaryWithDetails(t.Context(), sessioncompaction.Preparation{CompactedHead: messages})
	if err != nil || summary != "summary" || details.Attempts != details.Batches+1 || failed == nil {
		t.Fatalf("summary=%q details=%+v err=%v", summary, details, err)
	}
	assertCompleteSummaryTranscript(t, accepted, messages)
}
