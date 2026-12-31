package cache

import (
	"errors"
	"github.com/floegence/floret/v7/internal/session"
	"github.com/floegence/floret/v7/internal/session/artifact"
	"testing"
)

func TestRetainedPrefixUpgradeRequiresExactHistory(t *testing.T) {
	for _, tc := range []struct {
		name                                               string
		legacy, short, alterText, alterTool, reset, reject bool
	}{
		{name: "pre-range", legacy: true, reset: true}, {name: "already ranged"}, {name: "shortened", legacy: true, short: true, reject: true}, {name: "changed ordinary message", legacy: true, alterText: true, reject: true}, {name: "changed tool result", legacy: true, alterTool: true, reject: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := []session.Message{{Role: session.User, Content: "Inspect."}, {Role: session.Tool, ToolCallID: "one", Content: "saved", ToolResult: &session.ToolResultView{Truncated: true, FullOutput: &artifact.Ref{SizeBytes: 50}, OutputRef: "ref", Status: "ok"}}}
			project := func() []session.Message {
				h, _, err := session.ProjectProviderHistory(source, "")
				if err != nil {
					t.Fatal(err)
				}
				return h
			}
			old := project()
			if tc.legacy {
				old = session.ProjectPreRangeHistory(source)
			}
			store := NewMemoryStore()
			plan := lineagePlan("test", "model", "ns", "old")
			plan.ContextProjectionRevision = contextProjectionV12
			if err := ValidateCanonicalLineage(t.Context(), store, "scope", &plan, "", nil, nil, nil, old, nil); err != nil {
				t.Fatal(err)
			}
			if _, err := RecordRequest(t.Context(), store, PromptScopeRef{PromptScopeID: "scope", RunID: "old"}, 1, "test", "model", CachePolicy{}, plan); err != nil {
				t.Fatal(err)
			}
			if tc.short {
				source = source[:1]
			} else {
				if tc.alterText {
					source[0].Content += "!"
				}
				if tc.alterTool {
					source[1].Content += "!"
				}
				source = append(source, session.Message{Role: session.User, Content: "Continue."})
			}
			next := lineagePlan("test", "model", "ns", "new")
			err := ValidateCanonicalLineage(t.Context(), store, "scope", &next, "", nil, nil, nil, project(), source)
			if tc.reject {
				if !errors.Is(err, ErrContextPrefixDrift) {
					t.Fatalf("accepted drift: %v", err)
				}
				return
			}
			if err != nil || next.CanonicalLineageReset != tc.reset {
				t.Fatalf("reset=%v err=%v", next.CanonicalLineageReset, err)
			}
		})
	}
}

func TestParentMessageProjectionRevisionRetainsOnlyUnchangedHistory(t *testing.T) {
	for _, tc := range []struct {
		name       string
		changeText bool
		wantReset  bool
	}{
		{name: "unchanged history"},
		{name: "parent attribution changed", changeText: true, wantReset: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := NewMemoryStore()
			history := []session.Message{{Role: session.User, Content: "parent task", EntryID: "mission"}}
			old := lineagePlan("test", "model", "ns", "old-render")
			old.ContextProjectionRevision = contextProjectionV13
			if err := ValidateCanonicalLineage(t.Context(), store, "scope", &old, "", nil, nil, nil, history, nil); err != nil {
				t.Fatal(err)
			}
			if _, err := RecordRequest(t.Context(), store, PromptScopeRef{PromptScopeID: "scope", RunID: "old"}, 1, "test", "model", CachePolicy{}, old); err != nil {
				t.Fatal(err)
			}
			nextHistory := append([]session.Message(nil), history...)
			if tc.changeText {
				nextHistory[0].Content = "This task was delegated by your parent agent.\n\nparent task"
			}
			next := lineagePlan("test", "model", "ns", "new-render")
			if err := ValidateCanonicalLineage(t.Context(), store, "scope", &next, "", nil, nil, nil, nextHistory, nil); err != nil {
				t.Fatal(err)
			}
			if next.CanonicalLineageReset != tc.wantReset || next.ContextProjectionRevision != ContextProjectionRevision {
				t.Fatalf("lineage reset=%v revision=%q, want reset=%v revision=%q", next.CanonicalLineageReset, next.ContextProjectionRevision, tc.wantReset, ContextProjectionRevision)
			}
		})
	}
}

func TestResumeProjectionUpgradeKeepsOnlyMatchingPrefixes(t *testing.T) {
	original := session.Message{Role: session.User, Kind: session.MessageKindTurnResume, EntryID: "resume", Content: "resume"}
	duplicate := original
	duplicate.EntryID = "retry"
	for _, changed := range []bool{false, true} {
		store := NewMemoryStore()
		old := lineagePlan("test", "model", "ns", "old")
		old.ContextProjectionRevision = contextProjectionV14
		history := []session.Message{original}
		if changed {
			history = append(history, duplicate)
		}
		if err := ValidateCanonicalLineage(t.Context(), store, "scope", &old, "", nil, nil, nil, history, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := RecordRequest(t.Context(), store, PromptScopeRef{PromptScopeID: "scope", RunID: "previous"}, 1, "test", "model", CachePolicy{}, old); err != nil {
			t.Fatal(err)
		}
		next := lineagePlan("test", "model", "ns", "new")
		if err := ValidateCanonicalLineage(t.Context(), store, "scope", &next, "", nil, nil, nil, []session.Message{original}, nil); err != nil {
			t.Fatal(err)
		}
		if next.CanonicalLineageReset != changed {
			t.Fatalf("v14 history changed=%t reset=%t", changed, next.CanonicalLineageReset)
		}
	}
}

func TestObjectProjectionUpgradeProvesPriorPrefix(t *testing.T) {
	for _, variant := range []string{"plain", "declared", "altered"} {
		source := []session.Message{{Role: session.User, Content: "start"}}
		if variant != "plain" {
			section, err := session.NewObjectContextV1("row", "Row", "id", []byte(`{"id":"a"}`))
			if err != nil {
				t.Fatal(err)
			}
			source[0].ModelContextSnapshot = &session.ModelContextSnapshot{Sections: []session.ModelContextSection{section}}
		}
		store := NewMemoryStore()
		old := lineagePlan("test", "model", "ns", "old")
		old.ContextProjectionRevision = contextProjectionV15
		if err := ValidateCanonicalLineage(t.Context(), store, "scope", &old, "", nil, nil, nil, session.ProjectPreObjectHistory(source), nil); err != nil {
			t.Fatal(err)
		}
		if _, err := RecordRequest(t.Context(), store, PromptScopeRef{PromptScopeID: "scope", RunID: "previous"}, 1, "test", "model", CachePolicy{}, old); err != nil {
			t.Fatal(err)
		}
		if variant == "altered" {
			source[0].Content = "different"
		}
		history, _, err := session.ProjectProviderHistory(source, "")
		if err != nil {
			t.Fatal(err)
		}
		next := lineagePlan("test", "model", "ns", "new")
		err = ValidateCanonicalLineage(t.Context(), store, "scope", &next, "", nil, nil, nil, history, source)
		if variant == "altered" {
			if !errors.Is(err, ErrContextPrefixDrift) {
				t.Fatal(err)
			}
		} else if err != nil || next.CanonicalLineageReset != (variant == "declared") {
			t.Fatalf("%s: reset %t error %v", variant, next.CanonicalLineageReset, err)
		}
	}
}
