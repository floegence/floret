package session

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestObjectContextProjection(t *testing.T) {
	makeSnapshot := func(id, title, extra string) *ModelContextSnapshot {
		raw := `{"id":"` + id + `","goal":"` + strings.Repeat("x", 420) + `",` + extra + "}"
		return &ModelContextSnapshot{Sections: []ModelContextSection{{Key: "item", Title: title, Text: `{"$floret.object.v1":"id","value":` + raw + "}"}}}
	}
	a := makeSnapshot("a", "Item", `"drop":true,"flag":true,"n":0`)
	b := makeSnapshot("a", "Item", `"flag":false,"n":9007199254740993,"a":[],"o":{"v":0},"null":null`)
	text, parts := renderModelContextParts(a, b)
	var joined strings.Builder
	for _, part := range parts {
		joined.WriteString(part.Text)
		if strings.Contains(part.Text, "9007199254740993") && part.Key != "item" {
			t.Fatal("missing attribution")
		}
	}
	if text != joined.String() || !strings.Contains(text, `"patches":[{`) || strings.Contains(text, "goal") || !strings.Contains(text, `"unset":["drop"]`) || !strings.Contains(text, `"set":{"a":[],"flag":false,"n":9007199254740993,"null":null,"o":{"v":0}}`) {
		t.Fatalf("delta %s", text)
	}
	for _, prior := range []*ModelContextSnapshot{nil, {}, makeSnapshot("b", "Item", `"flag":true`), makeSnapshot("a", "Changed", `"flag":true`)} {
		if s := RenderModelContext(prior, b); strings.Contains(s, "patches") || !strings.Contains(s, "goal") || strings.Contains(s, "$floret") {
			t.Fatalf("expected complete baseline %s", s)
		}
	}
	history := []Message{{Role: User, Content: "start", ModelContextSnapshot: a}, {Role: User, Kind: MessageKindModelContext, ModelContextSnapshot: b}, {Role: User, Kind: MessageKindCompactionSummary, Content: "summary", ModelContextSnapshot: b}, {Role: User, Kind: MessageKindModelContext, ModelContextSnapshot: &ModelContextSnapshot{}}, {Role: User, Kind: MessageKindModelContext, ModelContextSnapshot: b}}
	raw, _ := json.Marshal(history)
	var loaded []Message
	if err := json.Unmarshal(raw, &loaded); err != nil {
		t.Fatal(err)
	}
	got, _, err := ProjectProviderHistory(loaded, "")
	if err != nil || len(got) != 7 || got[2].Content != text || got[4].Content != RenderModelContext(nil, b) || got[6].Content != RenderModelContext(&ModelContextSnapshot{}, b) {
		t.Fatalf("reopen %v %+v", err, got)
	}
	var visited []Message
	VisitProviderHistory(history, func(m Message) { visited = append(visited, m) })
	if !reflect.DeepEqual(got, visited) {
		t.Fatal("estimate and projection disagree")
	}
}

func TestObjectProjectionChoosesCompleteEnvelope(t *testing.T) {
	snap := func(s string) *ModelContextSnapshot {
		return &ModelContextSnapshot{Sections: []ModelContextSection{{Key: "x", Title: "X", Text: s}}}
	}
	for _, prefix := range []string{``, `{"$floret.object.v2":"id","value":`, `{"$floret.object.v1":"id","value":`} {
		value := func(id string) string {
			raw := `{"id":"x","s":"` + id + `"}`
			if prefix != "" {
				return prefix + raw + "}"
			}
			return raw
		}
		got := RenderModelContext(snap(value("a")), snap(value("b")))
		if strings.Contains(got, "patches") || prefix != "" && strings.Contains(prefix, "v2") && !strings.Contains(got, "v2") {
			t.Fatal(got)
		}
	}
	raw := `{"id":"row","goal":"` + strings.Repeat("g", 400) + `"`
	row := func(tail string) *ModelContextSnapshot {
		section, err := NewObjectContextV1("x", "X", "id", []byte(raw+tail+"}"))
		if err != nil {
			t.Fatal(err)
		}
		return snap(section.Text)
	}
	got := RenderModelContext(row(`,"z":false,"a":null`), row(""))
	if !strings.Contains(got, `"unset":["a","z"]`) || strings.Contains(got, `"set":`) {
		t.Fatal(got)
	}
}
