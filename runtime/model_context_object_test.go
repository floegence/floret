package runtime_test

import (
	"encoding/json"
	"github.com/floegence/floret/v7/runtime"
	"strings"
	"testing"
)

func TestObjectModelContextV1(t *testing.T) {
	for _, v := range []string{`null`, `42`, `[]`, `{"id":" "}`, `{"id":1}`, `{"id":"x","id":"y"}`, `{"id":"x","o":{"a":1,"a":2}}`, `{"id":"x"}{}`, `{"id":"x","a":"` + strings.Repeat("y", 64000) + `"}`} {
		if _, err := runtime.NewObjectModelContextSectionV1("row", "Work", "id", []byte(v)); err == nil {
			t.Fatalf("accepted invalid %.30s", v)
		}
	}
	data := []byte(`{"id":"x","v":9007199254740993}`)
	s, err := runtime.NewObjectModelContextSectionV1("row", "Work", "id", data)
	if err != nil {
		t.Fatal(err)
	}
	clear(data)
	if !json.Valid([]byte(s.Text)) || !strings.Contains(s.Text, "9007199254740993") {
		t.Fatal(s)
	}
}
