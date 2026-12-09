package toolrender

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestGoogleInteractionsOrdersFunctionParameters(t *testing.T) {
	input := []byte(`{"type":"function","name":"lookup","parameters":{"type":"object","properties":{"second":{"type":"string"},"first":{"type":"string"}},"required":["second","first"]}}`)
	ordered, err := OrderTool("google_interactions", input)
	if err != nil {
		t.Fatal(err)
	}
	var function struct {
		Type       string          `json:"type"`
		Parameters json.RawMessage `json:"parameters"`
	}
	if err := json.Unmarshal(ordered, &function); err != nil {
		t.Fatal(err)
	}
	if function.Type != "function" {
		t.Fatalf("tool type = %q", function.Type)
	}
	var schema struct {
		Properties json.RawMessage `json:"properties"`
	}
	if err := json.Unmarshal(function.Parameters, &schema); err != nil {
		t.Fatal(err)
	}
	if got := string(schema.Properties); got != `{"second":{"type":"string"},"first":{"type":"string"}}` {
		t.Fatalf("ordered properties = %s", got)
	}
	if string(ordered) == string(input) || !strings.Contains(string(ordered), `"name":"lookup"`) {
		t.Fatalf("unexpected Google function schema: %s", ordered)
	}
}
