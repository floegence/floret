package provider_test

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/floegence/floret/v7/config"
	"github.com/floegence/floret/v7/provider"
)

func TestParseOpenAIModelMetadata(t *testing.T) {
	raw := json.RawMessage(`{"id":"auto/agent","display_name":"Agent","context_window":922000,"context_length":922000,"max_input_tokens":922000,"max_output_tokens":128000,"modalities":{"input":["text","image"]},"tool_call":true,"supported_parameters":["tools","reasoning"],"reasoning":true,"reasoning_levels":["low","xhigh","max","ultra"],"supported_reasoning_levels":[{"effort":"low"},{"effort":"xhigh"},{"effort":"max"},{"effort":"ultra"}]}`)
	m, err := provider.ParseOpenAIModelMetadata(raw)
	if err != nil {
		t.Fatal(err)
	}
	if m.ID != "auto/agent" || m.DisplayName != "Agent" || m.ContextWindow != 922000 || m.MaxInputTokens != 922000 || m.MaxOutputTokens != 128000 || !slices.Equal(m.InputModalities, []string{"text", "image"}) || m.SupportsTools == nil || !*m.SupportsTools {
		t.Fatalf("metadata = %+v", m)
	}
	if !m.Reasoning.SupportsLevel(config.ReasoningLevelUltra) || m.Reasoning.DisableSupported || m.Reasoning.DefaultLevel != "" {
		t.Fatalf("reasoning = %+v", m.Reasoning)
	}
	if err := m.Reasoning.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestParseOpenAIModelMetadataPreservesUnknownAndExplicitAbsence(t *testing.T) {
	m, err := provider.ParseOpenAIModelMetadata(json.RawMessage(`{"id":"plain-model"}`))
	if err != nil || m.SupportsTools != nil || m.InputModalities != nil || !m.Reasoning.IsZero() || m.ContextWindow != 0 {
		t.Fatalf("unknown metadata = %+v, %v", m, err)
	}
	m, err = provider.ParseOpenAIModelMetadata(json.RawMessage(`{"id":"text-model","tool_call":false,"reasoning":false,"modalities":{"input":["text"]}}`))
	if err != nil || m.SupportsTools == nil || *m.SupportsTools || m.Reasoning.Kind != config.ReasoningKindNone {
		t.Fatalf("explicit absence = %+v, %v", m, err)
	}
	m, err = provider.ParseOpenAIModelMetadata(json.RawMessage(`{"id":"reasoner","reasoning":true}`))
	if err != nil || !m.Reasoning.IsZero() {
		t.Fatalf("unqualified reasoning invented controls: %+v, %v", m, err)
	}
}

func TestOpenAIInventoryAcceptsOnlyRecognizedEfforts(t *testing.T) {
	for _, test := range []struct {
		raw  string
		want []config.ReasoningLevel
	}{
		{`{"id":"a","reasoning_levels":["low","ultra","persistent"]}`, []config.ReasoningLevel{"low", "ultra", "persistent"}},
		{`{"id":"a","reasoning_levels":["future","high","persistent"]}`, []config.ReasoningLevel{"high", "persistent"}},
		{`{"id":"a","supported_reasoning_levels":[{"effort":"future"},{"effort":"off"}]}`, []config.ReasoningLevel{"off"}},
		{`{"id":"a","reasoning_levels":["low","future","high"],"supported_reasoning_levels":[{"effort":"high"},{"effort":"low"}]}`, []config.ReasoningLevel{"high", "low"}},
		{`{"id":"a","reasoning_levels":["future"]}`, nil},
	} {
		t.Run(test.raw, func(t *testing.T) {
			model, err := provider.ParseOpenAIModelMetadata(json.RawMessage(test.raw))
			if err != nil {
				t.Fatal(err)
			}
			capability := model.Reasoning
			if model.ID != "a" || capability.Kind != config.ReasoningKindEffort || !slices.Equal(capability.SupportedLevels, test.want) || capability.DisableSupported != slices.Contains(test.want, config.ReasoningLevelOff) || capability.SupportsLevel("future") || capability.DefaultLevel != "" {
				t.Fatalf("unexpected model: %+v", model)
			}
			if err := capability.Validate(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestParseOpenAIModelMetadataRejectsConflictingOrInvalidFacts(t *testing.T) {
	for _, raw := range []string{
		`null`, `{}`, `{"id":"a","context_window":-1}`, `{"id":"a","context_window":100,"context_length":200}`,
		`{"id":"a","tool_call":false,"supported_parameters":["tools"]}`, `{"id":"a","max_output_tokens":"100"}`,
		`{"id":"a","reasoning":false,"reasoning_levels":["high"]}`, `{"id":"a","reasoning":false,"supported_reasoning_levels":[{"effort":"future"}]}`,
		`{"id":"a","reasoning_levels":["high","future"],"supported_reasoning_levels":[{"effort":"low"}]}`,
		`{"id":"a","reasoning_levels":["high","high"]}`, `{"id":"a","reasoning_levels":["future","future"]}`,
		`{"id":"a","reasoning_levels":["on"]}`, `{"id":"a","reasoning_levels":["default"]}`, `{"id":"a","reasoning_levels":["HIGH"]}`,
		`{"id":"a","reasoning_levels":[" low"]}`, `{"id":"a","reasoning_levels":["not valid"]}`, `{"id":"a","supported_reasoning_levels":[{}]}`,
	} {
		t.Run(raw, func(t *testing.T) {
			if _, err := provider.ParseOpenAIModelMetadata(json.RawMessage(raw)); err == nil {
				t.Fatal("invalid facts accepted")
			}
		})
	}
}

func TestParseOpenAIModelMetadataKeepsInputAndContextLimitsIndependent(t *testing.T) {
	m, err := provider.ParseOpenAIModelMetadata(json.RawMessage(`{"id":"agent","context_window":1050000,"max_input_tokens":922000,"max_output_tokens":128000}`))
	if err != nil || m.ContextWindow != 1050000 || m.MaxInputTokens != 922000 || m.MaxOutputTokens != 128000 {
		t.Fatalf("independent limits = %+v, %v", m, err)
	}
}
