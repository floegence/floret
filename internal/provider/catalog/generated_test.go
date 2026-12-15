package catalog

import (
	"slices"
	"testing"

	"github.com/floegence/floret/v7/internal/provider"
)

func TestCurrentAgentCatalog(t *testing.T) {
	for _, tc := range []struct {
		provider, model string
		image           bool
	}{
		{ProviderOpenAI, "gpt-6-astra", true}, {ProviderOpenAI, "gpt-5.6-sol", true},
		{ProviderAnthropic, "claude-fable-5-1", true}, {ProviderGoogle, "gemini-3.8-flash", true},
		{ProviderAnthropic, "claude-fable-5-2", true},
		{ProviderGoogle, "gemini-4-carbon", true},
		{ProviderGoogle, "gemini-pro-latest", true},
		{ProviderMoonshot, "kimi-k3", true},
		{ProviderMoonshot, "kimi-k3.1-pro", true}, {ProviderMoonshot, "kimi-k3.1-pro-highspeed", true},
		{ProviderChatGLM, "glm-5.3-flash", true}, {ProviderChatGLM, "glm-5.4", true},
		{ProviderChatGLM, "glm-5.3-flashx-legal", true}, {ProviderChatGLM, "glm-4-32b-0414-128k", false},
		{ProviderQwen, "qwen4-max", true}, {ProviderQwen, "qwen4-35b-a3b", true},
		{ProviderDeepSeek, "deepseek-flash", true}, {ProviderDeepSeek, "deepseek-v4-flash", true},
		{ProviderDeepSeek, "deepseek-v4-flash-vision-exp", true}, {ProviderDeepSeek, "deepseek-v4-pro", false}, {ProviderQwen, "qwen3.8-max", true},
		{ProviderXAI, "grok-4.6", true}, {ProviderGroq, "qwen/qwen3.8-27b", true},
	} {
		t.Run(tc.provider+"/"+tc.model, func(t *testing.T) {
			model, ok := FindModel(tc.provider, tc.model)
			if !ok {
				t.Fatal("current agent model missing")
			}
			if slices.Contains(model.Input, "image") != tc.image {
				t.Fatalf("input = %v", model.Input)
			}
		})
	}
	for pid, ids := range map[string][]string{
		ProviderOpenAI:    {"gpt-5.2-mini", "gpt-realtime-2.1", "gpt-6.1-sol", "gpt-6.1-terra", "gpt-6.2-astra", "gpt-6.2-sol", "gpt-6.2-astra-healthcare", "gpt-6.2-sol-healthcare", "gpt-6.3-astra", "gpt-6.3-astra-healthcare", "gpt-6-luna-healthcare", "gpt-6.1-terra-healthcare"},
		ProviderAnthropic: {"claude-opus-4-5", "claude-opus-4-5-20251101"},
		ProviderMoonshot:  {"kimi-k2.6", "kimi-k2.7-code", "kimi-k2.7-code-highspeed", "kimi-k2.6-thinking", "kimi-k2.5"},
		ProviderGoogle:    {"gemini-4-argon", "gemini-3.1-flash-preview", "gemini-3.1-flash-live-preview"},
		ProviderGroq:      {"qwen/qwen3.6-27b", "qwen/qwen3-32b", "llama-3.3-70b-versatile"},
		ProviderQwen:      {"qwen3.5-plus", "deepseek-v4-flash-0731"},
	} {
		for _, id := range ids {
			if SupportsModel(pid, id) {
				t.Errorf("unexpected model %s/%s", pid, id)
			}
		}
	}
}

func TestCurrentReasoningBoundaries(t *testing.T) {
	for _, tc := range []struct {
		provider, model string
		allowed, denied provider.ReasoningLevel
	}{
		{ProviderOpenAI, "gpt-6-astra", provider.ReasoningLevelMax, provider.ReasoningLevelOff},
		{ProviderGoogle, "gemini-3.8-flash", provider.ReasoningLevelLow, provider.ReasoningLevelMinimal},
		{ProviderGoogle, "gemini-4-hydrogen", provider.ReasoningLevelMedium, provider.ReasoningLevelOff},
		{ProviderChatGLM, "glm-5.4", provider.ReasoningLevelMax, provider.ReasoningLevelOff},
		{ProviderChatGLM, "glm-5.3-flashx-legal", provider.ReasoningLevelLow, provider.ReasoningLevelOff},
		{ProviderQwen, "qwen4-max", provider.ReasoningLevelXHigh, provider.ReasoningLevelMedium},
		{ProviderQwen, "qwen4-35b-a3b", provider.ReasoningLevelOff, provider.ReasoningLevelMax},
		{ProviderGoogle, "gemini-4-carbon", provider.ReasoningLevelHigh, provider.ReasoningLevelOff},
		{ProviderAnthropic, "claude-fable-5-2", provider.ReasoningLevelXHigh, provider.ReasoningLevelOff},
		{ProviderChatGLM, "glm-5.2", provider.ReasoningLevelOff, provider.ReasoningLevelLow},
		{ProviderXAI, "grok-4.3", provider.ReasoningLevelHigh, provider.ReasoningLevelXHigh},
		{ProviderXAI, "grok-4.5", provider.ReasoningLevelHigh, provider.ReasoningLevelXHigh},
		{ProviderMoonshot, "kimi-k3", provider.ReasoningLevelMax, provider.ReasoningLevelOff},
		{ProviderMoonshot, "kimi-k3.1-pro", provider.ReasoningLevelMax, provider.ReasoningLevelOff},
		{ProviderMoonshot, "kimi-k3.1-pro-highspeed", provider.ReasoningLevelLow, provider.ReasoningLevelOff},
		{ProviderChatGLM, "glm-5.3", provider.ReasoningLevelMax, provider.ReasoningLevelOff},
	} {
		model, ok := FindModel(tc.provider, tc.model)
		if !ok {
			t.Errorf("missing model %s/%s", tc.provider, tc.model)
			continue
		}
		if !model.Reasoning.SupportsLevel(tc.allowed) || model.Reasoning.SupportsLevel(tc.denied) {
			t.Errorf("%s/%s: invalid reasoning capability: %+v", tc.provider, tc.model, model.Reasoning)
		}
	}
}

func TestMoonshotK31CatalogLimits(t *testing.T) {
	for _, id := range []string{"kimi-k3.1-pro", "kimi-k3.1-pro-highspeed"} {
		model, ok := FindModel(ProviderMoonshot, id)
		if !ok || model.ContextWindow != 1048576 || model.MaxTokens != 1048576 || model.Reasoning.DefaultLevel != provider.ReasoningLevelMax {
			t.Fatalf("invalid reviewed model %s: %+v", id, model)
		}
	}
}

func TestGemini4ForegroundCapabilities(t *testing.T) {
	for _, id := range []string{"gemini-4-neon", "gemini-4-hydrogen"} {
		model, ok := FindModel(ProviderGoogle, id)
		if !ok || model.ContextWindow != 1048576 || model.MaxTokens != 65536 || !slices.Equal(model.Input, []string{"text", "image"}) {
			t.Fatalf("%s foreground limits/modalities: %+v", id, model)
		}
		levels := []provider.ReasoningLevel{provider.ReasoningLevelLow, provider.ReasoningLevelMedium, provider.ReasoningLevelHigh, provider.ReasoningLevelXHigh}
		if !slices.Equal(model.Reasoning.SupportedLevels, levels) || model.Reasoning.DefaultLevel != provider.ReasoningLevelHigh || model.Reasoning.SupportsLevel(provider.ReasoningLevelOff) {
			t.Fatalf("%s thinking controls: %+v", id, model.Reasoning)
		}
	}
}

func TestGoogleCatalogReasoningMatchesInteractionsControls(t *testing.T) {
	for _, test := range []struct {
		model, kind  string
		defaultLevel provider.ReasoningLevel
		levels       []provider.ReasoningLevel
		disable      bool
	}{
		{"gemini-3.8-flash", provider.ReasoningKindEffort, "", []provider.ReasoningLevel{"low", "medium", "high"}, false},
		{"gemini-4-neon", provider.ReasoningKindEffort, "high", []provider.ReasoningLevel{"low", "medium", "high", "xhigh"}, false},
		{"gemini-2.5-flash-lite", provider.ReasoningKindEffort, provider.ReasoningLevelOff, []provider.ReasoningLevel{"low", "medium", "high"}, true},
	} {
		model, ok := FindModel(ProviderGoogle, test.model)
		if !ok {
			t.Fatalf("Google model %q missing", test.model)
		}
		capability := model.Reasoning
		if capability.WireShape != "google_interactions_thinking_level" || capability.Kind != test.kind || capability.DefaultLevel != test.defaultLevel || capability.DisableSupported != test.disable || !slices.Equal(capability.SupportedLevels, test.levels) || capability.SupportsBudget() {
			t.Errorf("Google model %s native reasoning = %#v", test.model, capability)
		}
	}
}
