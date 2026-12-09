package provider

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/floegence/floret/v7/internal/provider/catalog"
)

func TestNewGoogleInteractionsUsesNativeStatelessEndpoint(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1beta/interactions" {
			t.Errorf("path = %q", r.URL.Path)
		}
		if r.Header.Get("x-goog-api-key") != "google-public-key" {
			t.Errorf("x-goog-api-key = %q", r.Header.Get("x-goog-api-key"))
		}
		if r.Header.Get("Authorization") != "" {
			t.Errorf("unexpected Authorization header %q", r.Header.Get("Authorization"))
		}
		var body struct {
			Model            string `json:"model"`
			Store            bool   `json:"store"`
			Stream           bool   `json:"stream"`
			GenerationConfig struct {
				MaxOutputTokens int64 `json:"max_output_tokens"`
			} `json:"generation_config"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if body.Model != "gemini-3.8-flash" || body.Store || !body.Stream || body.GenerationConfig.MaxOutputTokens != 1234 {
			t.Errorf("native request = %#v", body)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintln(w, `data: {"event_type":"interaction.completed","interaction":{"id":"interaction-public-1","status":"completed","steps":[{"type":"model_output","content":[{"type":"text","text":"native response"}]}]}}`)
		_, _ = fmt.Fprintln(w)
	}))
	defer server.Close()

	gateway, err := NewGoogleInteractions(GoogleInteractionsOptions{
		Model: "gemini-3.8-flash", BaseURL: server.URL + "/v1beta", APIKey: "google-public-key",
		StateCompatibilityKey: "google-account-v1", HTTPClient: server.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if identity := gateway.Identity(); identity.Provider != catalog.ProviderGoogle || identity.Model != "gemini-3.8-flash" {
		t.Fatalf("identity = %#v", identity)
	}
	capabilities := gateway.Capabilities()
	if capabilities.Reasoning != ReasoningSupported || capabilities.ReasoningCapability.Kind != "effort" || capabilities.ReasoningCapability.DefaultLevel != "" || capabilities.ReasoningCapability.DisableSupported {
		t.Fatalf("Google model reasoning capability = %#v", capabilities)
	}
	if capabilities.AttachmentPayload != AttachmentDescriptors {
		t.Fatalf("Google attachment capability = %q", capabilities.AttachmentPayload)
	}
	stream, err := gateway.Stream(context.Background(), Request{
		RunID: "google-public-run", PromptScopeID: "google-public-run", MaxOutputTokens: 1234,
		Messages: []Message{{Role: RoleUser, Text: "hello"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var text string
	var done bool
	for event := range stream {
		if event.Type == EventDelta {
			text += event.Text
		}
		if event.Type == EventDone {
			done = true
		}
		if event.Type == EventError {
			t.Fatalf("gateway event = %#v", event)
		}
	}
	if text != "native response" || !done {
		t.Fatalf("text = %q, done = %v", text, done)
	}
}
