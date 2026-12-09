package adoption_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/floegence/floret/v7/provider"
)

func TestPublishedGoogleInteractionsGateway(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/v1beta/interactions" || request.Header.Get("x-goog-api-key") != "adoption-key" {
			t.Errorf("Google Interactions route or credential mismatch: %s %q", request.URL.Path, request.Header.Get("x-goog-api-key"))
		}
		var body struct {
			Store        bool `json:"store"`
			Stream       bool `json:"stream"`
			CacheControl struct {
				Mode string `json:"mode"`
			} `json:"cache_control"`
		}
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
			t.Error(err)
			return
		}
		if body.Store || !body.Stream || body.CacheControl.Mode != "off" {
			t.Errorf("Google Interactions request must be stateless: %+v", body)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintln(w, `data: {"event_type":"interaction.completed","interaction":{"id":"adoption-interaction","status":"completed","steps":[{"type":"model_output","content":[{"type":"text","text":"native transport"}]}]}}`)
		_, _ = fmt.Fprintln(w)
	}))
	defer server.Close()

	gateway, err := provider.NewGoogleInteractions(provider.GoogleInteractionsOptions{
		Model: "gemini-3.8-flash", BaseURL: server.URL + "/v1beta", APIKey: "adoption-key",
		StateCompatibilityKey: "adoption-google-account", HTTPClient: server.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if gateway.Identity().Provider != "google" || gateway.Identity().Model != "gemini-3.8-flash" {
		t.Fatalf("Google gateway identity = %+v", gateway.Identity())
	}
	stream, err := gateway.Stream(context.Background(), provider.Request{
		RunID: "google-adoption-run", PromptScopeID: "google-adoption-run",
		Messages: []provider.Message{{Role: provider.RoleUser, Text: "hello"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var text string
	var completed bool
	for event := range stream {
		if event.Type == provider.EventDelta {
			text += event.Text
		}
		if event.Type == provider.EventDone {
			completed = true
		}
		if event.Type == provider.EventError {
			t.Fatalf("Google gateway event = %+v", event)
		}
	}
	if text != "native transport" || !completed {
		t.Fatalf("Google gateway result = %q, completed=%v", text, completed)
	}
}
