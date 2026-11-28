package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/floegence/floret/v7/config"
	"github.com/floegence/floret/v7/florettest"
	"github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/runtime"
	"github.com/floegence/floret/v7/storage"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if len(os.Args) != 2 {
		log.Fatal("expected entrance path")
	}
	host, err := runtime.Open(ctx, runtime.Options{Storage: storage.ThreadSQLite(os.Args[1])})
	if err != nil {
		log.Fatal(err)
	}
	gateway := florettest.NewScriptedGateway(provider.Identity{Provider: "test", Model: "reading", StateCompatibilityKey: "test:reading"}, provider.Capabilities{Reasoning: provider.ReasoningUnsupported}, florettest.Step{Events: []provider.Event{{Type: provider.EventDelta, Text: "published answer"}, {Type: provider.EventDone, Reason: "stop"}}})
	agent, err := runtime.NewAgent(config.AgentConfig{Profile: config.AgentProfile{ID: "reader", Name: "Reader"}, SystemPrompt: "Answer.", Context: config.ContextPolicy{ContextWindowTokens: config.DefaultContextWindowTokens}}, gateway)
	if err != nil {
		log.Fatal(err)
	}
	service, err := host.ThreadService(runtime.AgentFactoryFunc(func(context.Context, runtime.AgentRequest) (*runtime.Agent, error) { return agent, nil }))
	if err != nil {
		log.Fatal(err)
	}
	created, err := service.Create(ctx, runtime.CreateThreadInput{RequestKey: "fixture"})
	if err != nil {
		log.Fatal(err)
	}
	sub, err := service.Subscribe(ctx)
	if err != nil {
		log.Fatal(err)
	}
	if _, err := service.Send(ctx, runtime.SendInput{ThreadID: created.ThreadID, Input: runtime.UserInput{Text: strings.Repeat("canonical source ", 512)}, RequestKey: "send"}); err != nil {
		log.Fatal(err)
	}
	for {
		view, err := sub.Next(ctx)
		if err != nil {
			log.Fatal(err)
		}
		if view.ThreadID != created.ThreadID || view.LastOutcome == nil || view.Activity != runtime.ThreadActivityIdle {
			continue
		}
		if *view.LastOutcome != runtime.TurnOutcomeCompleted || len(view.Items) < 2 || view.Items[len(view.Items)-1].Text != "published answer" {
			log.Fatal("released run did not settle with expected answer")
		}
		break
	}
	sub.Close()
	if err := host.Shutdown(ctx); err != nil {
		log.Fatal(err)
	}
	fmt.Println(created.ThreadID)
}
