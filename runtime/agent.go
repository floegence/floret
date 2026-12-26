package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/floegence/floret/v7/internal/engine"
	"strings"
	"time"

	"github.com/floegence/floret/v7/config"
	"github.com/floegence/floret/v7/provider"
	"github.com/floegence/floret/v7/tools"
)

// Agent is an immutable assistant persona and execution-capability snapshot.
// It contains no durable conversation identity or storage ownership.
type Agent struct {
	executionGate       func() error
	goalsEnabled        bool
	userInputDisabled   bool
	builtinToolNames    BuiltinToolNames
	steering            *engine.SteeringControl
	turnHooks           *TurnHooks
	parentEventReview   func(context.Context, ThreadExecutionTarget) (bool, error)
	inboxReview         func(context.Context, ThreadExecutionTarget) (bool, error)
	configuration       config.AgentConfig
	gateway             provider.Gateway
	tools               *tools.Registry
	effectAuthorization EffectAuthorizationGate
	eventSink           EventSink
	toolSurface         ToolSurfaceProvider
	idGenerator         func(string) string
	providerRetryPolicy ProviderRetryPolicy

	providerRequestTimeoutPolicy ProviderRequestTimeoutPolicy

	loopLimits           LoopLimits
	runLabels            RunLabels
	capabilities         CapabilityOptions
	backgroundCompaction bool
	threadTitleMode      ThreadTitleMode
	subAgentRunTimeout   time.Duration
	manualCompactions    ManualCompactionSource
}

// AgentOption configures one immutable Agent capability at construction time.
type AgentOption struct {
	category string
	apply    func(*agentBuilder) error
}

type agentBuilder struct {
	agent *Agent
	seen  map[string]struct{}
}

// NewAgent validates and snapshots one provider-neutral Agent configuration.
func NewAgent(configuration config.AgentConfig, gateway provider.Gateway, options ...AgentOption) (*Agent, error) {
	if err := configuration.Validate(); err != nil {
		return nil, fmt.Errorf("agent config: %w", err)
	}
	if gateway == nil {
		return nil, errors.New("agent provider gateway is required")
	}
	if err := gateway.Identity().Validate(); err != nil {
		return nil, fmt.Errorf("agent provider identity: %w", err)
	}
	capabilities := gateway.Capabilities()
	if err := capabilities.Validate(); err != nil {
		return nil, fmt.Errorf("agent provider capabilities: %w", err)
	}
	if capabilities.AttachmentPayload == provider.AttachmentExpanded {
		if _, ok := gateway.(provider.RequestPreparer); !ok {
			return nil, errors.New("expanded provider attachments require request preparation")
		}
	}
	builder := agentBuilder{
		agent: &Agent{
			configuration:   cloneAgentConfig(configuration),
			gateway:         gateway,
			tools:           tools.NewRegistry(),
			threadTitleMode: ThreadTitleModeHostOwned,
		},
		seen: make(map[string]struct{}, len(options)),
	}
	for index, option := range options {
		if option.category == "" || option.apply == nil {
			return nil, fmt.Errorf("agent option %d is invalid", index)
		}
		if _, exists := builder.seen[option.category]; exists {
			return nil, fmt.Errorf("agent option category %q is duplicated", option.category)
		}
		if err := option.apply(&builder); err != nil {
			return nil, fmt.Errorf("agent option %d: %w", index, err)
		}
		builder.seen[option.category] = struct{}{}
	}
	if builder.agent.builtinToolNames.AskUser != "" {
		for _, definition := range builder.agent.tools.Definitions() {
			if definition.Name == builder.agent.builtinToolNames.AskUser || builder.agent.goalsEnabled && (definition.Name == builder.agent.builtinToolNames.Goal || definition.Name == "goal") {
				return nil, fmt.Errorf("tool name %q is reserved for engine ownership", definition.Name)
			}
		}
	}
	if err := validateAgentPolicies(builder.agent); err != nil {
		return nil, err
	}
	builder.agent.tools.Seal()
	return builder.agent, nil
}

// Config returns a detached copy of the Agent's persona and model policy.
func (agent *Agent) Config() config.AgentConfig {
	if agent == nil {
		return config.AgentConfig{}
	}
	return cloneAgentConfig(agent.configuration)
}

// ProviderIdentity returns the immutable identity declared by the Gateway.
func (agent *Agent) ProviderIdentity() provider.Identity {
	if agent == nil || agent.gateway == nil {
		return provider.Identity{}
	}
	return agent.gateway.Identity()
}

// ToolDefinitions returns detached provider-visible definitions for the
// Agent's static tool snapshot.
func (agent *Agent) ToolDefinitions() []tools.ToolDefinition {
	if agent == nil || agent.tools == nil {
		return nil
	}
	return agent.tools.Definitions()
}

// WithAgentTools snapshots static local tools for every execution by the Agent.
func WithAgentTools(items ...tools.Tool) AgentOption {
	return AgentOption{category: "tools", apply: func(builder *agentBuilder) error {
		registry, err := tools.NewRegistryE(items...)
		if err != nil {
			return err
		}
		builder.agent.tools = registry
		return nil
	}}
}

// WithAgentHostedTools freezes provider-native tools for every execution by the
// Agent. It is mutually exclusive with WithAgentDynamicToolSurface. Hosted tools
// are never dispatched through the local tool registry.
func WithAgentHostedTools(definitions ...provider.HostedToolDefinition) AgentOption {
	return AgentOption{category: "dynamic_tool_surface", apply: func(builder *agentBuilder) error {
		seen := make(map[string]bool, len(definitions))
		for _, definition := range definitions {
			if strings.TrimSpace(definition.Name) == "" || strings.TrimSpace(definition.Type) == "" || seen[definition.Name] {
				return errors.New("hosted tool names and types must be nonempty and names unique")
			}
			seen[definition.Name] = true
		}
		raw, err := json.Marshal(definitions)
		if err != nil {
			return fmt.Errorf("hosted tools must contain JSON values: %w", err)
		}
		builder.agent.toolSurface = func(context.Context, ToolSurfaceRequest) (ToolSurface, error) {
			var snapshot []provider.HostedToolDefinition
			if err := json.Unmarshal(raw, &snapshot); err != nil {
				return ToolSurface{}, err
			}
			return ToolSurface{HostedToolDefinitions: snapshot}, nil
		}
		return nil
	}}
}

// WithAgentEffectAuthorization configures the host-owned authorization gate
// for effectful local tools.
func WithAgentEffectAuthorization(gate EffectAuthorizationGate) AgentOption {
	return AgentOption{category: "effect_authorization", apply: func(builder *agentBuilder) error {
		if gate == nil {
			return errors.New("agent effect authorization gate is required")
		}
		builder.agent.effectAuthorization = gate
		return nil
	}}
}

// WithAgentInboxReview allows one additional decision step per input batch
// before natural completion. Review must only inspect state. It receives no
// credentials, cannot resolve a waiting interaction and adds no user message.
func WithAgentInboxReview(review func(context.Context, ThreadExecutionTarget) (bool, error)) AgentOption {
	return AgentOption{category: "inbox_review", apply: func(b *agentBuilder) error {
		if review == nil {
			return errors.New("agent inbox review is required")
		}
		b.agent.inboxReview = review
		return nil
	}}
}

// WithAgentParentEventReview lets an active parent wait for delegated work
// before natural completion. The observer may inspect facts and wait with ctx.
// Returning true requests a decision only for a new pending parent receipt.
// Requests without an advancing canonical receipt fail with ErrRequestConflict.
// A suspended interaction is never reviewed. This does not wake idle parents.
func WithAgentParentEventReview(review func(context.Context, ThreadExecutionTarget) (bool, error)) AgentOption {
	return AgentOption{category: "parent_event_review", apply: func(b *agentBuilder) error {
		if review == nil {
			return errors.New("agent parent event review is required")
		}
		b.agent.parentEventReview = review
		return nil
	}}
}

// WithAgentEventSink configures runtime event observation.
func WithAgentEventSink(sink EventSink) AgentOption {
	return AgentOption{category: "event_sink", apply: func(builder *agentBuilder) error {
		if sink == nil {
			return errors.New("agent event sink is required")
		}
		builder.agent.eventSink = sink
		return nil
	}}
}

// WithAgentDynamicToolSurface configures the product-neutral per-step tool
// surface source.
func WithAgentDynamicToolSurface(surface ToolSurfaceProvider) AgentOption {
	return AgentOption{category: "dynamic_tool_surface", apply: func(builder *agentBuilder) error {
		if surface == nil {
			return errors.New("agent dynamic tool surface is required")
		}
		builder.agent.toolSurface = surface
		return nil
	}}
}

// WithAgentIDGenerator configures deterministic non-domain correlation IDs.
func WithAgentIDGenerator(generator func(string) string) AgentOption {
	return AgentOption{category: "id_generator", apply: func(builder *agentBuilder) error {
		if generator == nil {
			return errors.New("agent id generator is required")
		}
		builder.agent.idGenerator = generator
		return nil
	}}
}

// WithAgentLoopLimits configures provider-loop safety limits.
func WithAgentLoopLimits(limits LoopLimits) AgentOption {
	return AgentOption{category: "loop_limits", apply: func(builder *agentBuilder) error {
		builder.agent.loopLimits = limits
		return nil
	}}
}

// WithAgentRunLabels snapshots provider-neutral correlation labels and opaque
// host execution context for every run executed by the Agent.
func WithAgentRunLabels(labels RunLabels) AgentOption {
	return AgentOption{category: "run_labels", apply: func(builder *agentBuilder) error {
		builder.agent.runLabels = cloneRunLabels(labels)
		return nil
	}}
}

// WithAgentCapabilities configures product-neutral capability sources.
func WithAgentCapabilities(capabilities CapabilityOptions) AgentOption {
	return AgentOption{category: "capabilities", apply: func(builder *agentBuilder) error {
		capabilities.SkillSources = append([]string(nil), capabilities.SkillSources...)
		builder.agent.capabilities = capabilities
		return nil
	}}
}

// WithAgentBackgroundCompaction allows one speculative, text-only summary
// request per run near the automatic threshold. Opt in only for gateways that
// support concurrent calls and whose authorization holds for the entire run.
// A discarded request can still incur provider charges.
func WithAgentBackgroundCompaction() AgentOption {
	return AgentOption{category: "background_compaction", apply: func(builder *agentBuilder) error {
		builder.agent.backgroundCompaction = true
		return nil
	}}
}

// WithAgentThreadTitleMode configures host-owned or provider-owned titles.
func WithAgentThreadTitleMode(mode ThreadTitleMode) AgentOption {
	return AgentOption{category: "thread_title_mode", apply: func(builder *agentBuilder) error {
		builder.agent.threadTitleMode = mode
		return nil
	}}
}

// WithAgentSubAgentTimeout bounds one child execution.
func WithAgentSubAgentTimeout(timeout time.Duration) AgentOption {
	return AgentOption{category: "subagent_timeout", apply: func(builder *agentBuilder) error {
		builder.agent.subAgentRunTimeout = timeout
		return nil
	}}
}

// WithAgentManualCompactions configures host-owned manual compaction requests
// that are polled at safe points during each turn executed by the Agent.
func WithAgentManualCompactions(source ManualCompactionSource) AgentOption {
	return AgentOption{category: "manual_compactions", apply: func(builder *agentBuilder) error {
		if source == nil {
			return errors.New("agent manual compaction source is required")
		}
		builder.agent.manualCompactions = source
		return nil
	}}
}

func validateAgentPolicies(agent *Agent) error {
	if agent.loopLimits.MaxEmptyProviderRetries < 0 || agent.loopLimits.NoProgressLimit < 0 || agent.loopLimits.DuplicateToolLimit < 0 || agent.loopLimits.WallTime < 0 {
		return errors.New("agent loop limits cannot be negative")
	}
	if agent.subAgentRunTimeout < 0 {
		return errors.New("agent SubAgent timeout cannot be negative")
	}
	mode, err := normalizeThreadTitleMode(agent.threadTitleMode)
	if err != nil {
		return err
	}
	agent.threadTitleMode = mode
	return nil
}

func cloneAgentConfig(configuration config.AgentConfig) config.AgentConfig {
	return config.AgentConfig{
		Profile:      configuration.Profile,
		SystemPrompt: configuration.SystemPrompt,
		Context:      configuration.Context,
		Reasoning:    configuration.Reasoning,
	}
}

// WithAgentGoals enables canonical thread goals and natural-stop reflection.
func WithAgentGoals() AgentOption {
	return AgentOption{category: "goals", apply: func(builder *agentBuilder) error { builder.agent.goalsEnabled = true; return nil }}
}

// WithAgentUserInput controls the engine-owned ask-user capability for new
// executions. Input is enabled by default. Disabling it omits the definition
// and projector without rewriting historical interactions or tool exchanges.
// Existing frozen Turn surfaces remain unchanged unless the host opts into
// RefreshProviderSurface through WithAgentDynamicToolSurface.
func WithAgentUserInput(enabled bool) AgentOption {
	return AgentOption{category: "user_input", apply: func(builder *agentBuilder) error {
		builder.agent.userInputDisabled = !enabled
		return nil
	}}
}
