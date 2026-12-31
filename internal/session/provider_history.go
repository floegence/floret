package session

import (
	"errors"
	"strings"
)

// HasRetryEligibleDurableInput reports whether a canonical user message can be
// replayed without depending on turn-scoped supplemental context.
func HasRetryEligibleDurableInput(message Message) bool {
	return message.Role == User && message.Kind == MessageKindNormal && (strings.TrimSpace(message.Content) != "" || len(message.Attachments) > 0 || len(message.References) > 0 || len(message.Context) > 0)
}

// ProjectProviderHistory derives the complete provider history from canonical facts.
// The returned insertion index is relative to the projected non-system history.
func ProjectProviderHistory(history []Message, supplementalAnchorEntryID string) ([]Message, int, error) {
	return projectProviderHistory(history, supplementalAnchorEntryID, true, true)
}

// ProjectPreRangeHistory reproduces the pre-v7.125 v12 content for prefix
// verification only. Never send this projection or persist it as new history.
func ProjectPreRangeHistory(history []Message) []Message {
	projected, _, _ := projectProviderHistory(history, "", false, false) // no supplemental anchor to resolve
	return projected
}

// ProjectPreObjectHistory is solely for proving a released v15 prefix.
func ProjectPreObjectHistory(history []Message) []Message {
	projected, _, _ := projectProviderHistory(history, "", true, false)
	return projected
}

func projectProviderHistory(history []Message, supplementalAnchorEntryID string, includeReadRange, objects bool) ([]Message, int, error) {
	// Reserve room for the system prefix when a private projection is reused.
	out := make([]Message, 0, len(history)+1)
	index, err := visitProviderHistory(history, supplementalAnchorEntryID, includeReadRange, objects, func(m Message) { out = append(out, m) })
	if err != nil {
		return nil, -1, err
	}
	return out, index, nil
}

// VisitProviderHistory emits exactly the same projection as ProjectProviderHistory
// without retaining an extra transcript for counts and estimates.
func VisitProviderHistory(history []Message, visit func(Message)) {
	_, _ = visitProviderHistory(history, "", true, true, visit)
}

func visitProviderHistory(history []Message, supplementalAnchorEntryID string, includeReadRange, objects bool, visit func(Message)) (int, error) {
	anchor := strings.TrimSpace(supplementalAnchorEntryID)
	insertAt := -1
	anchorMatches := 0
	count := 0
	var current *ModelContextSnapshot
	for _, original := range history {
		isAnchor := anchor != "" && original.EntryID == anchor
		if isAnchor {
			anchorMatches++
		}
		message := CloneMessage(original)
		message.Content = providerContent(message, includeReadRange)
		if message.ToolResult != nil {
			// The canonical locator was rendered once above. Token accounting of
			// this projected copy must not nest the same envelope a second time.
			message.ToolResult.OutputRef = ""
			message.ToolResult.OutputUnavailable = ""
		}
		if message.Kind == MessageKindCompactionSummary && message.ModelContextSnapshot != nil {
			current = nil
		}
		update, parts := projectContextParts(current, message.ModelContextSnapshot, objects)
		if message.ModelContextSnapshot != nil {
			current = CloneModelContext(message.ModelContextSnapshot)
		}
		if message.Kind == MessageKindModelContext && message.ModelContextSnapshot != nil {
			if update == "" {
				continue
			}
			message.Content = update
			message.ModelContextParts = parts
		}
		message.References = nil
		message.Context = nil
		message.ModelContextSnapshot = nil
		message.Activity = nil
		message.ControlSignal = nil
		visit(message)
		count++
		if message.GoalContextBaseline != "" {
			visit(Message{Role: User, Kind: MessageKindGoalContext, Content: message.GoalContextBaseline})
			count++
		}
		if isAnchor {
			insertAt = count
		}
		if update != "" && message.Kind != MessageKindModelContext {
			visit(Message{Role: User, Kind: MessageKindModelContext, Content: update, ModelContextParts: parts})
			count++
		}
	}
	if anchor != "" && anchorMatches != 1 {
		return -1, errors.New("supplemental context anchor must match exactly one canonical message")
	}
	return insertAt, nil
}
