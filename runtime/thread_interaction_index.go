package runtime

import "github.com/floegence/floret/v7/identity"

// Interaction positions and attention index the accepted actor view. Ordinary
// changes touch one control; explicit full replacement rebuilds the index once.
func (actor *threadRuntimeState) ensureInteractionIndex() {
	if actor.interactionIndex != nil && actor.indexedInteractions == len(actor.state.view.Interactions) {
		return
	}
	actor.interactionIndex = make(map[string]int, len(actor.state.view.Interactions))
	actor.interactionTurnFirst = make(map[identity.TurnID]string)
	actor.interactionAttention = AttentionSummary{}
	actor.pendingInteractionIDs = map[string]bool{}
	for index, interaction := range actor.state.view.Interactions {
		actor.interactionIndex[interaction.ID] = index
		if _, found := actor.interactionTurnFirst[interaction.TurnID]; !found {
			actor.interactionTurnFirst[interaction.TurnID] = interaction.ID
		}
		actor.countInteraction(interaction, 1)
	}
	actor.indexedInteractions = len(actor.state.view.Interactions)
}

func (actor *threadRuntimeState) countInteraction(interaction ThreadInteraction, delta int) {
	if interaction.Resolved {
		return
	}
	if delta > 0 {
		if actor.pendingInteractionIDs == nil {
			actor.pendingInteractionIDs = map[string]bool{}
		}
		actor.pendingInteractionIDs[interaction.ID] = true
	} else {
		delete(actor.pendingInteractionIDs, interaction.ID)
	}
	switch interaction.Kind {
	case ThreadInteractionApproval:
		actor.interactionAttention.ApprovalCount += delta
	case ThreadInteractionInput:
		actor.interactionAttention.InputCount += delta
	}
}

func (actor *threadRuntimeState) replaceInteractions(interactions []ThreadInteraction) {
	actor.state.view.Interactions = interactions
	actor.interactionIndex = make(map[string]int, len(interactions))
	actor.interactionTurnFirst = make(map[identity.TurnID]string)
	actor.interactionAttention = AttentionSummary{}
	actor.pendingInteractionIDs = map[string]bool{}
	for index, interaction := range interactions {
		actor.interactionIndex[interaction.ID] = index
		if _, found := actor.interactionTurnFirst[interaction.TurnID]; !found {
			actor.interactionTurnFirst[interaction.TurnID] = interaction.ID
		}
		actor.countInteraction(interaction, 1)
	}
	actor.indexedInteractions = len(interactions)
	actor.markComponents(threadInteractionsChanged)
}

func (actor *threadRuntimeState) truncateInteractions(cut int) {
	interactions := actor.state.view.Interactions
	if cut < 0 || cut > len(interactions) {
		return
	}
	for _, interaction := range interactions[cut:] {
		if actor.interactionIndex != nil {
			actor.countInteraction(interaction, -1)
		}
		if actor.interactionIndex != nil {
			delete(actor.interactionIndex, interaction.ID)
		}
		if actor.interactionTurnFirst[interaction.TurnID] == interaction.ID {
			delete(actor.interactionTurnFirst, interaction.TurnID)
		}
	}
	actor.state.view.Interactions = interactions[:cut]
	if actor.interactionIndex != nil {
		actor.indexedInteractions = cut
	} else {
		actor.indexedInteractions = 0
	}
	actor.markComponents(threadInteractionsChanged)
}

func (actor *threadRuntimeState) removeInteractionItem(interactionID, itemID string) {
	if actor.interactionItems == nil || interactionID == "" || itemID == "" {
		return
	}
	items := actor.interactionItems[interactionID]
	for index, id := range items {
		if id != itemID {
			continue
		}
		copy(items[index:], items[index+1:])
		items[len(items)-1] = ""
		items = items[:len(items)-1]
		if len(items) == 0 {
			delete(actor.interactionItems, interactionID)
		} else {
			actor.interactionItems[interactionID] = items
		}
		return
	}
}

func (actor *threadRuntimeState) installInteraction(interaction ThreadInteraction, position int) {
	actor.ensureInteractionIndex()
	if index, exists := actor.interactionIndex[interaction.ID]; exists {
		previous := actor.state.view.Interactions[index]
		if previous.Resolved && !interaction.Resolved {
			return
		}
		actor.countInteraction(previous, -1)
		actor.state.view.Interactions[index] = cloneThreadInteraction(interaction)
		if previous.TurnID != interaction.TurnID && actor.interactionTurnFirst[previous.TurnID] == previous.ID {
			delete(actor.interactionTurnFirst, previous.TurnID)
		}
		if _, found := actor.interactionTurnFirst[interaction.TurnID]; !found || index < actor.interactionIndex[actor.interactionTurnFirst[interaction.TurnID]] {
			actor.interactionTurnFirst[interaction.TurnID] = interaction.ID
		}
	} else {
		actor.state.view.Interactions = append(actor.state.view.Interactions, ThreadInteraction{})
		copy(actor.state.view.Interactions[position+1:], actor.state.view.Interactions[position:])
		actor.state.view.Interactions[position] = cloneThreadInteraction(interaction)
		for index := position; index < len(actor.state.view.Interactions); index++ {
			actor.interactionIndex[actor.state.view.Interactions[index].ID] = index
		}
		if _, found := actor.interactionTurnFirst[interaction.TurnID]; !found || position < actor.interactionIndex[actor.interactionTurnFirst[interaction.TurnID]] {
			actor.interactionTurnFirst[interaction.TurnID] = interaction.ID
		}
		actor.indexedInteractions = len(actor.state.view.Interactions)
	}
	actor.countInteraction(interaction, 1)
	actor.markComponents(threadInteractionsChanged)
}

func (actor *threadRuntimeState) normalizeRunProgress() {
	if actor.state.view.Activity != ThreadActivityActive {
		actor.state.view.RunProgress = nil
		return
	}
	actor.ensureInteractionIndex()
	actor.state.view.Attention = actor.interactionAttention
	if actor.interactionAttention.ApprovalCount != 0 || actor.interactionAttention.InputCount != 0 {
		actor.state.view.RunProgress = nil
	} else if actor.state.view.RunProgress == nil {
		actor.state.view.RunProgress = &ThreadRunProgress{Phase: ThreadRunPhasePreparing}
	}
}
