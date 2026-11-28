package sessiontree

// CanonicalLifecycle reduces turn markers once. Both lifecycle presentation and
// the derived query index use this authority; engine observations never advance it.
type CanonicalLifecycle struct {
	Status       string
	LatestTurnID string
	Recoverable  bool
	started      map[string]bool
	terminal     map[string]bool
	baseStarted  map[string]bool
	baseTerminal map[string]bool
}

func (l *CanonicalLifecycle) Observe(entry Entry, active bool) {
	_ = l.observe(entry, active, nil)
}

func (l CanonicalLifecycle) summary() CanonicalLifecycle {
	return CanonicalLifecycle{Status: l.Status, LatestTurnID: l.LatestTurnID, Recoverable: l.Recoverable}
}

func (l *CanonicalLifecycle) observe(entry Entry, active bool, unfinished func(string) (bool, error)) error {
	if l.Status == "" {
		l.Status = "idle"
	}
	if entry.Type != EntryTurnMarker || entry.TurnStatus == "" {
		return nil
	}
	if unfinished == nil && l.started == nil {
		l.started = map[string]bool{}
		l.terminal = map[string]bool{}
	}
	if entry.TurnID != "" {
		l.LatestTurnID = entry.TurnID
	}
	switch entry.TurnStatus {
	case TurnStarted:
		if unfinished == nil {
			l.started[entry.TurnID] = true
		}
		l.Status = "interrupted"
		if active {
			l.Status = "running"
		}
		l.Recoverable = !active
	case TurnCompleted, TurnWaiting, TurnFailed, TurnAborted:
		if unfinished == nil {
			l.terminal[entry.TurnID] = true
		}
		l.Recoverable = false
		switch entry.TurnStatus {
		case TurnCompleted:
			l.Status = "completed"
		case TurnWaiting:
			l.Status = "waiting"
		case TurnFailed:
			l.Status = "failed"
		case TurnAborted:
			l.Recoverable = entry.Metadata["recoverable"] == "true" || entry.Metadata[TurnFailureCodeMetadataKey] == TurnFailureInterrupted
			l.Status = "cancelled"
			if l.Recoverable {
				l.Status = "interrupted"
			}
		}
	}
	if l.LatestTurnID == "" || entry.TurnID != "" && (entry.TurnStatus == TurnStarted || entry.TurnStatus == TurnWaiting || terminalTurnMarker(entry.TurnStatus)) {
		return nil
	}
	open := (l.started[l.LatestTurnID] || l.baseStarted[l.LatestTurnID]) && !(l.terminal[l.LatestTurnID] || l.baseTerminal[l.LatestTurnID])
	if unfinished != nil {
		var err error
		open, err = unfinished(l.LatestTurnID)
		if err != nil {
			return err
		}
	}
	if open {
		l.Status = "interrupted"
		if active {
			l.Status = "running"
		}
		l.Recoverable = !active
	}
	return nil
}

func (l CanonicalLifecycle) transactionCopy() CanonicalLifecycle {
	if l.baseStarted != nil {
		started, terminal := make(map[string]bool, len(l.started)), make(map[string]bool, len(l.terminal))
		for id, value := range l.started {
			started[id] = value
		}
		for id, value := range l.terminal {
			terminal[id] = value
		}
		l.started, l.terminal = started, terminal
		return l
	}
	l.baseStarted, l.baseTerminal = l.started, l.terminal
	l.started, l.terminal = nil, nil
	return l
}

func (l *CanonicalLifecycle) installTransaction() {
	if l.baseStarted == nil {
		return
	}
	for id, value := range l.started {
		l.baseStarted[id] = value
	}
	for id, value := range l.terminal {
		l.baseTerminal[id] = value
	}
	l.started, l.terminal = l.baseStarted, l.baseTerminal
	l.baseStarted, l.baseTerminal = nil, nil
}

func DeriveCanonicalLifecycle(path []Entry, active bool) CanonicalLifecycle {
	result := CanonicalLifecycle{Status: "idle"}
	for _, entry := range path {
		result.Observe(entry, active)
	}
	return result
}
