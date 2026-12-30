package sessiontree

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
)

var ErrWorkProjection = errors.New("host work projection does not match the current branch")

// workProjection is the only fold of a binding, its immutable settlement and
// path-local observations. It can be seeded with just the touched bindings.
type workProjection struct {
	positions map[string]int
	works     []HostWork
}

func newWorkProjection() *workProjection {
	return &workProjection{positions: map[string]int{}, works: []HostWork{}}
}

func (p *workProjection) seed(w HostWork) {
	p.positions[w.ID] = len(p.works)
	p.works = append(p.works, w)
}

func (p *workProjection) get(id string) *HostWork {
	i, ok := p.positions[id]
	if !ok {
		return nil
	}
	return &p.works[i]
}

func (p *workProjection) settle(w HostWork) error {
	old := p.get(w.ID)
	if old == nil || old.State != "bound" || w.State == "bound" || old.Invocation != w.Invocation || old.ExecutorID != w.ExecutorID || old.Inherited != w.Inherited || old.OutputStream != w.OutputStream || !reflect.DeepEqual(old.OutputSnapshot, w.OutputSnapshot) {
		return ErrAuthorityCorrupt
	}
	w.observedAt = old.observedAt
	*old = w
	return nil
}

func workSubjects(e Entry) ([]string, error) {
	switch e.Type {
	case EntryHostWork:
		w, err := decodeHostWork(e)
		if err != nil {
			return nil, err
		}
		return []string{w.ID}, nil
	case EntryHostWorkAdmitted:
		if err := validateHostWorkEntry(e); err != nil {
			return nil, err
		}
		var ids []string
		if json.Unmarshal(e.Payload, &ids) != nil {
			return nil, ErrAuthorityCorrupt
		}
		return ids, nil
	case EntryToolResult:
		if result := e.Message.ToolResult; result != nil && result.ObservedHostWork != "" {
			return []string{result.ObservedHostWork}, nil
		}
	}
	return nil, nil
}

func (p *workProjection) apply(e Entry) error {
	switch e.Type {
	case EntryHostWork:
		w, err := decodeHostWork(e)
		if err != nil {
			return err
		}
		if w.State != "bound" {
			return p.settle(w)
		}
		if p.get(w.ID) != nil {
			return ErrAuthorityCorrupt
		}
		p.seed(w)
	case EntryToolResult, EntryHostWorkAdmitted:
		ids, err := workSubjects(e)
		if err != nil {
			return err
		}
		var expected strings.Builder
		last := -1
		for _, id := range ids {
			w := p.get(id)
			if w == nil {
				return ErrAuthorityCorrupt
			}
			if e.Type == EntryHostWorkAdmitted {
				if w.observedAt != "" || w.State == "bound" || last >= p.positions[id] {
					return ErrAuthorityCorrupt
				}
				last = p.positions[id]
				expected.WriteString(hostWorkNotice(*w))
			}
			if w.observedAt == "" {
				w.observedAt = e.ID
			}
		}
		if e.Type == EntryHostWorkAdmitted && expected.String() != e.Message.Content {
			return ErrAuthorityCorrupt
		}
	case EntryMessageRevision:
		// Only the binding in the common prefix can receive a retained result.
		// Removed observations never become observations of the new execution.
		for _, source := range e.revisionWork {
			ids, err := workSubjects(source)
			if err != nil {
				return err
			}
			for _, id := range ids {
				w := p.get(id)
				if w == nil {
					continue
				}
				if source.Type == EntryHostWork {
					final, err := decodeHostWork(source)
					if err != nil {
						return err
					}
					if err := p.settle(final); err != nil {
						return err
					}
				}
				if w.State == "bound" && source.Type == EntryToolResult {
					continue
				}
				if w.State != "completed" {
					return ErrAuthorityCorrupt
				}
				w.carriedAt = e.ID
			}
		}
	}
	return nil
}

// A thread-wide stop also covers non-notifying work. Targeted stops and
// automatic continuation share the narrower execution eligibility rule.
func workControlExecution(work HostWork, continuationsOnly bool) HostWorkExecution {
	if work.Inherited || work.carriedAt != "" || work.observedAt != "" {
		return HostWorkExecution{}
	}
	if continuationsOnly && work.State != "bound" && !(work.State == "completed" && work.Notify) {
		return HostWorkExecution{}
	}
	return HostWorkExecution{work.Invocation.TurnID, work.Invocation.RunID}
}

// A stop belongs to its execution even when it was recorded after a later
// input. Keep the on-path proof for writable moves. A turn locator can also
// supply the original stop, which must not displace its revision anchor.
func workCancellationProofs(path []Entry) map[string]*Entry {
	proofs := make(map[string]*Entry)
	for i := range path {
		e := &path[i]
		if e.Type == EntryCancelRequested && proofs[e.TurnID] == nil {
			proofs[e.TurnID] = e
		}
		for _, source := range e.revisionWork {
			if source.Type == EntryCancelRequested {
				proofs[source.TurnID] = e
			}
		}
	}
	return proofs
}

// Selecting history cannot grant a new control right. Compare bindings, not
// executions: two works from the same run can be observed independently.
func validateWritableWorkMove(previous []Entry, target []HostWork, retained func(Entry) (bool, error)) error {
	before, _, err := hostWorksFromPath(previous)
	if err != nil {
		return err
	}
	controls := make(map[string]HostWorkExecution)
	for _, w := range before {
		controls[w.ID] = stopWorkExecution(w)
	}
	turns := make(map[string]bool)
	for _, w := range target {
		source := stopWorkExecution(w)
		if source.TurnID == "" {
			continue
		}
		if controls[w.ID] != source {
			return ErrRequestConflict
		}
		turns[source.TurnID] = true
	}
	for turn, e := range workCancellationProofs(previous) {
		if !turns[turn] {
			continue
		}
		ok, err := retained(*e)
		if err != nil {
			return err
		}
		if !ok {
			return ErrRequestConflict
		}
	}
	return nil
}
