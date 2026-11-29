package sessiontree

import (
	"encoding/json"
	"errors"

	"github.com/floegence/floret/v7/internal/threadsqlite/member"
)

func recordMemberQueue(journal *member.Journal, entry Entry) error {
	if entry.Type == EntryQueueReordered {
		var ids []string
		if json.Unmarshal(entry.Payload, &ids) != nil {
			return journal.InvalidateQueue()
		}
		return journal.ReorderQueue(ids)
	}
	id, err := queueSourceID(entry)
	if err != nil {
		return journal.InvalidateQueue()
	}
	return journal.RecordQueueSource(entry.ID, id, entry.Type == EntryQueueAdded, entry.Type == EntryQueueDeleted && entry.Metadata["restored_from_backup"] == "true")
}

func memberCurrentQueue(journal *member.Journal) (QueueSourceSnapshot, error) {
	result := QueueSourceSnapshot{Pending: []Entry{}}
	read := func(source, id string, kind EntryType) (Entry, error) {
		event, err := journal.Entry(source)
		if err != nil || event.Kind != string(kind) {
			return Entry{}, errors.Join(ErrAuthorityCorrupt, err)
		}
		entry, err := materializeMemberEntry(journal, event)
		if err != nil {
			return Entry{}, err
		}
		actual, err := queueSourceID(entry)
		if err != nil || actual != id {
			return Entry{}, errors.Join(ErrAuthorityCorrupt, err)
		}
		return entry, nil
	}
	err := journal.VisitCurrentQueue(func(id, added, removed string) error {
		addition, err := read(added, id, EntryQueueAdded)
		if err != nil {
			return err
		}
		if removed == "" {
			result.Pending = append(result.Pending, addition)
			return nil
		}
		removal, err := read(removed, id, EntryQueueDeleted)
		if err != nil || removal.Metadata["restored_from_backup"] != "true" {
			return errors.Join(ErrAuthorityCorrupt, err)
		}
		result.Restored = append(result.Restored, QueueRestoreSource{addition, removal})
		return nil
	})
	if errors.Is(err, member.ErrContentIntegrity) {
		err = errors.Join(ErrAuthorityCorrupt, err)
	}
	return result, err
}
