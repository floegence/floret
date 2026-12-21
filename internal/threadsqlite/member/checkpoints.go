package member

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"

	"github.com/floegence/floret/v7/internal/storagecodec"
	"github.com/floegence/floret/v7/storage/spi"
)

func (journal *Journal) StoreTodo(at int64, raw []byte) error {
	return journal.storeCheckpoint("todo_updated", at, raw, nil)
}

func (journal *Journal) StoreContinuation(at int64, raw []byte) error {
	if journal.readOnly {
		return spi.ErrInvalidArgument
	}
	ref, _, _, err := journal.checkpoint("provider_continuation")
	if err != nil {
		return err
	}
	return journal.storeCheckpoint("provider_continuation", at, raw, ref)
}

func (journal *Journal) ClearContinuation() error {
	if journal.readOnly {
		return spi.ErrInvalidArgument
	}
	ref, _, found, err := journal.checkpoint("provider_continuation")
	if err != nil || !found {
		return err
	}
	if _, err := journal.writeRevision(); err != nil {
		return err
	}
	if _, err := journal.tx.ExecContext(journal.ctx, `DELETE FROM `+journal.database+`history_events WHERE kind='provider_continuation'`); err != nil {
		return err
	}
	if ref != nil {
		return journal.RemoveBody("provider_continuation", *ref)
	}
	return nil
}

func (journal *Journal) storeCheckpoint(kind string, at int64, raw []byte, previous *BodyRef) error {
	if journal.readOnly || !json.Valid(raw) {
		return spi.ErrInvalidArgument
	}
	var object any
	payload := raw
	if previous != nil || len(raw) > 16384 {
		var ref BodyRef
		var err error
		if previous != nil {
			ref, err = journal.replaceContinuationBody(*previous, at, raw)
		} else {
			ref, err = journal.PutBody(kind, at, raw)
		}
		if err != nil {
			return err
		}
		object = ref.Boundary
		payload, err = json.Marshal(ref)
		if err != nil {
			return err
		}
	}
	rev, err := journal.writeRevision()
	if err != nil {
		return err
	}
	// Only the private provider checkpoint is a singleton. Keep its physical
	// key stable so SQLite need not scan every referencing history/read row.
	_, err = journal.tx.ExecContext(journal.ctx, `INSERT INTO `+journal.database+`history_events(event_id,commit_rev,kind,schema_ver,at_ns,object_seq,payload) VALUES(?,?,?,1,?,?,?)
    ON CONFLICT(kind) WHERE kind='provider_continuation' DO UPDATE SET event_id=excluded.event_id,commit_rev=excluded.commit_rev,at_ns=excluded.at_ns,object_seq=excluded.object_seq,payload=excluded.payload`, rand.Text(), rev, kind, at, object, payload)
	return err
}

func (journal *Journal) Todo() ([]byte, bool, error) {
	return journal.checkpointBytes("todo_updated")
}

func (journal *Journal) Continuation() ([]byte, bool, error) {
	return journal.checkpointBytes("provider_continuation")
}

func (journal *Journal) checkpoint(kind string) (*BodyRef, []byte, bool, error) {
	var raw []byte
	var boundary sql.NullInt64
	var version int
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT schema_ver,object_seq,payload FROM `+journal.database+`history_events WHERE kind=? ORDER BY seq DESC LIMIT 1`, kind).Scan(&version, &boundary, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, false, nil
	}
	if err != nil || version != 1 {
		return nil, nil, false, errors.Join(ErrContentIntegrity, err)
	}
	if !boundary.Valid {
		return nil, raw, true, nil
	}
	var ref BodyRef
	if err := storagecodec.DecodeJSON(raw, &ref); err != nil || ref.Boundary != boundary.Int64 {
		return nil, nil, false, errors.Join(ErrContentIntegrity, err)
	}
	return &ref, nil, true, nil
}

func (journal *Journal) checkpointBytes(kind string) ([]byte, bool, error) {
	ref, raw, found, err := journal.checkpoint(kind)
	if err != nil || !found || ref == nil {
		return raw, found, err
	}
	var result bytes.Buffer
	if err := journal.CopyBody(kind, *ref, &result); err != nil {
		return nil, false, err
	}
	return result.Bytes(), true, nil
}

// Only the singleton continuation can own this class of body. Never recycle
// shared journal bodies. Once external, keep using the two private slots even
// when the replacement fits inline. Clearing still removes the entire object.
func (journal *Journal) replaceContinuationBody(ref BodyRef, at int64, raw []byte) (BodyRef, error) {
	content, err := journal.body("provider_continuation", ref)
	if err != nil {
		return BodyRef{}, err
	}
	rev, err := journal.writeRevision()
	if err != nil {
		return BodyRef{}, err
	}
	content.Bytes = int64(len(raw))
	content.SHA256 = sha256.Sum256(raw)
	ref.End, ref.Digest = content.Bytes, hex.EncodeToString(content.SHA256[:])
	boundary, err := json.Marshal(bodyBoundary(ref.End, ref.Digest))
	if err != nil {
		return BodyRef{}, err
	}
	events := journal.database + "history_events"
	if _, err = journal.tx.ExecContext(journal.ctx, `UPDATE `+events+` SET event_id=?,commit_rev=?,at_ns=?,request_key=? WHERE seq=?`, rand.Text(), rev, at, ref.Digest, ref.Object); err != nil {
		return BodyRef{}, err
	}
	if _, err = journal.tx.ExecContext(journal.ctx, `UPDATE `+events+` SET event_id=?,commit_rev=?,at_ns=?,payload=? WHERE seq=?`, rand.Text(), rev, at, boundary, ref.Boundary); err != nil {
		return BodyRef{}, err
	}
	if _, err = journal.tx.ExecContext(journal.ctx, `DELETE FROM `+journal.database+`content_blocks WHERE object_seq=?`, ref.Object); err != nil {
		return BodyRef{}, err
	}
	return ref, writeImmutableBlocks(journal.ctx, journal.tx, journal.database, content, bytes.NewReader(raw))
}
