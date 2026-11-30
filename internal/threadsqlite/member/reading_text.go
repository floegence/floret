package member

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"

	"github.com/floegence/floret/v7/storage/spi"
)

func (journal *Journal) TextHead(item string) ([]byte, error) {
	var raw []byte
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT reading_text FROM `+journal.database+`read_items WHERE `+journal.windowScope()+` AND item_id=? AND role IN ('assistant','user')`, item).Scan(&raw)
	return raw, err
}

func (journal *Journal) SetTextHead(item string, raw []byte, inline int, readableAssistant bool) error {
	if journal.readOnly || len(raw) == 0 || inline < 0 {
		return spi.ErrInvalidArgument
	}
	result, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+journal.database+`read_items SET reading_text=?,inline_bytes=?,readable_assistant=(readable_assistant OR ?) WHERE `+journal.windowScope()+` AND item_id=? AND role IN ('assistant','user')`, raw, inline, readableAssistant, item)
	return oneNodeChanged(result, err)
}

func matchesTextDigest(raw, digest []byte) bool {
	actual := sha256.Sum256(raw)
	return bytes.Equal(digest, actual[:])
}

func (journal *Journal) AppendTextRange(item, field string, start, size int, packed []byte, body *BodyRef) error {
	if journal.readOnly || item == "" || start < 0 || size < 1 || (packed == nil) == (body == nil) {
		return spi.ErrInvalidArgument
	}
	table := journal.database + "read_text_ranges"
	end := start + size
	var encoded []byte
	if body != nil {
		var err error
		encoded, err = json.Marshal(body)
		if err != nil {
			return err
		}
	} else if field == "content" && start > 0 && len(packed) <= 4096 {
		var previousStart, previousEnd int
		var previous, digest []byte
		err := journal.tx.QueryRowContext(journal.ctx, `SELECT start_byte,end_byte,packed,checksum FROM `+table+` WHERE item_id=? AND field=? ORDER BY start_byte DESC LIMIT 1`, item, field).Scan(&previousStart, &previousEnd, &previous, &digest)
		if err != nil || previousEnd != start {
			return errors.Join(ErrContentIntegrity, err)
		}
		if previous != nil && len(previous)+len(packed) <= 8192 {
			if !matchesTextDigest(previous, digest) {
				return ErrContentIntegrity
			}
			packed = append(previous, packed...)
			checksum := sha256.Sum256(packed)
			result, err := journal.tx.ExecContext(journal.ctx, `UPDATE `+table+` SET end_byte=?,packed=?,checksum=? WHERE item_id=? AND field=? AND start_byte=? AND end_byte=?`, end, packed, checksum[:], item, field, previousStart, start)
			return oneNodeChanged(result, err)
		}
	}
	value := packed
	if value == nil {
		value = encoded
	}
	checksum := sha256.Sum256(value)
	_, err := journal.tx.ExecContext(journal.ctx, `INSERT INTO `+table+`(item_id,field,start_byte,end_byte,packed,body_ref,checksum) VALUES(?,?,?,?,?,?,?)`, item, field, start, end, packed, encoded, checksum[:])
	return err
}

func (journal *Journal) ReadTextRange(item string, offset, size int) ([]byte, error) {
	if item == "" || size < 0 || size > 16<<10 || offset < 0 {
		return nil, spi.ErrInvalidArgument
	}
	if size == 0 {
		return []byte{}, nil
	}
	table := journal.database + "read_text_ranges"
	var first int
	err := journal.tx.QueryRowContext(journal.ctx, `SELECT start_byte FROM `+table+` WHERE item_id=? AND field='content' AND start_byte<=? ORDER BY start_byte DESC LIMIT 1`, item, offset).Scan(&first)
	if err != nil {
		return nil, errors.Join(ErrContentIntegrity, err)
	}
	rows, err := journal.tx.QueryContext(journal.ctx, `SELECT start_byte,end_byte,packed,body_ref,checksum FROM `+table+` WHERE item_id=? AND field='content' AND start_byte>=? AND start_byte<? ORDER BY start_byte`, item, first, offset+size)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]byte, 0, size)
	expected := first
	for rows.Next() {
		var start, end int
		var raw, encoded, digest []byte
		if err := rows.Scan(&start, &end, &raw, &encoded, &digest); err != nil {
			return nil, err
		}
		left, right := max(start, offset)-start, min(end, offset+size)-start
		if start != expected || left >= right {
			return nil, ErrContentIntegrity
		}
		if encoded != nil {
			var ref BodyRef
			if !matchesTextDigest(encoded, digest) || json.Unmarshal(encoded, &ref) != nil || ref.Start != 0 || ref.End != int64(end-start) {
				return nil, ErrContentIntegrity
			}
			part, err := journal.ReadBody("entry:assistant_message:content", ref, int64(left), right-left)
			if err != nil || len(part) != right-left {
				return nil, errors.Join(ErrContentIntegrity, err)
			}
			result = append(result, part...)
		} else {
			if !matchesTextDigest(raw, digest) || len(raw) != end-start {
				return nil, ErrContentIntegrity
			}
			result = append(result, raw[left:right]...)
		}
		expected = end
	}
	if err := rows.Err(); err != nil || len(result) != size {
		return nil, errors.Join(ErrContentIntegrity, err)
	}
	return result, nil
}

func (journal *Journal) VisitTextSources(item string, visit func([]byte) error) error {
	rows, err := journal.tx.QueryContext(journal.ctx, `SELECT packed,checksum FROM `+journal.database+`read_text_ranges WHERE item_id=? AND field='sources' ORDER BY start_byte`, item)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var raw, digest []byte
		if err := rows.Scan(&raw, &digest); err != nil || !matchesTextDigest(raw, digest) {
			return errors.Join(ErrContentIntegrity, err)
		}
		if err := visit(raw); err != nil {
			return err
		}
	}
	return rows.Err()
}
