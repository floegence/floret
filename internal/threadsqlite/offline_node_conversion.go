//go:build floret_layout_cutover

package threadsqlite

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"github.com/floegence/floret/v7/storage/spi"
)

const releasedMemberSchemaDigest = "e06be5f473109fc05e0fd3a121dc91d41be57934b5239cc7d5d0bdb01a333a40"
const releasedNodeSchemaDigest = "bc07148ec6befd9160f4921b6607b0549de9b76ed34abe4beb47365bfd7966b3"
const releasedControlSchemaDigest = "85d6ba118a6c32387ba7014886ebc8e6c028dfd7598bb427c68d4e6453f01ec0"
const workInboxSchemaDigest = "e5c2127ff0962155a9c293939cb20e1bcddadc8b748438bcb743a2fbc3de775e"
const readingHeadSchemaDigest = "d86d3e153e5e8d8b29ca532cf8084c3c40af4cf2004d81e130670e40f0d02e1b"
const readingControlsSchemaDigest = "3b3210d58a2c3217247efa7edbc7697a403919680b335ba57e568f36dee6d11a"
const turnOutlineSchemaDigest = "d8a2aeb7977218e5bfb48a199cefd355fb39017578d29ed03d540a0edaf81b25"
const wholeTurnSchemaDigest = "90f4e2b52f1c5f155c04849bd02f38fb315bad482cea1f93d9a56c194577f321"
const turnContentSchemaDigest = "397372ecdbcf5f9fee68b0c71bc99557624615eb456459fc183d5547c71f117c"

func OpenOfflineNodeSource(ctx context.Context, entrance string, version int) (*Backend, error) {
	catalogVersion := map[int]string{2: "7", 3: "8", 4: "9", 5: "10", 6: "11", 7: "12", 8: "13", 9: "14", 10: "15", 11: "16"}[version]
	if catalogVersion == "" {
		return nil, ErrFileFormat
	}
	catalog, err := openCatalog(ctx, entrance, catalogVersion)
	if err != nil {
		return nil, err
	}
	files, err := newFiles(entrance+".d", catalog.Store, 1, 0, time.Minute, fileFormat{version: version, initialize: func(context.Context, *sql.Tx, FileID, Reference) error { return ErrFileFormat }})
	if err != nil {
		return nil, errors.Join(err, catalog.Close())
	}
	return &Backend{ThreadViews: ThreadViews{Catalog: catalog, Files: files}}, nil
}

func (candidate *Backend) withReleasedMember(ctx context.Context, ref Reference, source string, version int, visit func(*sql.Tx) error) error {
	resolved, err := filepath.EvalSymlinks(source)
	if err != nil || resolved != source || !filepath.IsAbs(source) {
		return errors.Join(ErrFileIdentity, err)
	}
	if err := checkSidecars(source, false); err != nil {
		return err
	}
	return candidate.Files.pool.withFile(ctx, ref.File, func(db *sql.DB) (err error) {
		conn, err := db.Conn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		if _, err := conn.ExecContext(ctx, `ATTACH DATABASE ? AS previous`, databaseURI(source, url.Values{"mode": {"ro"}})); err != nil {
			return err
		}
		defer func() {
			_, detach := conn.ExecContext(context.WithoutCancel(ctx), `DETACH DATABASE previous`)
			err = errors.Join(err, detach)
		}()
		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		var ddl string
		if err := tx.QueryRowContext(ctx, `SELECT group_concat(sql,char(0) ORDER BY sql) FROM previous.sqlite_schema WHERE name NOT GLOB 'sqlite_*'`).Scan(&ddl); err != nil {
			return err
		}
		digest := sha256.Sum256([]byte(ddl))
		if hex.EncodeToString(digest[:]) != map[int]string{2: releasedMemberSchemaDigest, 3: releasedNodeSchemaDigest, 4: releasedControlSchemaDigest, 5: workInboxSchemaDigest, 6: readingHeadSchemaDigest, 7: readingControlsSchemaDigest, 8: turnOutlineSchemaDigest, 9: wholeTurnSchemaDigest, 10: turnContentSchemaDigest, 11: "2824e3a75d4224600cde4f13f1621396746e9733b3a986ba9b8083e93e3b2c71"}[version] {
			return ErrFileFormat
		}
		var valid bool
		if err := tx.QueryRowContext(ctx, `SELECT old.format=? AND old.store=new.store AND old.file=new.file AND old.thread=new.thread AND old.store=? AND old.file=? AND old.thread=? AND old.window_valid=1 AND old.read_leaf_seq IS old.leaf_seq AND old.read_version BETWEEN 1 AND 2 FROM previous.floret_thread_header old,main.floret_thread_header new WHERE old.singleton=1 AND new.singleton=1`, version, candidate.Catalog.Store[:], ref.File[:], ref.Thread.String()).Scan(&valid); err != nil || !valid {
			return errors.Join(ErrFileIdentity, err)
		}
		if err := visit(tx); err != nil {
			return err
		}
		return tx.Commit()
	})
}

func (candidate *Backend) StageReadingAuthority(ctx context.Context, ref Reference, source string, version int) error {
	if err := candidate.Files.Create(ctx, ref); err != nil {
		return err
	}
	return candidate.withReleasedMember(ctx, ref, source, version, func(tx *sql.Tx) error {
		var check string
		if err := tx.QueryRowContext(ctx, `PRAGMA previous.integrity_check`).Scan(&check); err != nil || check != "ok" {
			return errors.Join(ErrFileFormat, err)
		}
		var invalid bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pragma_foreign_key_check(NULL,'previous'))`).Scan(&invalid); err != nil || invalid {
			return errors.Join(ErrFileIdentity, err)
		}
		for _, column := range []string{"parent_no", "object_seq", "model_prev_seq"} {
			if _, err := tx.ExecContext(ctx, `CREATE INDEX main.cutover_`+column+` ON history_events(`+column+`) WHERE `+column+` IS NOT NULL`); err != nil {
				return err
			}
		}
		for _, table := range []string{"history_events", "content_blocks", "floret_thread_preparation"} {
			if _, err := tx.ExecContext(ctx, `INSERT INTO main.`+table+` SELECT * FROM previous.`+table); err != nil {
				return err
			}
			var match bool
			if err := tx.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM main.`+table+`)=(SELECT count(*) FROM previous.`+table+`) AND NOT EXISTS(SELECT * FROM previous.`+table+` EXCEPT SELECT * FROM main.`+table+`)`).Scan(&match); err != nil || !match {
				return errors.Join(ErrFileIdentity, err)
			}
		}
		for _, column := range []string{"parent_no", "object_seq", "model_prev_seq"} {
			if _, err := tx.ExecContext(ctx, `DROP INDEX main.cutover_`+column); err != nil {
				return err
			}
		}
		const owners = `leaf_seq,parent_checked_seq,commit_rev,model_preceding_seq,model_current_seq,read_gen`
		_, err := tx.ExecContext(ctx, `UPDATE main.floret_thread_header SET (`+owners+`)=(SELECT `+owners+` FROM previous.floret_thread_header WHERE singleton=1) WHERE singleton=1`)
		if err != nil {
			return err
		}
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pragma_foreign_key_check(NULL,'main'))`).Scan(&invalid); err != nil || invalid {
			return errors.Join(ErrFileIdentity, err)
		}
		return nil
	})
}

func (candidate *Backend) VerifyReadingProjection(ctx context.Context, ref Reference, source string, version int) error {
	return candidate.withReleasedMember(ctx, ref, source, version, func(tx *sql.Tx) error {
		var valid bool
		if err := tx.QueryRowContext(ctx, `SELECT work_leaf_seq IS leaf_seq AND read_leaf_seq IS leaf_seq AND NOT EXISTS(
        SELECT 1 FROM main.host_work_inbox w JOIN main.history_events b ON b.seq=w.binding_seq
        LEFT JOIN main.history_events s ON s.seq=w.settlement_seq LEFT JOIN main.history_events o ON o.seq=w.observed_seq LEFT JOIN main.history_events c ON c.seq=w.carried_seq
        WHERE b.kind!='host_work' OR s.kind!='host_work' OR o.kind NOT IN ('host_work_admitted','tool_result') OR c.kind!='message_revision' OR w.stoppable=1 AND (w.owned=0 OR w.observed_seq IS NOT NULL OR w.carried_seq IS NOT NULL)) FROM main.floret_thread_header`).Scan(&valid); err != nil || !valid {
			return errors.Join(ErrFileIdentity, err)
		}
		if err := verifyTurnOutlineCounts(ctx, tx); err != nil {
			return err
		}
		const releasedPage = ` FROM previous.read_items WHERE generation=(SELECT read_gen FROM previous.floret_thread_header)`
		const convertedPage = ` FROM main.read_items WHERE generation=(SELECT read_gen FROM main.floret_thread_header)`
		if version >= 9 {
			rows := `view_kind,node_kind,parent_key,member_count,nesting,pending_response,final_depth,end_position,anchor_item,item_id,position,first_seq,last_seq,turn_id,run_id,role,tool_name,tool_kind,status,at_ns,completed_ns,elapsed_ns,tool_count,failure_count,summary,reading_text,inline_bytes,page_cost`
			if version >= 10 {
				rows += `,readable_assistant`
			}
			// Rebuilt summaries carry the canonical retry edge. Compare the
			// remaining fields byte-for-byte. Steering used to point at the
			// request instead of its resolution. Process envelopes derive
			// their run and byte estimate from the surviving children.
			rows = strings.Replace(rows, "last_seq,turn_id,run_id,", "CASE WHEN role='steering' OR node_kind='process' THEN NULL ELSE last_seq END,turn_id,CASE WHEN node_kind!='process' THEN run_id END,", 1)
			rows = strings.Replace(rows, "summary,reading_text,inline_bytes,page_cost", "CASE WHEN view_kind='turn' THEN json_remove(CAST(summary AS TEXT),'$.retry_source_turn_id') ELSE summary END,reading_text,inline_bytes,CASE WHEN node_kind!='process' AND view_kind!='turn' THEN page_cost END", 1)
			const openings = `WITH openings AS (SELECT r.turn_id,min(r.first_seq) AS seq FROM previous.read_items r JOIN previous.history_events msg ON msg.seq=r.first_seq JOIN previous.history_events start ON start.entry_no=msg.parent_no WHERE r.generation=(SELECT read_gen FROM previous.floret_thread_header) AND r.view_kind='node' AND r.role='user' AND msg.kind='user_message' AND start.kind='turn_marker' AND start.turn_marker='started' AND start.turn_id=msg.turn_id AND start.run_id=msg.run_id GROUP BY r.turn_id) `
			const expectedParent = `CASE WHEN final_depth IS NOT NULL OR (view_kind='node' AND role='user' AND first_seq IN (SELECT seq FROM openings)) THEN '' ELSE page_parent END`
			const visibility = `CASE WHEN node_kind!='process' THEN fold_flags END`
			if err := compareReadingSets(ctx, tx, "turn conversation rows", openings+`SELECT `+rows+`,`+visibility+`,`+expectedParent+releasedPage, `SELECT `+rows+`,`+visibility+`,page_parent`+convertedPage); err != nil {
				return err
			}
		}
		if version == 8 {
			const fields = `view_kind,node_kind,CASE WHEN node_kind='receipt' THEN '' ELSE parent_key END,nesting,pending_response,final_depth,end_position,anchor_item,item_id,position,first_seq,last_seq,turn_id,run_id,role,tool_name,tool_kind,status,at_ns,completed_ns,elapsed_ns,fold_flags,tool_count,failure_count,reading_text,inline_bytes,`
			const where = ` AND node_kind!='process'`
			const summary = `CASE WHEN view_kind='node' AND role='tool' THEN json_remove(CAST(summary AS TEXT),'$.target_url') ELSE CAST(summary AS TEXT) END`
			if err := compareReadingSets(ctx, tx, "reading members", `SELECT `+fields+summary+releasedPage+where, `SELECT `+fields+summary+convertedPage+where); err != nil {
				return err
			}
		}
		if version >= 8 {
			for _, table := range []string{"read_text_ranges", "read_tool_calls", "read_tool_targets", "turn_control_sources", "queue_sources", "goal_sources", "control_sources", "context_lifecycle_sources", "branch_ancestors"} {
				expected := `SELECT * FROM previous.` + table
				if table == "turn_control_sources" {
					expected += ` WHERE turn_id IN (SELECT item_id` + releasedPage + ` AND view_kind='turn')`
				}
				if err := compareReadingSets(ctx, tx, table, expected, `SELECT * FROM main.`+table); err != nil {
					return err
				}
			}
			return nil
		}
		if version >= 3 {
			const common = `pending_response,final_depth,end_position,item_id,position,first_seq,last_seq,turn_id,run_id,CASE WHEN view_kind!='pending' THEN role END,tool_name,tool_kind,status,at_ns,completed_ns,elapsed_ns,fold_flags,tool_count,failure_count,`
			oldRows := `SELECT view_kind,node_kind,parent_key,CASE WHEN nesting=0 AND view_kind='node' AND role='tool' AND fold_flags=0 AND turn_id IS NOT NULL AND run_id IS NOT NULL AND status IN ('canceled','declined') AND (json_extract(summary,'$.facts') & ~54)=0 THEN 3 ELSE nesting END,` + common + `
				CASE WHEN view_kind='node' AND role='tool' AND (tool_name='goal' OR json_extract(summary,'$.builtin')='goal') AND status='canceled' AND EXISTS (
					SELECT 1 FROM previous.history_events e WHERE e.event_id=json_extract(r.summary,'$.activity.id') AND e.kind='tool_result' AND e.turn_id=r.turn_id AND e.run_id=r.run_id
					AND json_extract(e.payload,'$.inline.facts.raw_hash')=json_extract(r.summary,'$.activity.hash')
					AND json_extract(e.payload,'$.inline.facts.message.ToolResult.status')='canceled'
					AND length(json_extract(json_extract(e.payload,'$.inline.activity_json'),'$.payload.error.message'))>0)
				THEN json_set(CAST(summary AS TEXT),'$.facts',json_extract(summary,'$.facts') | 38) ELSE CAST(summary AS TEXT) END
				FROM previous.read_items r WHERE generation=(SELECT read_gen FROM previous.floret_thread_header)`
			newRows := `SELECT view_kind,CASE node_kind WHEN 'span' THEN 'process' ELSE node_kind END,
				CASE WHEN node_kind IN ('span','compaction','receipt') THEN '' WHEN substr(parent_key,1,5)='span:' THEN 'process:'||substr(parent_key,6) ELSE parent_key END,nesting,` + common + `
				CASE WHEN view_kind='node' AND role='tool' THEN json_remove(CASE WHEN (json_extract(summary,'$.builtin')='goal' OR tool_name='goal') AND json_extract(summary,'$.renderer')='structured' THEN json_remove(CAST(summary AS TEXT),'$.renderer') ELSE CAST(summary AS TEXT) END,'$.operation','$.label','$.description','$.target_url','$.goal')
				WHEN view_kind='turn' THEN json_remove(CAST(summary AS TEXT),'$.cancellation_source') ELSE CAST(summary AS TEXT) END
				FROM main.read_items WHERE generation=(SELECT read_gen FROM main.floret_thread_header) AND node_kind!='process'`
			if err := compareReadingSets(ctx, tx, "released reading rows", oldRows, newRows); err != nil {
				return err
			}
			if version == 7 {
				for _, table := range []string{"read_text_ranges", "turn_control_sources", "queue_sources", "goal_sources", "control_sources", "context_lifecycle_sources", "branch_ancestors"} {
					expected := `SELECT * FROM previous.` + table
					if table == "turn_control_sources" {
						expected += ` WHERE turn_id IN (SELECT item_id` + releasedPage + ` AND view_kind='turn')`
					}
					if err := compareReadingSets(ctx, tx, table, expected, `SELECT * FROM main.`+table); err != nil {
						return err
					}
				}
			}
			return nil
		}
		for _, kind := range []string{"window", "message", "tool"} {
			oldKind, newKind := kind, kind
			if kind == "window" {
				newKind = "node"
			}
			fields := `item_id,position,first_seq,last_seq,turn_id,run_id,role,tool_name,tool_kind,status,at_ns,completed_ns,elapsed_ns,fold_flags,summary`
			newFields := fields
			if kind == "window" {
				newFields = strings.TrimSuffix(fields, "summary") + `CAST(json_remove(CAST(summary AS TEXT),'$.renderer','$.action','$.operation','$.label','$.description','$.target_url','$.goal') AS BLOB)`
			}
			oldRows := `SELECT ` + fields + ` FROM previous.read_items WHERE generation=(SELECT read_gen FROM previous.floret_thread_header) AND view_kind=?`
			newRows := `SELECT ` + newFields + ` FROM main.read_items WHERE generation=(SELECT read_gen FROM main.floret_thread_header) AND view_kind=? AND node_kind='item'`
			var match bool
			if err := tx.QueryRowContext(ctx, `SELECT NOT EXISTS(`+oldRows+` EXCEPT `+newRows+`) AND NOT EXISTS(`+newRows+` EXCEPT `+oldRows+`)`, oldKind, newKind, newKind, oldKind).Scan(&match); err != nil || !match {
				return errors.Join(spi.ErrIndexCorrupt, err)
			}
		}
		return nil
	})
}

func compareReadingSets(ctx context.Context, tx *sql.Tx, name, expected, actual string) error {
	var match bool
	err := tx.QueryRowContext(ctx, `WITH expected AS (`+expected+`), actual AS (`+actual+`)
		SELECT NOT EXISTS(SELECT * FROM expected EXCEPT SELECT * FROM actual) AND NOT EXISTS(SELECT * FROM actual EXCEPT SELECT * FROM expected)`).Scan(&match)
	if err != nil || !match {
		return fmt.Errorf("%s: %w", name, errors.Join(spi.ErrIndexCorrupt, err))
	}
	return nil
}

func verifyTurnOutlineCounts(ctx context.Context, tx *sql.Tx) error {
	const scope = `generation=(SELECT read_gen FROM main.floret_thread_header) AND view_kind='node'`
	expected := `SELECT turn_id,count(*),sum(role IS 'tool'),sum(role IS 'tool' AND status IS 'error')
		FROM main.read_items WHERE ` + scope + ` AND fold_flags=0 AND turn_id IS NOT NULL
		AND node_kind IN ('item','compaction','receipt') GROUP BY turn_id`
	actual := `SELECT item_id,member_count,tool_count,failure_count FROM main.read_items WHERE ` + scope + ` AND node_kind='process' AND (member_count>0 OR tool_count>0)`
	if err := compareReadingSets(ctx, tx, "turn outline totals", expected, actual); err != nil {
		return err
	}
	var invalid bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM main.read_items outline WHERE `+scope+` AND node_kind='process' AND fold_flags IS NOT (member_count=0 OR (
		EXISTS(SELECT 1 FROM main.read_items r WHERE r.generation=outline.generation AND r.turn_id=outline.turn_id AND r.final_depth IS NOT NULL)
		AND NOT EXISTS(SELECT 1 FROM main.read_items child WHERE child.generation=outline.generation AND child.view_kind='node' AND child.page_parent='process:'||outline.item_id AND child.fold_flags=0))))`).Scan(&invalid)
	if invalid {
		return spi.ErrIndexCorrupt
	}
	return err
}
