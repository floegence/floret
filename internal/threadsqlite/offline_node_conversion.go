//go:build floret_layout_cutover

package threadsqlite

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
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

func OpenOfflineNodeSource(ctx context.Context, entrance string, version int) (*Backend, error) {
	catalogVersion := map[int]string{2: "7", 3: "8", 4: "9", 5: "10", 6: "11"}[version]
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
		if hex.EncodeToString(digest[:]) != map[int]string{2: releasedMemberSchemaDigest, 3: releasedNodeSchemaDigest, 4: releasedControlSchemaDigest, 5: workInboxSchemaDigest, 6: readingHeadSchemaDigest}[version] {
			return ErrFileFormat
		}
		var valid bool
		if err := tx.QueryRowContext(ctx, `SELECT old.format=? AND old.store=new.store AND old.file=new.file AND old.thread=new.thread AND old.store=? AND old.file=? AND old.thread=? AND old.window_valid=1 AND old.read_leaf_seq IS old.leaf_seq AND old.read_version=1 FROM previous.floret_thread_header old,main.floret_thread_header new WHERE old.singleton=1 AND new.singleton=1`, version, candidate.Catalog.Store[:], ref.File[:], ref.Thread.String()).Scan(&valid); err != nil || !valid {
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
		if version >= 3 {
			const fields = `view_kind,node_kind,parent_key,nesting,pending_response,final_depth,end_position,item_id,position,first_seq,last_seq,turn_id,run_id,CASE WHEN view_kind!='pending' THEN role END,tool_name,tool_kind,status,at_ns,completed_ns,elapsed_ns,fold_flags,tool_count,failure_count,summary`
			oldRows := `SELECT ` + fields + ` FROM previous.read_items WHERE generation=(SELECT read_gen FROM previous.floret_thread_header)`
			newRows := `SELECT ` + fields + ` FROM main.read_items WHERE generation=(SELECT read_gen FROM main.floret_thread_header)`
			var match bool
			if err := tx.QueryRowContext(ctx, `SELECT NOT EXISTS(`+oldRows+` EXCEPT `+newRows+`) AND NOT EXISTS(`+newRows+` EXCEPT `+oldRows+`)`).Scan(&match); err != nil || !match {
				return errors.Join(spi.ErrIndexCorrupt, err)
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
				newFields = strings.TrimSuffix(fields, "summary") + `CAST(json_remove(CAST(summary AS TEXT),'$.renderer','$.action') AS BLOB)`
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
