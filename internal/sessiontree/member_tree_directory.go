package sessiontree

import (
	"bytes"
	"context"
	"errors"
	"slices"

	"github.com/floegence/floret/v7/identity"
	"github.com/floegence/floret/v7/internal/storagebridge"
	"github.com/floegence/floret/v7/internal/threadsqlite/member"
	"github.com/floegence/floret/v7/storage/spi"
)

const stopMembersNamespace = "floret.sessiontree.stop-members.v1"

func publishMemberStopCandidate(tx spi.WriteTx, meta ThreadMeta) error {
	candidate, err := member.From(tx).StopCandidate()
	if err != nil {
		return err
	}
	catalog := storagebridge.CatalogWriter(tx)
	self := backendDomainKey(meta.ID, meta.ID)
	value, err := catalog.Get(stopMembersNamespace, self)
	existed := err == nil
	if err != nil && !errors.Is(err, spi.ErrNotFound) {
		return err
	}
	if existed && string(value) != meta.ID {
		return ErrAuthorityCorrupt
	}
	if existed == candidate {
		return nil
	}
	seen := map[string]bool{}
	for ancestor := meta; ; {
		if seen[ancestor.ID] {
			return ErrAuthorityCorrupt
		}
		seen[ancestor.ID] = true
		key := backendDomainKey(ancestor.ID, meta.ID)
		if candidate {
			err = catalog.Put(stopMembersNamespace, key, []byte(meta.ID))
		} else {
			err = catalog.Delete(stopMembersNamespace, key)
		}
		if err != nil || ancestor.ParentThreadID == "" {
			return err
		}
		ancestor, err = readPublishedThreadMeta(catalog, backendDomainV32Format, ancestor.ParentThreadID)
		if err != nil {
			return err
		}
	}
}

func dropMemberStopCandidates(tx spi.WriteTx, metas map[string]ThreadMeta, id string) error {
	for ancestor := id; ancestor != ""; {
		meta, ok := metas[ancestor]
		if !ok {
			return ErrAuthorityCorrupt
		}
		if err := deleteCanonicalOptionalRecord(tx, stopMembersNamespace, backendDomainKey(ancestor, id)); err != nil {
			return err
		}
		ancestor = meta.ParentThreadID
	}
	return nil
}

func (repo *BackendRepo) MemberStopCandidates(ctx context.Context, root string, retained []identity.ThreadID) ([]identity.ThreadID, error) {
	if delegate := repo.delegate.Load(); delegate != nil {
		return delegate.MemberStopCandidates(ctx, root, retained)
	}
	var ids []identity.ThreadID
	err := repo.backend.View(ctx, func(tx spi.ReadTx) error {
		if _, err := readPublishedThreadMeta(tx, backendDomainV32Format, root); err != nil {
			return err
		}
		prefix := backendDomainKey(root)
		request := spi.ScanRequest{Namespace: stopMembersNamespace, Start: prefix, End: backendKeyRangeEnd(prefix), Limit: 128}
		depth := map[identity.ThreadID]int{identity.ThreadID(root): 0}
		var candidates []identity.ThreadID
		for {
			page, err := tx.Scan(request)
			if err != nil {
				return err
			}
			for _, row := range page.Records {
				id, err := identity.ParseThreadID(string(row.Value))
				if err != nil || !bytes.Equal(row.Key, backendDomainKey(root, id.String())) {
					return ErrAuthorityCorrupt
				}
				candidates = append(candidates, id)
			}
			if !page.HasMore {
				break
			}
			if len(page.Next) == 0 {
				return ErrAuthorityCorrupt
			}
			request.After = page.Next
		}
		candidates = append(candidates, retained...)
		slices.Sort(candidates)
		candidates = slices.Compact(candidates)
		for _, id := range candidates {
			var path []identity.ThreadID
			seen := map[identity.ThreadID]bool{}
			ancestor := id
			for {
				if _, found := depth[ancestor]; found {
					break
				}
				if ancestor == "" || seen[ancestor] {
					return ErrInvalidThreadAuthority
				}
				seen[ancestor] = true
				path = append(path, ancestor)
				meta, err := readPublishedThreadMeta(tx, backendDomainV32Format, ancestor.String())
				if err != nil {
					return err
				}
				ancestor = identity.ThreadID(meta.ParentThreadID)
			}
			level := depth[ancestor]
			for index := len(path) - 1; index >= 0; index-- {
				level++
				depth[path[index]] = level
			}
		}
		slices.SortStableFunc(candidates, func(left, right identity.ThreadID) int { return depth[left] - depth[right] })
		ids = candidates
		return nil
	})
	return ids, err
}

func readChildCount(tx spi.ReadTx, id string) (uint64, error) {
	raw, err := storagebridge.CatalogReader(tx).Get(childMembershipNamespace, backendDomainKey(id))
	if errors.Is(err, spi.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return storedChildCount(raw)
}

func (repo *BackendRepo) ListedMember(ctx context.Context, parent, id string) (ThreadMeta, error) {
	var meta ThreadMeta
	err := repo.canonicalMetadataView(ctx, func(tx spi.ReadTx) error {
		owner := repo
		if delegate := repo.delegate.Load(); delegate != nil {
			owner = delegate
		}
		if owner.migrationSource != nil || owner.childMembershipPending {
			err := owner.visitListedThreads(ctx, tx, parent, func(item ThreadMeta) error {
				if item.ID == id && !item.Archived && item.ParentThreadID == parent {
					meta = item
				}
				return nil
			})
			if err == nil && meta.ID == "" {
				err = ErrThreadNotFound
			}
			return err
		}
		if parent != "" {
			value, err := tx.Get(childMembershipNamespace, backendDomainKey(parent, id))
			if errors.Is(err, spi.ErrNotFound) {
				return ErrThreadNotFound
			}
			if err != nil {
				return err
			}
			if string(value) != id {
				return ErrAuthorityCorrupt
			}
		}
		var err error
		format := owner.domainFormat()
		meta, err = readPublishedThreadMeta(tx, format, id)
		if err != nil {
			return err
		}
		if parent != "" && meta.ParentThreadID != parent {
			return ErrAuthorityCorrupt
		}
		if meta.Archived || meta.ParentThreadID != parent {
			return ErrThreadNotFound
		}
		if parent == "" {
			return validateListedRoot(tx, format, id)
		}
		return owner.validateListedParents(ctx, tx, format, meta)
	}, func(memory *MemoryRepo) error {
		var err error
		meta, err = memory.Thread(ctx, id)
		if err == nil && (meta.Archived || meta.ParentThreadID != parent) {
			return ErrThreadNotFound
		}
		return err
	})
	return meta, err
}

func (repo *BackendRepo) PublishedChildCount(ctx context.Context, parent string) (uint64, error) {
	var count uint64
	err := repo.publishedReadingView(ctx, parent, func(tx spi.ReadTx, _ ThreadMeta, _ bool) error {
		var err error
		count, err = readChildCount(tx, parent)
		return err
	})
	return count, err
}

func (repo *BackendRepo) PublishedChildren(ctx context.Context, parent, after string, limit int) ([]identity.ThreadID, bool, error) {
	if limit < 1 || limit > 40 {
		return nil, false, spi.ErrInvalidArgument
	}
	var children []identity.ThreadID
	var more bool
	err := repo.publishedReadingView(ctx, parent, func(tx spi.ReadTx, _ ThreadMeta, _ bool) error {
		prefix := backendDomainKey(parent)
		startAfter := prefix
		if after != "" {
			startAfter = backendDomainKey(parent, after)
		}
		page, err := storagebridge.CatalogReader(tx).Scan(spi.ScanRequest{Namespace: childMembershipNamespace, Start: prefix, End: backendKeyRangeEnd(prefix), After: startAfter, Limit: limit})
		if err != nil {
			return err
		}
		for _, row := range page.Records {
			child, err := identity.ParseThreadID(string(row.Value))
			if err != nil || child.String() == parent || !bytes.Equal(row.Key, backendDomainKey(parent, child.String())) {
				return ErrAuthorityCorrupt
			}
			children = append(children, child)
		}
		more = page.HasMore
		if more && len(children) != limit {
			return ErrAuthorityCorrupt
		}
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return children, more, nil
}
