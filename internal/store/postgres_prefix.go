package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/obs"
	"github.com/stateful-responses/stateful-responses-server/internal/store/sqlcgen"
)

// ErrPrefixIncomplete means the walk hit its bound before reaching a snapshot.
// The caller falls back to rebuilding history from items; replaying deltas onto
// nothing would silently truncate a conversation.
var ErrPrefixIncomplete = errors.New("store: prefix chain has no snapshot within the walk bound")

// blobKindMetric resolves a BlobKind to the obs.BlobKind* constant
// ObserveBlob's label expects, returning obs's own values rather than an
// independent literal: the metric-side vocabulary lives once, in
// internal/obs/phases.go, and this is a selector over it, not a second
// definition of it. Split out of PutPrefixBlob so it is a pure function a
// test can pin without a live database, the same way the two-line
// InsertPrefixBlob call above it cannot be.
func blobKindMetric(k BlobKind) string {
	if k == BlobSnapshot {
		return obs.BlobKindSnapshot
	}
	return obs.BlobKindDelta
}

func prefixBlobFromWalkRow(r sqlcgen.WalkPrefixChainRow) PrefixBlob {
	return PrefixBlob{
		ResponseID: r.ResponseID,
		Kind:       BlobKind(r.Kind),
		ParentID:   r.ParentID,
		Body:       r.Body,
		RawLen:     r.RawLen,
		PromptHash: r.PromptHash,
		CreatedAt:  r.CreatedAt,
		Depth:      int(r.Depth),
	}
}

// PutPrefixBlob stores the exact rendered bytes that went upstream, already
// compressed by the caller. RawLen is the uncompressed length, which is what
// makes the compression ratio mean anything.
//
// Tenancy caveat (see PrefixStore in store.go): prefix_blobs carries no
// owner_id column, so this write cannot be filtered by owner in SQL. It is
// only safe to call once blob.ResponseID has been resolved through
// ResponseStore under the owner filter; this method must never be reachable
// from a request path that has not already done that.
func (p *Postgres) PutPrefixBlob(ctx context.Context, blob PrefixBlob) error {
	if blob.Kind == BlobDelta && blob.ParentID == nil {
		// A delta without a parent can never be rebuilt. Refusing it here beats
		// discovering it on the read path of a live conversation.
		return errors.New("store: delta prefix blob requires a parent")
	}
	start := time.Now()
	err := p.q.InsertPrefixBlob(ctx, sqlcgen.InsertPrefixBlobParams{
		ResponseID: blob.ResponseID, Kind: int16(blob.Kind), ParentID: blob.ParentID,
		Body: blob.Body, RawLen: blob.RawLen, PromptHash: blob.PromptHash,
		CreatedAt: timePtr(blob.CreatedAt),
	})
	if err := observe("put_prefix_blob", start, err); err != nil {
		return err
	}
	obs.ObserveBlob(blobKindMetric(blob.Kind), int(blob.RawLen), len(blob.Body))
	return nil
}

// GetPrefixBlob returns the most recent blob for a response.
//
// Tenancy caveat (see PrefixStore in store.go): prefix_blobs carries no
// owner_id column, so this read cannot be filtered by owner in SQL. It is
// only safe to call once responseID has been resolved through ResponseStore
// under the owner filter; this method must never be reachable from a request
// path that has not already done that.
func (p *Postgres) GetPrefixBlob(ctx context.Context, responseID string) (PrefixBlob, error) {
	start := time.Now()
	row, err := p.q.GetPrefixBlob(ctx, responseID)
	if err := observe("get_prefix_blob", start, err); err != nil {
		return PrefixBlob{}, err
	}
	return PrefixBlob{
		ResponseID: row.ResponseID,
		Kind:       BlobKind(row.Kind),
		ParentID:   row.ParentID,
		Body:       row.Body,
		RawLen:     row.RawLen,
		PromptHash: row.PromptHash,
		CreatedAt:  row.CreatedAt,
		Depth:      1,
	}, nil
}

// WalkPrefixChain returns the nearest snapshot followed by the deltas that
// rebuild responseID, already in apply order (snapshot first), at most
// maxDepth hops. See queries/prefix_blobs.sql for the recursive walk this
// wraps: it resolves the newest row at each hop deliberately, the same way
// WalkResponseChain does for the primary key's (id, created_at) shape here
// ((response_id, created_at)).
//
// A chain that reaches maxDepth without finding a snapshot (out[0].Kind !=
// BlobSnapshot) returns ErrPrefixIncomplete; the caller falls back to
// rebuilding from items rather than replaying deltas onto nothing.
//
// Tenancy caveat (see PrefixStore in store.go): prefix_blobs carries no
// owner_id column, so this walk cannot be filtered by owner in SQL. It is
// only safe to call once responseID has been resolved through ResponseStore
// under the owner filter; this method must never be reachable from a request
// path that has not already done that.
func (p *Postgres) WalkPrefixChain(ctx context.Context, responseID string, maxDepth int) ([]PrefixBlob, error) {
	if maxDepth <= 0 {
		return nil, fmt.Errorf("store: max depth must be positive, got %d", maxDepth)
	}

	start := time.Now()
	rows, err := p.q.WalkPrefixChain(ctx, sqlcgen.WalkPrefixChainParams{
		ResponseID: responseID,
		MaxDepth:   clampInt32(maxDepth),
	})
	if err := observe("walk_prefix_chain", start, err); err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, ErrNotFound
	}

	out := make([]PrefixBlob, len(rows))
	for i, r := range rows {
		out[i] = prefixBlobFromWalkRow(r)
	}
	if out[0].Kind != BlobSnapshot {
		return nil, ErrPrefixIncomplete
	}
	return out, nil
}
