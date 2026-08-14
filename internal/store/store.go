// Package store defines the persistence boundary of the server: responses, items,
// conversations, materialised prompt prefixes and background jobs.
//
// # Tenancy invariant
//
// Every read is filtered by owner_id inside the SQL statement itself, never by a
// check performed after the row has been fetched. A caller cannot reach a row it
// does not own, because the row never leaves the database.
//
// A resource that does not exist and a resource owned by somebody else are the
// same outcome: both return an error satisfying errors.Is(err, ErrNotFound), which
// the HTTP layer renders as 404. Neither case may produce a "forbidden" error.
// Answering 403 would confirm that the identifier exists, which is exactly the fact
// a foreign caller must not learn.
//
// The same rule governs writes: an update or delete that matches no row for the
// given owner returns ErrNotFound rather than reporting success on zero rows.
//
// # Implementation notes
//
// Implementations are expected to be safe for concurrent use by multiple
// goroutines. Methods must honour context cancellation, since a client that walks
// away mid-stream cancels the request context while history reads may still be in
// flight.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

var (
	// ErrNotFound is returned when a row does not exist or belongs to another
	// owner. Callers must not distinguish the two cases; see the package docs.
	ErrNotFound = errors.New("store: not found")

	// ErrConflict is returned when a write violates a uniqueness constraint,
	// such as a re-used identifier.
	ErrConflict = errors.New("store: conflict")

	// ErrNoJob is returned by ClaimJob when no job is currently claimable. It is
	// an ordinary idle signal, not a failure, and must not be logged as an error.
	ErrNoJob = errors.New("store: no claimable job")

	// ErrUnreachable marks a well-formed target that could not be reached, as
	// opposed to a malformed DSN or pool configuration. Callers use errors.Is
	// against this to tell an outage, worth retrying, from a misconfiguration
	// that will never fix itself.
	ErrUnreachable = errors.New("store: unreachable")
)

// Status is the lifecycle state of a response. The set is closed and mirrors the
// check constraint on the responses table.
type Status string

const (
	StatusQueued     Status = "queued"
	StatusInProgress Status = "in_progress"
	StatusCompleted  Status = "completed"
	StatusIncomplete Status = "incomplete"
	StatusFailed     Status = "failed"
	StatusCancelled  Status = "cancelled"
)

// Origin separates the items that entered a turn from the items it produced.
// Stored as smallint so that the (response_id, origin, seq) index stays narrow.
type Origin int16

const (
	OriginInput  Origin = 0
	OriginOutput Origin = 1
)

// BlobKind distinguishes a full rendered prefix from a suffix appended to a parent.
type BlobKind int16

const (
	BlobSnapshot BlobKind = 0
	BlobDelta    BlobKind = 1
)

// JobState is the lifecycle state of a background job.
type JobState string

const (
	JobQueued  JobState = "queued"
	JobRunning JobState = "running"
	JobDone    JobState = "done"
	JobFailed  JobState = "failed"
)

// SortOrder selects the direction of a paginated list. The zero value is
// descending, which is the default the Responses list contract specifies.
type SortOrder int

const (
	OrderDesc SortOrder = iota
	OrderAsc
)

// Response is one turn. Raw request bytes are kept verbatim: the order of the
// tools array and of its keys reaches the rendered prompt, so re-encoding through
// a map would silently move the prefix and cost a cache hit upstream.
type Response struct {
	ID                 string
	OwnerID            string
	ConversationID     *string
	PreviousResponseID *string
	Model              string
	Status             Status
	Background         bool
	// Instructions is the system prompt this turn's own request set, nil
	// when the caller never set one. It is a column, not audit material
	// recovered from RequestRaw: a from-items history rebuild has no other
	// way to learn the leading message a conversation's own root turn
	// rendered once and never stored again (see AppendMessages' own rule
	// that Instructions renders on the very first turn only), and this
	// service's own rule against re-parsing a raw request body for meaning
	// rules out recovering it any other way.
	Instructions      *string
	Usage             json.RawMessage
	Error             json.RawMessage
	IncompleteDetails json.RawMessage
	Metadata          json.RawMessage
	ToolsRaw          []byte
	RequestRaw        []byte
	CreatedAt         time.Time
	CompletedAt       *time.Time
}

// NewResponse carries the fields set when a turn is first recorded. The row is
// written before the upstream call, so status starts at StatusInProgress (or
// StatusQueued for background work) and never at a terminal value.
//
// ConversationID and PreviousResponseID are mutually exclusive; supplying both is
// a client error that the API layer rejects before it reaches the store.
type NewResponse struct {
	ID                 string
	OwnerID            string
	ConversationID     *string
	PreviousResponseID *string
	Model              string
	Status             Status
	Background         bool
	Instructions       *string
	Metadata           json.RawMessage
	ToolsRaw           []byte
	RequestRaw         []byte
	CreatedAt          time.Time
}

// StatusUpdate is a partial update of a response's terminal fields. A nil
// json.RawMessage or a nil CompletedAt leaves the stored value untouched, so a
// failure path can set the error without clearing usage written moments earlier.
// Model is the same shape: nil leaves the row's own CreateResponse-time value
// untouched, non-nil overwrites it with the upstream's own resolved model
// name once the turn that produced it is known - see AssembleOptions.Model's
// own doc comment for why the row's own value can be wrong at CreateResponse
// time and only settles once a reply actually arrives.
type StatusUpdate struct {
	Status            Status
	Error             json.RawMessage
	IncompleteDetails json.RawMessage
	CompletedAt       *time.Time
	Model             *string
}

// ChainEntry is one hop of the previous_response_id chain. Depth is 1 for the
// response the walk started from and grows towards the root, so ordering by depth
// yields newest-first and the caller reverses it to replay history.
type ChainEntry struct {
	ID                 string
	OwnerID            string
	ConversationID     *string
	PreviousResponseID *string
	Model              string
	Status             Status
	// Instructions mirrors Response.Instructions, carried on every hop so a
	// caller that only ever walks the chain (never issuing a separate
	// GetResponse per hop) can still read the root's own system prompt
	// once it reaches it, rather than needing a second round trip.
	Instructions *string
	CreatedAt    time.Time
	Depth        int
}

// StaleResponse identifies a turn abandoned by a pod that died mid-stream.
type StaleResponse struct {
	ID        string
	OwnerID   string
	CreatedAt time.Time
}

// Item is a single immutable element of a turn. Anything that is searched lives in
// a column, never inside Payload: CallID in particular is a column because
// resolving a tool result through a jsonb containment search degenerates into a
// sequential scan once the table is large.
type Item struct {
	ID             string
	ResponseID     string
	ConversationID *string
	OwnerID        string
	Origin         Origin
	Seq            int32
	Type           string
	Role           *string
	CallID         *string
	Payload        json.RawMessage
	CreatedAt      time.Time
}

// ItemCursor is a keyset position over (created_at, id), matching the conversation
// item index. Offsets are deliberately not offered: the list is append-heavy and an
// offset shifts under concurrent writes.
type ItemCursor struct {
	CreatedAt time.Time
	ID        string
}

// InputItemPage requests one page of a response's input items.
//
// AfterSeq and AfterID together are the keyset boundary. seq alone is not
// unique within a response: two input items can share it, since nothing
// enforces uniqueness on (response_id, origin, seq). AfterID is the id half
// that makes the boundary an exact total order over (seq, id) instead of a
// seq-only comparison that can silently drop or repeat a row when a
// duplicate seq straddles a page. The API layer's "after" parameter is an
// opaque item id: resolve it to its row first and supply both AfterSeq and
// AfterID here together, never AfterSeq alone past page one.
type InputItemPage struct {
	ResponseID string
	Limit      int
	Order      SortOrder
	AfterSeq   *int32
	AfterID    *string
}

// ConversationItemPage requests one page of a conversation's items.
type ConversationItemPage struct {
	ConversationID string
	Limit          int
	Order          SortOrder
	After          *ItemCursor
}

// Conversation groups turns that share history.
type Conversation struct {
	ID        string
	OwnerID   string
	Metadata  json.RawMessage
	CreatedAt time.Time
}

// NewConversation carries the fields set at creation time.
type NewConversation struct {
	ID        string
	OwnerID   string
	Metadata  json.RawMessage
	CreatedAt time.Time
}

// PrefixBlob is the rendered upstream message array for a turn, compressed.
// Kind BlobSnapshot holds the whole prefix; BlobDelta holds only the suffix added
// on top of ParentID, which keeps disk usage linear instead of quadratic in the
// length of a conversation.
//
// PromptHash is the hash of the same bytes rebuilt from items. A mismatch means the
// rendering is not deterministic, which shows up as a metric rather than as a
// complaint about latency.
type PrefixBlob struct {
	ResponseID string
	Kind       BlobKind
	ParentID   *string
	Body       []byte
	RawLen     int32
	PromptHash []byte
	CreatedAt  time.Time
	Depth      int
}

// Job is one unit of background work, keyed by the response it produces.
type Job struct {
	ResponseID string
	State      JobState
	LockedBy   *string
	LockedAt   *time.Time
	Attempts   int32
	RunAfter   time.Time
	CreatedAt  time.Time
}

// ClaimedJob is a job together with the identity of the response it belongs to.
// OwnerID is carried out of the claim so that every subsequent read the worker
// performs stays owner-filtered exactly like a request-path read.
//
// OwnerID is nil when the response row is gone, for example because its partition
// was dropped by retention while the job lingered. Such a job is unrunnable and the
// worker must retire it rather than retry it.
type ClaimedJob struct {
	Job
	OwnerID            *string
	Model              *string
	ConversationID     *string
	PreviousResponseID *string
}

// StaleJob is a job requeued after its worker disappeared.
type StaleJob struct {
	ResponseID string
	Attempts   int32
}

// ResponseStore persists turns and walks the tree they form.
//
// The parent pointer forms a tree rather than a chain: two clients may branch from
// the same previous_response_id.
type ResponseStore interface {
	// CreateResponse writes the row that must exist before the upstream call, so
	// that a pod dying mid-stream leaves a reapable record instead of nothing.
	CreateResponse(ctx context.Context, in NewResponse) (Response, error)

	// GetResponse returns the response, or ErrNotFound if it is missing or owned
	// by somebody else.
	GetResponse(ctx context.Context, ownerID, id string) (Response, error)

	// SetResponseStatus applies a partial terminal update. It returns ErrNotFound
	// when no row matched the owner.
	SetResponseStatus(ctx context.Context, ownerID, id string, upd StatusUpdate) error

	// SetResponseUsage stores the usage object reported by the upstream.
	SetResponseUsage(ctx context.Context, ownerID, id string, usage json.RawMessage) error

	// CancelResponse moves a queued or in-progress response to cancelled. A
	// response already in a terminal state is left alone and ErrNotFound is
	// returned, because terminal states are final and a late worker must not be
	// able to resurrect one.
	CancelResponse(ctx context.Context, ownerID, id string) error

	// DeleteResponse removes the response together with its own item rows and
	// prefix blobs: nothing may survive that nothing can reach once the
	// response itself is gone, since items and prefix blobs are addressed by
	// response_id alone and never by a join back to this row (see the
	// implementation's own doc comment for why leaving either behind is a
	// correctness gap, not merely a cleanup one). Retention still owns the
	// unrelated question of trimming rows for a response nobody ever deleted.
	DeleteResponse(ctx context.Context, ownerID, id string) error

	// WalkResponseChain follows previous_response_id upward from id, at most
	// maxDepth hops. The owner filter applies at every level, not only at the
	// head, so a chain can never cross a tenant boundary even if an identifier
	// from another tenant is somehow stored as a parent.
	WalkResponseChain(ctx context.Context, ownerID, id string, maxDepth int) ([]ChainEntry, error)

	// FailStaleResponses is the reaper for turns left in progress by a pod that
	// died. It is a maintenance operation and therefore not owner-scoped; it
	// returns identifiers only and never response content.
	FailStaleResponses(ctx context.Context, olderThan time.Duration, cause json.RawMessage) ([]StaleResponse, error)
}

// ItemStore persists the individual, immutable elements of a turn.
type ItemStore interface {
	// AppendItems writes a batch of items. Callers set OwnerID on every element;
	// implementations must not infer it from anything but the caller's identity.
	AppendItems(ctx context.Context, items []Item) error

	// ListResponseItems returns every item of one response ordered by origin then
	// seq, which is replay order.
	ListResponseItems(ctx context.Context, ownerID, responseID string) ([]Item, error)

	// ListItemsForResponses fetches the items of a whole chain in one round trip.
	// Responses not owned by ownerID contribute nothing rather than causing an
	// error, so a partially foreign id list degrades to a shorter history.
	ListItemsForResponses(ctx context.Context, ownerID string, responseIDs []string) ([]Item, error)

	// CountItemsForResponses reports how many rows a chain carries without
	// fetching a single one, for a bound check that must reject an
	// oversized chain before paying for the fetch and decode it would
	// otherwise take. Owner-filtered the same way ListItemsForResponses is.
	CountItemsForResponses(ctx context.Context, ownerID string, responseIDs []string) (int64, error)

	// ListInputItems serves GET /v1/responses/{id}/input_items.
	ListInputItems(ctx context.Context, ownerID string, page InputItemPage) ([]Item, error)

	// ListConversationItems pages a conversation's items by keyset.
	ListConversationItems(ctx context.Context, ownerID string, page ConversationItemPage) ([]Item, error)

	// GetItem returns one item by identifier.
	GetItem(ctx context.Context, ownerID, id string) (Item, error)

	// GetItemByCallID resolves a tool call by its call_id column.
	GetItemByCallID(ctx context.Context, ownerID, callID string) (Item, error)

	// DeleteItem removes one item.
	DeleteItem(ctx context.Context, ownerID, id string) error

	// DeleteConversationItem removes an item only if it belongs to the given
	// conversation, so a correct identifier from another conversation still
	// yields ErrNotFound.
	DeleteConversationItem(ctx context.Context, ownerID, conversationID, itemID string) error
}

// ConversationStore persists conversations.
type ConversationStore interface {
	CreateConversation(ctx context.Context, in NewConversation) (Conversation, error)

	GetConversation(ctx context.Context, ownerID, id string) (Conversation, error)

	// SetConversationMetadata replaces the metadata object wholesale, matching the
	// contract where an update is a POST rather than a patch.
	SetConversationMetadata(ctx context.Context, ownerID, id string, metadata json.RawMessage) (Conversation, error)

	// DeleteConversation removes the conversation and, by cascade, its responses.
	DeleteConversation(ctx context.Context, ownerID, id string) error
}

// PrefixStore persists materialised rendered prompts.
//
// Tenancy caveat: prefix_blobs carries no owner_id column, so these methods cannot
// filter by owner in SQL. They are reachable only after the corresponding response
// has been resolved through ResponseStore under the owner filter, and this is the
// single place where the invariant is upheld by the caller rather than by the
// statement. Implementations must never expose these methods on a request path
// that has not already resolved the response.
type PrefixStore interface {
	// PutPrefixBlob stores the exact bytes that were sent upstream.
	PutPrefixBlob(ctx context.Context, blob PrefixBlob) error

	// GetPrefixBlob returns the most recent blob for a response.
	GetPrefixBlob(ctx context.Context, responseID string) (PrefixBlob, error)

	// WalkPrefixChain returns the nearest snapshot followed by the deltas that
	// rebuild responseID, already in apply order, at most maxDepth hops. A chain
	// that reaches the bound without finding a snapshot is incomplete and the
	// caller must fall back to rebuilding history from items.
	WalkPrefixChain(ctx context.Context, responseID string, maxDepth int) ([]PrefixBlob, error)
}

// JobStore is the background queue. It runs on Postgres with FOR UPDATE SKIP
// LOCKED and deliberately has no external broker: the queue is small, it must
// survive a restart, and adding a broker would add a second thing to operate.
//
// Unlike the other stores, jobs are internal bookkeeping and are not owner-scoped.
// Tenancy re-enters at ClaimJob, which hands the worker the owning identity so that
// everything it does afterwards is owner-filtered like any request.
type JobStore interface {
	// EnqueueJob registers background work. Enqueuing the same response twice is
	// a no-op, so a retried request cannot produce two workers for one turn.
	EnqueueJob(ctx context.Context, responseID string, runAfter time.Time) error

	// ClaimJob atomically takes one due job for workerID. It returns ErrNoJob when
	// nothing is due; concurrent workers skip each other's locked rows instead of
	// blocking.
	ClaimJob(ctx context.Context, workerID string) (ClaimedJob, error)

	// FinishJob retires a claimed job into a terminal state.
	FinishJob(ctx context.Context, responseID string, state JobState) error

	// RescheduleJob returns a claimed job to the queue, not before runAfter.
	RescheduleJob(ctx context.Context, responseID string, runAfter time.Time) error

	// ReapStaleJobs requeues jobs whose worker vanished while holding them.
	ReapStaleJobs(ctx context.Context, olderThan time.Duration) ([]StaleJob, error)

	// JobCounts reports queue depth per state for metrics.
	JobCounts(ctx context.Context) (map[JobState]int64, error)

	// OldestQueuedJobAge reports how long the oldest due job has waited.
	OldestQueuedJobAge(ctx context.Context) (time.Duration, error)
}

// MaintenanceStore drives retention and partition management.
//
// Partitioned tables enforce retention by dropping whole months, which is why
// responses, items and prefix_blobs have no row-level delete here. Conversations
// and jobs are not partitioned and so are trimmed row by row, in bounded batches.
type MaintenanceStore interface {
	// EnsurePartitions pre-creates the current month plus aheadMonths further
	// ones. It must run comfortably ahead of the clock: creating a partition
	// scans the default partition under an exclusive lock, which is cheap only
	// while the default is empty.
	EnsurePartitions(ctx context.Context, aheadMonths int) ([]string, error)

	// DropExpiredPartitions drops partitions whose entire range is older than the
	// retention window and reports the names it dropped.
	DropExpiredPartitions(ctx context.Context, retention time.Duration) ([]string, error)

	// DeleteExpiredConversations trims at most batch rows per call so that
	// retention never holds a long lock on the table.
	DeleteExpiredConversations(ctx context.Context, retention time.Duration, batch int) (int64, error)

	// DeleteFinishedJobs removes jobs that reached a terminal state before the
	// retention window.
	DeleteFinishedJobs(ctx context.Context, retention time.Duration) (int64, error)
}

// Store is the whole persistence surface behind one handle.
//
// The path where a client sends store: false touches none of it: nothing is read
// and nothing is written, which is what keeps that path alive when Postgres is not.
type Store interface {
	ResponseStore
	ItemStore
	ConversationStore
	PrefixStore
	JobStore
	MaintenanceStore

	// Ping reports whether the database is reachable, for the readiness probe.
	Ping(ctx context.Context) error

	// Close releases pooled connections.
	Close()
}
