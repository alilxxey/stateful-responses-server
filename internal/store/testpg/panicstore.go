package testpg

import (
	"context"
	"encoding/json"
	"time"

	"github.com/stateful-responses/stateful-responses-server/internal/store"
)

// PanicStore is a store.Store whose every method panics. It exists to prove
// that a code path claiming to touch no database really touches none: give
// it a request that should short-circuit before reaching storage, and any
// call at all turns into a failed test naming the exact method that
// escaped, rather than an extra query nobody notices until production.
type PanicStore struct{}

var _ store.Store = PanicStore{}

// touched panics with the name of the method that reached storage. Every
// method below is one line calling this, so the interface can grow without
// the panic message ever drifting from the method it names. Parameters are
// all blank identifiers: no method here has any use for its arguments, since
// the panic fires before any of them could matter.
func touched(method string) {
	panic("testpg: PanicStore." + method + ": store: false path touched the database")
}

func (PanicStore) CreateResponse(_ context.Context, _ store.NewResponse) (store.Response, error) {
	touched("CreateResponse")
	return store.Response{}, nil
}

func (PanicStore) GetResponse(_ context.Context, _, _ string) (store.Response, error) {
	touched("GetResponse")
	return store.Response{}, nil
}

func (PanicStore) SetResponseStatus(_ context.Context, _, _ string, _ store.StatusUpdate) error {
	touched("SetResponseStatus")
	return nil
}

func (PanicStore) SetResponseUsage(_ context.Context, _, _ string, _ json.RawMessage) error {
	touched("SetResponseUsage")
	return nil
}

func (PanicStore) CancelResponse(_ context.Context, _, _ string) error {
	touched("CancelResponse")
	return nil
}

func (PanicStore) DeleteResponse(_ context.Context, _, _ string) error {
	touched("DeleteResponse")
	return nil
}

func (PanicStore) WalkResponseChain(_ context.Context, _, _ string, _ int) ([]store.ChainEntry, error) {
	touched("WalkResponseChain")
	return nil, nil
}

func (PanicStore) FailStaleResponses(_ context.Context, _ time.Duration, _ json.RawMessage) ([]store.StaleResponse, error) {
	touched("FailStaleResponses")
	return nil, nil
}

func (PanicStore) AppendItems(_ context.Context, _ []store.Item) error {
	touched("AppendItems")
	return nil
}

func (PanicStore) ListResponseItems(_ context.Context, _, _ string) ([]store.Item, error) {
	touched("ListResponseItems")
	return nil, nil
}

func (PanicStore) ListItemsForResponses(_ context.Context, _ string, _ []string) ([]store.Item, error) {
	touched("ListItemsForResponses")
	return nil, nil
}

func (PanicStore) CountItemsForResponses(_ context.Context, _ string, _ []string) (int64, error) {
	touched("CountItemsForResponses")
	return 0, nil
}

func (PanicStore) ListInputItems(_ context.Context, _ string, _ store.InputItemPage) ([]store.Item, error) {
	touched("ListInputItems")
	return nil, nil
}

func (PanicStore) ListConversationItems(_ context.Context, _ string, _ store.ConversationItemPage) ([]store.Item, error) {
	touched("ListConversationItems")
	return nil, nil
}

func (PanicStore) GetItem(_ context.Context, _, _ string) (store.Item, error) {
	touched("GetItem")
	return store.Item{}, nil
}

func (PanicStore) GetItemByCallID(_ context.Context, _, _ string) (store.Item, error) {
	touched("GetItemByCallID")
	return store.Item{}, nil
}

func (PanicStore) DeleteItem(_ context.Context, _, _ string) error {
	touched("DeleteItem")
	return nil
}

func (PanicStore) DeleteConversationItem(_ context.Context, _, _, _ string) error {
	touched("DeleteConversationItem")
	return nil
}

func (PanicStore) CreateConversation(_ context.Context, _ store.NewConversation) (store.Conversation, error) {
	touched("CreateConversation")
	return store.Conversation{}, nil
}

func (PanicStore) GetConversation(_ context.Context, _, _ string) (store.Conversation, error) {
	touched("GetConversation")
	return store.Conversation{}, nil
}

func (PanicStore) SetConversationMetadata(_ context.Context, _, _ string, _ json.RawMessage) (store.Conversation, error) {
	touched("SetConversationMetadata")
	return store.Conversation{}, nil
}

func (PanicStore) DeleteConversation(_ context.Context, _, _ string) error {
	touched("DeleteConversation")
	return nil
}

func (PanicStore) PutPrefixBlob(_ context.Context, _ store.PrefixBlob) error {
	touched("PutPrefixBlob")
	return nil
}

func (PanicStore) GetPrefixBlob(_ context.Context, _ string) (store.PrefixBlob, error) {
	touched("GetPrefixBlob")
	return store.PrefixBlob{}, nil
}

func (PanicStore) WalkPrefixChain(_ context.Context, _ string, _ int) ([]store.PrefixBlob, error) {
	touched("WalkPrefixChain")
	return nil, nil
}

func (PanicStore) EnqueueJob(_ context.Context, _ string, _ time.Time) error {
	touched("EnqueueJob")
	return nil
}

func (PanicStore) ClaimJob(_ context.Context, _ string) (store.ClaimedJob, error) {
	touched("ClaimJob")
	return store.ClaimedJob{}, nil
}

func (PanicStore) FinishJob(_ context.Context, _ string, _ store.JobState) error {
	touched("FinishJob")
	return nil
}

func (PanicStore) RescheduleJob(_ context.Context, _ string, _ time.Time) error {
	touched("RescheduleJob")
	return nil
}

func (PanicStore) ReapStaleJobs(_ context.Context, _ time.Duration) ([]store.StaleJob, error) {
	touched("ReapStaleJobs")
	return nil, nil
}

func (PanicStore) JobCounts(_ context.Context) (map[store.JobState]int64, error) {
	touched("JobCounts")
	return nil, nil
}

func (PanicStore) OldestQueuedJobAge(_ context.Context) (time.Duration, error) {
	touched("OldestQueuedJobAge")
	return 0, nil
}

func (PanicStore) EnsurePartitions(_ context.Context, _ int) ([]string, error) {
	touched("EnsurePartitions")
	return nil, nil
}

func (PanicStore) DropExpiredPartitions(_ context.Context, _ time.Duration) ([]string, error) {
	touched("DropExpiredPartitions")
	return nil, nil
}

func (PanicStore) DeleteExpiredConversations(_ context.Context, _ time.Duration, _ int) (int64, error) {
	touched("DeleteExpiredConversations")
	return 0, nil
}

func (PanicStore) DeleteFinishedJobs(_ context.Context, _ time.Duration) (int64, error) {
	touched("DeleteFinishedJobs")
	return 0, nil
}

func (PanicStore) Ping(_ context.Context) error {
	touched("Ping")
	return nil
}

func (PanicStore) Close() {
	touched("Close")
}
