package auth

import "context"

// None accepts every request and returns one fixed owner_id. It is meant for
// single-tenant deployments that terminate authentication in front of the
// server; there is no isolation between callers under this mode.
type None struct {
	ownerID string
}

func NewNone(ownerID string) *None {
	if ownerID == "" {
		ownerID = "anonymous"
	}
	return &None{ownerID: ownerID}
}

func (n *None) Authenticate(_ context.Context, _ string) (string, error) {
	return n.ownerID, nil
}

func (n *None) Mode() string { return ModeNone }
