// Package sseframe builds one Server-Sent Events frame for the Responses
// streaming wire format. It exists as its own leaf, importing nothing from
// this project, specifically so two independent call sites — the HTTP
// emitter in internal/api and a test harness in internal/translate that
// must never import internal/api (that would cycle) — build a frame
// through the exact same code rather than through two implementations that
// merely started out agreeing. A same-package test of one copy cannot
// prove anything about the other copy; only deleting the second copy does.
package sseframe

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
)

// Build splices eventType and seq into payload — already-encoded JSON,
// which must be a JSON object — as its first two keys, ahead of whatever
// fields payload itself carries, and wraps the result in the two-line SSE
// frame shape: "event: TYPE\ndata: {...}\n\n". Building from already-
// compact-or-not JSON bytes rather than a Go value keeps this package
// free of any dependency on what a payload TYPE looks like; it only ever
// needs to know that the bytes it is given decode as an object.
func Build(eventType string, seq int64, payload []byte) ([]byte, error) {
	var compact bytes.Buffer
	if err := json.Compact(&compact, payload); err != nil {
		return nil, fmt.Errorf("sseframe: payload for %s is not valid json: %w", eventType, err)
	}
	body := compact.Bytes()
	if len(body) < 2 || body[0] != '{' || body[len(body)-1] != '}' {
		return nil, fmt.Errorf("sseframe: payload for %s must be a json object", eventType)
	}

	typeJSON, err := json.Marshal(eventType)
	if err != nil {
		return nil, err
	}

	var frame bytes.Buffer
	frame.Grow(len(body) + len(eventType) + 64)
	frame.WriteString("event: ")
	frame.WriteString(eventType)
	frame.WriteString("\ndata: ")
	frame.WriteString(`{"type":`)
	frame.Write(typeJSON)
	frame.WriteString(`,"sequence_number":`)
	frame.WriteString(strconv.FormatInt(seq, 10))
	if len(body) > 2 {
		frame.WriteByte(',')
		frame.Write(body[1 : len(body)-1])
	}
	frame.WriteString("}\n\n")
	return frame.Bytes(), nil
}
