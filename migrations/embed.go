// Package migrations carries the schema as an embedded filesystem so the server
// image can apply it without shipping the source tree or a migration tool. The
// same files are what the goose CLI reads from disk, so a migration applied by
// the binary and one applied from a checkout are the same migration.
package migrations

import "embed"

// FS holds every migration in goose format, numbered and applied in name order.
//
//go:embed *.sql
var FS embed.FS

// Dir is the path to pass alongside FS. It is "." because the embed is rooted at
// this package rather than at the repository.
const Dir = "."
