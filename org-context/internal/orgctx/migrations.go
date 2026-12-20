package orgctx

import (
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"fmt"
	"io/fs"
	"regexp"
	"sort"
	"strings"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

var reMigrationFile = regexp.MustCompile(`^(\d+)_(.+)\.sql$`)

// Migration represents one SQL schema migration file.
type Migration struct {
	Version  string
	Name     string
	SQL      string
	Checksum string
}

// DiscoverMigrations returns all embedded SQL migrations ordered by version,
// substituting vector(1536) with vector(<dim>) when dim > 0.
func DiscoverMigrations(embeddingDim int) ([]Migration, error) {
	if embeddingDim <= 0 {
		embeddingDim = DefaultEmbeddingDimension
	}
	entries, err := fs.ReadDir(migrationsFS, "migrations")
	if err != nil {
		return nil, fmt.Errorf("read embedded migrations: %w", err)
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name() < entries[j].Name()
	})
	var out []Migration
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		m := reMigrationFile.FindStringSubmatch(entry.Name())
		if m == nil {
			continue
		}
		raw, err := fs.ReadFile(migrationsFS, "migrations/"+entry.Name())
		if err != nil {
			return nil, fmt.Errorf("read migration %s: %w", entry.Name(), err)
		}
		sqlText := RenderMigrationSQL(string(raw), embeddingDim)
		sum := sha256.Sum256([]byte(sqlText))
		out = append(out, Migration{
			Version:  m[1],
			Name:     m[2],
			SQL:      sqlText,
			Checksum: hex.EncodeToString(sum[:]),
		})
	}
	return out, nil
}

// RenderMigrationSQL substitutes vector(1536) with vector(<dim>).
func RenderMigrationSQL(sqlText string, embeddingDim int) string {
	if embeddingDim <= 0 || embeddingDim == DefaultEmbeddingDimension {
		return sqlText
	}
	return strings.ReplaceAll(sqlText, fmt.Sprintf("vector(%d)", DefaultEmbeddingDimension), fmt.Sprintf("vector(%d)", embeddingDim))
}
