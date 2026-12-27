package system

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

// DBTX is the minimal SQL execution interface satisfied by both *sql.DB and
// *sql.Tx. Repositories accept DBTX and never manage transactions directly.
type DBTX interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Dialect identifies the active SQL backend.
type Dialect string

const (
	DialectPostgres Dialect = "postgres"
	DialectSQLite   Dialect = "sqlite"
)

// Repos groups all system-level repositories bound to a single Store.System
// unit-of-work transaction.
type Repos struct {
	Tenants *TenantRepo
	Tokens  *ControlTokenRepo
}

// NewRepos constructs system repositories sharing dbtx, dialect, and clock.
func NewRepos(dbtx DBTX, dialect Dialect, nowFn func() time.Time) Repos {
	if nowFn == nil {
		nowFn = time.Now
	}
	return Repos{
		Tenants: &TenantRepo{
			db:      dbtx,
			dialect: dialect,
			nowFn:   nowFn,
		},
		Tokens: &ControlTokenRepo{
			db:      dbtx,
			dialect: dialect,
		},
	}
}

// rebind converts SQLite-style '?' positional placeholders outside single-quoted
// literals into PostgreSQL '$1, $2, ...' placeholders when using Postgres.
func rebind(dialect Dialect, query string) string {
	if dialect != DialectPostgres {
		return query
	}
	var out strings.Builder
	out.Grow(len(query) + 16)
	inSingle := false
	param := 0
	for i := 0; i < len(query); i++ {
		ch := query[i]
		if inSingle {
			out.WriteByte(ch)
			if ch == '\'' {
				if i+1 < len(query) && query[i+1] == '\'' {
					out.WriteByte('\'')
					i++
					continue
				}
				inSingle = false
			}
			continue
		}
		if ch == '\'' {
			inSingle = true
			out.WriteByte(ch)
			continue
		}
		if ch == '?' {
			param++
			out.WriteByte('$')
			out.WriteString(strconv.Itoa(param))
			continue
		}
		out.WriteByte(ch)
	}
	return out.String()
}

func timeToEpoch(t time.Time) float64 {
	if t.IsZero() {
		return 0
	}
	return float64(t.UTC().UnixNano()) / 1e9
}

func epochToTime(epoch float64) time.Time {
	if epoch == 0 || math.IsNaN(epoch) || math.IsInf(epoch, 0) {
		return time.Time{}
	}
	sec, frac := math.Modf(epoch)
	return time.Unix(int64(sec), int64(math.Round(frac*1e9))).UTC()
}

func marshalJSONRoleSlice(roles []domain.Role) (string, error) {
	if len(roles) == 0 {
		return "[]", nil
	}
	raw, err := json.Marshal(roles)
	if err != nil {
		return "", domain.WrapError(domain.ErrCodeValidation, "invalid roles JSON payload", err)
	}
	return string(raw), nil
}

func unmarshalJSONRoleSlice(raw string) ([]domain.Role, error) {
	if strings.TrimSpace(raw) == "" {
		return []domain.Role{}, nil
	}
	var strs []string
	if err := json.Unmarshal([]byte(raw), &strs); err != nil {
		return nil, fmt.Errorf("decode persisted roles JSON: %w", err)
	}
	if len(strs) == 0 {
		return []domain.Role{}, nil
	}
	roles := make([]domain.Role, 0, len(strs))
	for _, s := range strs {
		roles = append(roles, domain.Role(s))
	}
	norm := domain.NormalizeRoles(roles)
	if len(norm) == 0 {
		return []domain.Role{}, nil
	}
	return norm, nil
}
