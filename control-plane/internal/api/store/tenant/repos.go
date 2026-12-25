package tenant

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/api/domain"
)

// DBTX is the minimal SQL execution interface satisfied by *sql.Tx and *sql.DB.
// Tenant repositories execute solely against an injected DBTX and NEVER manage
// transactions directly.
type DBTX interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Dialect identifies the active SQL backend for placeholder rebinding and
// dialect-specific SQL syntax.
type Dialect string

const (
	DialectPostgres Dialect = "postgres"
	DialectSQLite   Dialect = "sqlite"
)

// Repos bundles all tenant-scoped repositories bound to a single Unit-of-Work
// DBTX and a verified domain.TenantID.
type Repos struct {
	tenantID    domain.TenantID
	Work        *WorkRepo
	Approvals   *ApprovalRepo
	Execution   *ExecutionRepo
	Forge       *ForgeRepo
	Sessions    *SessionRepo
	Connections *ConnectionRepo
	Catalog     *CatalogRepo
	Metering    *MeteringRepo
}

// NewRepos constructs all tenant-scoped repositories bound to dbtx and tenantID.
func NewRepos(dbtx DBTX, tenantID domain.TenantID, dialect Dialect, nowFn func() time.Time) Repos {
	tid := tenantID.Normalized()
	if nowFn == nil {
		nowFn = time.Now
	}
	base := repoBase{
		dbtx:     dbtx,
		tenantID: tid,
		dialect:  dialect,
		nowFn:    nowFn,
	}
	return Repos{
		tenantID:    tid,
		Work:        &WorkRepo{repoBase: base},
		Approvals:   &ApprovalRepo{repoBase: base},
		Execution:   &ExecutionRepo{repoBase: base},
		Forge:       &ForgeRepo{repoBase: base},
		Sessions:    &SessionRepo{repoBase: base},
		Connections: &ConnectionRepo{repoBase: base},
		Catalog:     &CatalogRepo{repoBase: base},
		Metering:    &MeteringRepo{repoBase: base},
	}
}

// TenantID returns the verified tenant identifier bound to these repositories.
func (r Repos) TenantID() domain.TenantID {
	return r.tenantID
}

type repoBase struct {
	dbtx     DBTX
	tenantID domain.TenantID
	dialect  Dialect
	nowFn    func() time.Time
}

func (b repoBase) requireTenant() (string, error) {
	if b.dbtx == nil {
		return "", domain.NewError(domain.ErrCodeStoreClosed, "repository dbtx is nil")
	}
	if err := b.tenantID.Validate(); err != nil {
		return "", err
	}
	return string(b.tenantID.Normalized()), nil
}

func (b repoBase) now() time.Time {
	if b.nowFn == nil {
		return time.Now().UTC()
	}
	return b.nowFn().UTC()
}

// rebind converts SQLite-style '?' positional placeholders outside single-quoted
// literals into PostgreSQL '$1, $2, ...' placeholders when using Postgres.
func (b repoBase) rebind(query string) string {
	if b.dialect != DialectPostgres {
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

type scanner interface {
	Scan(dest ...any) error
}

func timeToEpoch(t time.Time) float64 {
	if t.IsZero() {
		return 0
	}
	return float64(t.UTC().UnixNano()) / 1e9
}

func nullableTimeToEpoch(t *time.Time) any {
	if t == nil || t.IsZero() {
		return nil
	}
	return timeToEpoch(*t)
}

func epochToTime(epoch float64) time.Time {
	if epoch == 0 || math.IsNaN(epoch) || math.IsInf(epoch, 0) {
		return time.Time{}
	}
	sec, frac := math.Modf(epoch)
	return time.Unix(int64(sec), int64(math.Round(frac*1e9))).UTC()
}

func nullFloatToTimePtr(nf sql.NullFloat64) *time.Time {
	if !nf.Valid {
		return nil
	}
	t := epochToTime(nf.Float64)
	return &t
}

func marshalJSONObj(m map[string]any) string {
	if len(m) == 0 {
		return "{}"
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return "{}"
	}
	return string(raw)
}

func marshalJSONSlice[T any](items []T) string {
	if len(items) == 0 {
		return "[]"
	}
	raw, err := json.Marshal(items)
	if err != nil {
		return "[]"
	}
	return string(raw)
}

func unmarshalJSONObj(raw string) map[string]any {
	out := map[string]any{}
	if strings.TrimSpace(raw) == "" {
		return out
	}
	if err := json.Unmarshal([]byte(raw), &out); err != nil || out == nil {
		return map[string]any{}
	}
	return out
}

func unmarshalJSONStringSlice(raw string) []string {
	var out []string
	if strings.TrimSpace(raw) == "" {
		return []string{}
	}
	if err := json.Unmarshal([]byte(raw), &out); err != nil || out == nil {
		return []string{}
	}
	return out
}

func unmarshalJSONRoleSlice(raw string) []domain.Role {
	strs := unmarshalJSONStringSlice(raw)
	if len(strs) == 0 {
		return []domain.Role{}
	}
	roles := make([]domain.Role, 0, len(strs))
	for _, s := range strs {
		roles = append(roles, domain.Role(s))
	}
	return domain.NormalizeRoles(roles)
}

func unmarshalJSONMapSlice(raw string) []map[string]any {
	var out []map[string]any
	if strings.TrimSpace(raw) == "" {
		return []map[string]any{}
	}
	if err := json.Unmarshal([]byte(raw), &out); err != nil || out == nil {
		return []map[string]any{}
	}
	return out
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func randomHex(nBytes int) string {
	buf := make([]byte, nBytes)
	if _, err := rand.Read(buf); err != nil {
		// Fail closed: never fall back to predictable timestamps for IDs.
		panic(fmt.Sprintf("crypto/rand.Read failed: %v", err))
	}
	return hex.EncodeToString(buf)
}

func collapseWhitespace(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}
