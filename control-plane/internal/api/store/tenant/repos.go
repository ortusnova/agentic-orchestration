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

// Rebind converts SQLite-style '?' positional placeholders outside single-quoted
// literals into PostgreSQL '$1, $2, ...' placeholders when using Postgres.
func Rebind(dialect Dialect, query string) string {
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

func (b repoBase) rebind(query string) string {
	return Rebind(b.dialect, query)
}

type scanner interface {
	Scan(dest ...any) error
}

// TimeToEpoch converts a UTC timestamp to fractional Unix epoch seconds.
func TimeToEpoch(t time.Time) float64 {
	if t.IsZero() {
		return 0
	}
	return float64(t.UTC().UnixNano()) / 1e9
}

func timeToEpoch(t time.Time) float64 {
	return TimeToEpoch(t)
}

func nullableTimeToEpoch(t *time.Time) any {
	if t == nil || t.IsZero() {
		return nil
	}
	return TimeToEpoch(*t)
}

// EpochToTime converts fractional Unix epoch seconds back to a UTC time.Time.
func EpochToTime(epoch float64) time.Time {
	if epoch == 0 || math.IsNaN(epoch) || math.IsInf(epoch, 0) {
		return time.Time{}
	}
	sec, frac := math.Modf(epoch)
	return time.Unix(int64(sec), int64(math.Round(frac*1e9))).UTC()
}

func epochToTime(epoch float64) time.Time {
	return EpochToTime(epoch)
}

func nullFloatToTimePtr(nf sql.NullFloat64) *time.Time {
	if !nf.Valid {
		return nil
	}
	t := EpochToTime(nf.Float64)
	return &t
}

func marshalJSONObj(m map[string]any) (string, error) {
	if len(m) == 0 {
		return "{}", nil
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return "", domain.WrapError(domain.ErrCodeValidation, "invalid JSON object metadata", err)
	}
	return string(raw), nil
}

func marshalJSONSlice[T any](items []T) (string, error) {
	if len(items) == 0 {
		return "[]", nil
	}
	raw, err := json.Marshal(items)
	if err != nil {
		return "", domain.WrapError(domain.ErrCodeValidation, "invalid JSON array payload", err)
	}
	return string(raw), nil
}

func unmarshalJSONObj(raw string) (map[string]any, error) {
	out := map[string]any{}
	if strings.TrimSpace(raw) == "" {
		return out, nil
	}
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, fmt.Errorf("decode persisted JSON object: %w", err)
	}
	if out == nil {
		return map[string]any{}, nil
	}
	return out, nil
}

func unmarshalJSONSlice[T any](raw string) ([]T, error) {
	if strings.TrimSpace(raw) == "" {
		return []T{}, nil
	}
	var out []T
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, fmt.Errorf("decode persisted JSON array: %w", err)
	}
	if out == nil {
		return []T{}, nil
	}
	return out, nil
}

func unmarshalJSONStringSlice(raw string) ([]string, error) {
	return unmarshalJSONSlice[string](raw)
}

func unmarshalJSONRoleSlice(raw string) ([]domain.Role, error) {
	strs, err := unmarshalJSONStringSlice(raw)
	if err != nil {
		return nil, err
	}
	if len(strs) == 0 {
		return []domain.Role{}, nil
	}
	roles := make([]domain.Role, 0, len(strs))
	for _, s := range strs {
		roles = append(roles, domain.Role(s))
	}
	return domain.NormalizeRoles(roles), nil
}

func unmarshalJSONMapSlice(raw string) ([]map[string]any, error) {
	return unmarshalJSONSlice[map[string]any](raw)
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
