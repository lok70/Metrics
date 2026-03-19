package persist

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
	"unicode"

	"metricscollector/internal/protocol"
)

type Persister interface {
	Persist(ctx context.Context, batch []protocol.Metric) error
}

type SQLExecutor interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

type PostgresPersister struct {
	exec  SQLExecutor
	table string
}

func NewPostgresPersister(exec SQLExecutor, table string) (*PostgresPersister, error) {
	if exec == nil {
		return nil, fmt.Errorf("executor is required")
	}
	if !isSafeTableName(table) {
		return nil, fmt.Errorf("unsafe table name: %q", table)
	}
	return &PostgresPersister{
		exec:  exec,
		table: table,
	}, nil
}

func (p *PostgresPersister) Persist(ctx context.Context, batch []protocol.Metric) error {
	if len(batch) == 0 {
		return nil
	}

	query := buildInsertQuery(p.table, len(batch))
	args := make([]any, 0, len(batch)*3)
	for _, metric := range batch {
		args = append(args,
			time.Unix(0, metric.Timestamp).UTC(),
			metric.Name,
			metric.Value,
		)
	}

	if _, err := p.exec.ExecContext(ctx, query, args...); err != nil {
		return fmt.Errorf("insert metrics batch: %w", err)
	}
	return nil
}

// NoopPersister is useful for local runs without DB wiring.
type NoopPersister struct{}

func (NoopPersister) Persist(context.Context, []protocol.Metric) error {
	return nil
}

func buildInsertQuery(table string, batchSize int) string {
	var b strings.Builder
	b.Grow(64 + batchSize*16)

	b.WriteString("INSERT INTO ")
	b.WriteString(table)
	b.WriteString(" (ts, metric_name, value) VALUES ")

	for i := 0; i < batchSize; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		base := (i * 3) + 1
		b.WriteString(fmt.Sprintf("($%d,$%d,$%d)", base, base+1, base+2))
	}

	return b.String()
}

func isSafeTableName(name string) bool {
	if name == "" {
		return false
	}
	for _, r := range name {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '.' {
			continue
		}
		return false
	}
	return true
}
