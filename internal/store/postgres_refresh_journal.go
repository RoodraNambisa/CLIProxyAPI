package store

import (
	"context"
	"database/sql"
	"errors"
	"sync"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v6/sdk/cliproxy/auth"
)

type postgresRefreshJournal struct {
	store  *PostgresStore
	table  string
	owners sync.Map
}

// RefreshJournalFor uses PostgreSQL rather than the replaceable auth mirror.
func (s *PostgresStore) RefreshJournalFor(*cliproxyauth.Auth) (codex.RefreshJournal, error) {
	if s == nil || s.db == nil {
		return nil, &codex.RefreshPreSendError{Stage: "claim"}
	}
	name := s.cfg.AuthTable
	if name == "" {
		name = defaultAuthTable
	}
	name += "_refresh_journal"
	// PostgreSQL silently truncates longer identifiers, risking a collision.
	if len(name) > 63 {
		return nil, &codex.RefreshPreSendError{Stage: "claim"}
	}
	return &postgresRefreshJournal{store: s, table: s.fullTableName(name)}, nil
}

func (j *postgresRefreshJournal) RefreshJournalScope() any { return j.store }

// Initialize lazily on undefined_table only. The advisory lock serializes
// concurrent first exchanges, including across schema search-path aliases.
func (j *postgresRefreshJournal) initTable(ctx context.Context) error {
	tx, errBegin := j.store.db.BeginTx(ctx, nil)
	if errBegin != nil {
		return errBegin
	}
	defer func() { _ = tx.Rollback() }()
	if _, errLock := tx.ExecContext(ctx, authRecordAdvisoryLockQuery, "cliproxyapi", "codex-refresh-schema"); errLock != nil {
		return errLock
	}
	if _, errCreate := tx.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS "+j.table+" (id TEXT PRIMARY KEY, receipt BYTEA)"); errCreate != nil {
		return errCreate
	}
	return tx.Commit()
}

func (j *postgresRefreshJournal) RefreshClaim(ctx context.Context, key string) (bool, error) {
	if !codex.ValidRefreshKey(key) {
		return false, &codex.RefreshPreSendError{Stage: "claim"}
	}
	query := "INSERT INTO " + j.table + " (id) VALUES ($1) ON CONFLICT (id) DO NOTHING"
	result, errInsert := j.store.db.ExecContext(ctx, query, key)
	var pgErr *pgconn.PgError
	if errors.As(errInsert, &pgErr) && pgErr.Code == "42P01" {
		if errInit := j.initTable(ctx); errInit != nil {
			return false, &codex.RefreshPreSendError{Stage: "claim"}
		}
		result, errInsert = j.store.db.ExecContext(ctx, query, key)
	}
	if errInsert != nil {
		return false, errors.New("postgres refresh claim failed")
	}
	count, errCount := result.RowsAffected()
	if errCount != nil || count < 0 || count > 1 {
		return false, errors.New("unexpected refresh claim result")
	}
	if count == 1 {
		j.owners.Store(key, struct{}{})
	}
	return count == 1, nil
}

func (j *postgresRefreshJournal) RefreshRead(ctx context.Context, key string) ([]byte, error) {
	var receipt []byte
	errRead := j.store.db.QueryRowContext(ctx, "SELECT receipt FROM "+j.table+" WHERE id = $1", key).Scan(&receipt)
	if errors.Is(errRead, sql.ErrNoRows) {
		return nil, nil
	}
	if errRead != nil {
		return nil, errors.New("postgres refresh read failed")
	}
	if receipt == nil {
		return []byte(codex.PendingRefreshReceipt), nil
	}
	if len(receipt) == 0 || len(receipt) > codex.MaxRefreshReceiptBytes {
		return nil, errors.New("invalid refresh receipt")
	}
	return receipt, nil
}

func (j *postgresRefreshJournal) RefreshComplete(ctx context.Context, key string, data []byte) error {
	if _, owned := j.owners.LoadAndDelete(key); !owned || len(data) == 0 || len(data) > codex.MaxRefreshReceiptBytes {
		return errors.New("unowned refresh claim or invalid receipt")
	}
	return checkRefreshMutation(j.store.db.ExecContext(ctx, "UPDATE "+j.table+" SET receipt = $2 WHERE id = $1 AND receipt IS NULL", key, data))
}

func (j *postgresRefreshJournal) RefreshRelease(ctx context.Context, key string) error {
	if _, owned := j.owners.LoadAndDelete(key); !owned {
		return errors.New("unowned refresh claim")
	}
	// A transaction prevents database/sql from retrying a DELETE on a new
	// connection after a transport failure and erasing a subsequent claim.
	tx, errBegin := j.store.db.BeginTx(ctx, nil)
	if errBegin != nil {
		return errors.New("postgres refresh release failed")
	}
	defer func() { _ = tx.Rollback() }()
	if errDelete := checkRefreshMutation(tx.ExecContext(ctx, "DELETE FROM "+j.table+" WHERE id = $1 AND receipt IS NULL", key)); errDelete != nil {
		return errDelete
	}
	if errCommit := tx.Commit(); errCommit != nil {
		return errors.New("postgres refresh release outcome unknown")
	}
	return nil
}

func checkRefreshMutation(result sql.Result, err error) error {
	if err == nil {
		if count, errCount := result.RowsAffected(); errCount == nil && count == 1 {
			return nil
		}
	}
	return errors.New("postgres refresh mutation failed")
}
