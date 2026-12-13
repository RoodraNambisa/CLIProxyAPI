package store

import (
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/router-for-me/CLIProxyAPI/v6/internal/auth/codex"
)

func TestPostgresRefreshJournalLazySchemaAndClaimOwnership(t *testing.T) {
	backend := &postgresStoreTestBackend{
		execErrors:   []error{&pgconn.PgError{Code: "42P01"}},
		queryColumns: []string{"receipt"}, queryRows: [][]driver.Value{{nil}},
	}
	store := &PostgresStore{db: newPostgresStoreTestSQLDB(t, backend), cfg: PostgresStoreConfig{Schema: `schema"quoted`, AuthTable: "grants"}}
	journal, errJournal := store.RefreshJournalFor(nil)
	if errJournal != nil || len(backend.execCallsSnapshot()) != 0 {
		t.Fatalf("eager initialization: %v", errJournal)
	}
	key := strings.Repeat("a", 64)
	if ok, errClaim := journal.RefreshClaim(t.Context(), key); !ok || errClaim != nil {
		t.Fatal(errClaim)
	}
	calls := backend.execCallsSnapshot()
	if len(calls) != 4 || !strings.Contains(calls[1].query, "pg_advisory_xact_lock") ||
		!strings.Contains(calls[2].query, `CREATE TABLE IF NOT EXISTS "schema""quoted"."grants_refresh_journal"`) ||
		calls[0].query != calls[3].query || !strings.Contains(calls[3].query, "ON CONFLICT (id) DO NOTHING") || backend.commitCount != 1 {
		t.Fatal("first claim did not serialize DDL and retry the insert")
	}
	if got, errRead := journal.RefreshRead(t.Context(), key); errRead != nil || string(got) != codex.PendingRefreshReceipt {
		t.Fatal("missing pending receipt", errRead)
	}
	peer, _ := store.RefreshJournalFor(nil)
	if peer.RefreshRelease(t.Context(), key) == nil || peer.RefreshComplete(t.Context(), key, []byte("fixture")) == nil {
		t.Fatal("non-owner mutated claim")
	}
	if errComplete := journal.RefreshComplete(t.Context(), key, []byte("fixture")); errComplete != nil {
		t.Fatal(errComplete)
	}
	if journal.RefreshRelease(t.Context(), key) == nil {
		t.Fatal("released completed claim")
	}
	if ok, errClaim := peer.RefreshClaim(t.Context(), strings.Repeat("b", 64)); !ok || errClaim != nil {
		t.Fatal(errClaim)
	}
	if errRelease := peer.RefreshRelease(t.Context(), strings.Repeat("b", 64)); errRelease != nil {
		t.Fatal(errRelease)
	}
	calls = backend.execCallsSnapshot()
	if len(calls) != 7 || !strings.Contains(calls[4].query, "AND receipt IS NULL") || !strings.Contains(calls[6].query, "AND receipt IS NULL") || backend.commitCount != 2 {
		t.Fatal("unsafe receipt mutation")
	}
}

func TestPostgresRefreshJournalFailureIsConservative(t *testing.T) {
	for _, tc := range []struct {
		name string
		errs []error
		pre  bool
	}{
		{"insert", []error{errors.New("secret-db")}, false},
		{"ddl", []error{&pgconn.PgError{Code: "42P01"}, nil, errors.New("secret-ddl")}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := &postgresStoreTestBackend{execErrors: tc.errs}
			journal, errJournal := (&PostgresStore{db: newPostgresStoreTestSQLDB(t, backend), cfg: PostgresStoreConfig{AuthTable: "grants"}}).RefreshJournalFor(nil)
			if errJournal != nil {
				t.Fatal(errJournal)
			}
			claimed, errClaim := journal.RefreshClaim(t.Context(), strings.Repeat("f", 64))
			if claimed || errClaim == nil || codex.IsRefreshPreSendError(errClaim) != tc.pre || strings.Contains(errClaim.Error(), "secret") {
				t.Fatalf("unsafe claim: %v", errClaim)
			}
			if tc.pre && backend.rollbackCount != 1 {
				t.Fatal("missing schema rollback")
			}
		})
	}
	if checkRefreshMutation(driver.RowsAffected(0), nil) == nil {
		t.Fatal("missing claim treated as success")
	}
}
