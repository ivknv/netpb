package database

import (
	"context"
	"database/sql"
)

type queryBase struct {
	stmt *sql.Stmt
}

func (q *queryBase) Prepare(ctx context.Context, db *sql.DB, query string) error {
	stmt, err := db.PrepareContext(ctx, query)
	if err != nil {
		return err
	}

	q.stmt = stmt
	return nil
}

func (q *queryBase) Stmt(ctx context.Context, tx *sql.Tx) *sql.Stmt {
	return tx.StmtContext(ctx, q.stmt)
}

func (q *queryBase) Close() error {
	if q.stmt != nil {
		return q.stmt.Close()
	}

	return nil
}
