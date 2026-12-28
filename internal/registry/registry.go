// Package registry stores which versions of each model exist, in Postgres.
package registry

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrExists is returned by Add for a version that was added before.
var ErrExists = errors.New("model version already exists")

// Version is one version of a model.
type Version struct {
	Model     string    `json:"model"`
	Version   string    `json:"version"`
	Artifact  string    `json:"artifact"`
	State     string    `json:"state"`
	CreatedAt time.Time `json:"created_at"`
}

// Registry reads and writes model versions.
type Registry struct {
	db *pgxpool.Pool
}

// Open checks the database URL. It does not connect yet, so it also works while
// Postgres is down.
func Open(ctx context.Context, url string) (*Registry, error) {
	db, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	return &Registry{db: db}, nil
}

// Close closes the connections to the database.
func (r *Registry) Close() { r.db.Close() }

//go:embed migrations/*.sql
var migrations embed.FS

// migrationLock is the advisory lock held while migrating. The number has no
// meaning, it only has to be the same in every gateway.
const migrationLock = 7205318846

// Migrate brings the tables up to date. It runs the files in migrations that have
// not run yet, in order of their names, in one transaction. Gateways that start
// at the same time wait for each other.
func (r *Registry) Migrate(ctx context.Context) error {
	files, err := fs.Glob(migrations, "migrations/*.sql") // sorted by name
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", int64(migrationLock)); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
			name       text        PRIMARY KEY,
			applied_at timestamptz NOT NULL DEFAULT now()
		)`); err != nil {
			return err
		}
		for _, file := range files {
			tag, err := tx.Exec(ctx, "INSERT INTO schema_migrations (name) VALUES ($1) ON CONFLICT DO NOTHING", file)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				continue // ran before
			}
			sql, err := migrations.ReadFile(file)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, string(sql)); err != nil {
				return fmt.Errorf("%s: %w", file, err)
			}
		}
		return nil
	})
}

const columns = "model, version, artifact, state, created_at"

// Add stores a new version and returns it as stored, or ErrExists.
func (r *Registry) Add(ctx context.Context, model, version, artifact string) (Version, error) {
	rows, _ := r.db.Query(ctx, "INSERT INTO model_versions (model, version, artifact) VALUES ($1, $2, $3) RETURNING "+columns, model, version, artifact)
	v, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[Version])
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" { // unique_violation
		return Version{}, ErrExists
	}
	return v, err
}

// List returns all versions, those of one model together and the oldest first.
func (r *Registry) List(ctx context.Context) ([]Version, error) {
	rows, _ := r.db.Query(ctx, "SELECT "+columns+" FROM model_versions ORDER BY model, created_at, version")
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Version])
}
