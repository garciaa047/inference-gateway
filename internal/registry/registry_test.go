package registry

import (
	"context"
	"errors"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// schema keeps the test's tables apart from others in the same database.
const schema = "registry_test"

// open returns two registries on one empty schema, as two gateways would have.
// Tests that use it need a Postgres server and are skipped without one.
func open(t *testing.T) (context.Context, *Registry, *Registry) {
	t.Helper()
	addr := os.Getenv("TEST_POSTGRES_URL")
	if addr == "" {
		t.Skip("TEST_POSTGRES_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	conn, err := pgx.Connect(ctx, addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, "DROP SCHEMA IF EXISTS "+schema+" CASCADE; CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(addr)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	var regs [2]*Registry
	for i := range regs {
		if regs[i], err = Open(ctx, u.String()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(regs[i].Close)
	}
	return ctx, regs[0], regs[1]
}

func TestAddAndList(t *testing.T) {
	ctx, r, _ := open(t)
	if err := r.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if vs, err := r.List(ctx); err != nil || len(vs) != 0 {
		t.Fatalf("List of an empty registry = %v, %v", vs, err)
	}
	for _, v := range [][2]string{{"minilm", "v2"}, {"minilm", "v1"}, {"bert", "v1"}} {
		got, err := r.Add(ctx, v[0], v[1], "/models/"+v[1])
		if err != nil {
			t.Fatal(err)
		}
		if got.Model != v[0] || got.Version != v[1] || got.Artifact != "/models/"+v[1] || got.State != "registered" || got.CreatedAt.IsZero() {
			t.Errorf("Add(%v) = %+v", v, got)
		}
	}
	if _, err := r.Add(ctx, "minilm", "v1", "/other"); !errors.Is(err, ErrExists) {
		t.Errorf("adding a version twice: err = %v, want ErrExists", err)
	}
	vs, err := r.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, v := range vs {
		got = append(got, v.Model+" "+v.Version+" "+v.Artifact)
	}
	want := []string{"bert v1 /models/v1", "minilm v2 /models/v2", "minilm v1 /models/v1"}
	if len(got) != len(want) {
		t.Fatalf("List = %q, want %q", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("List[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

func TestMigrateFromTwoGatewaysAtOnce(t *testing.T) {
	ctx, a, b := open(t)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		r := a
		if i%2 == 1 {
			r = b
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := r.Migrate(ctx); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()

	if _, err := a.Add(ctx, "minilm", "v1", "/models/v1"); err != nil {
		t.Fatal(err)
	}
	// Migrating again, as after a restart, keeps what is there.
	if err := b.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if vs, err := b.List(ctx); err != nil || len(vs) != 1 {
		t.Errorf("after migrating again: List = %v, %v, want one version", vs, err)
	}
}

func TestOpenChecksURL(t *testing.T) {
	if _, err := Open(context.Background(), "postgres://localhost:notaport/x"); err == nil {
		t.Error("no error for a bad URL")
	}
}
