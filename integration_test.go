package main

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

const id = "20f9e668-9b1d-4d46-a304-b6eb759780fe"

func testDB(t *testing.T) store {
	t.Helper()
	s := emptyDB(t)
	if err := migrate(t.Context(), s.db); err != nil {
		t.Fatal(err)
	}
	return s
}

func emptyDB(t *testing.T) store {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("requires disposable TEST_DATABASE_URL")
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil || (cfg.ConnConfig.Host != "127.0.0.1" && cfg.ConnConfig.Host != "localhost" && cfg.ConnConfig.Host != "/var/run/postgresql") {
		t.Fatal("use local test DB")
	}
	cfg.MaxConns = 8
	db, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("test_%x", rand.Text())
	if _, err = db.Exec(t.Context(), "CREATE SCHEMA "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		defer db.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := db.Exec(ctx, "DROP SCHEMA "+name+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	cfg.ConnConfig.RuntimeParams["search_path"] = name
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return store{pool, 0}
}

func TestConcurrentMigration(t *testing.T) {
	s := emptyDB(t)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if err := migrate(t.Context(), s.db); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	enroll(t, s)
	if err := migrate(t.Context(), s.db); err != nil {
		t.Fatal(err)
	}
	assertSQL(t, s, "SELECT count(*)=1 FROM bindings WHERE version=1")
	execSQL(t, s, "UPDATE verifier_schema SET digest='unexpected'")
	if err := migrate(t.Context(), s.db); err == nil || schemaReady(t.Context(), s.db) {
		t.Fatal("unexpected schema accepted")
	}
	assertSQL(t, s, "SELECT count(*)=1 FROM bindings WHERE version=1")
}

func TestFailedMigrationIsAtomic(t *testing.T) {
	s := emptyDB(t)
	execSQL(t, s, "CREATE TABLE outbox (original integer)")
	if err := migrate(t.Context(), s.db); err == nil {
		t.Fatal("expected schema conflict")
	}
	assertSQL(t, s, "SELECT to_regclass('bindings') IS NULL AND to_regclass('verifier_schema') IS NULL AND to_regclass('outbox') IS NOT NULL")
}

func execSQL(t *testing.T, s store, sql string, args ...any) {
	t.Helper()
	if _, err := s.db.Exec(t.Context(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

func assertSQL(t *testing.T, s store, query string) {
	t.Helper()
	var ok bool
	if err := s.db.QueryRow(t.Context(), query).Scan(&ok); err != nil || !ok {
		t.Fatalf("%s: %v", query, err)
	}
}

func enroll(t *testing.T, s store) {
	execSQL(t, s, "SELECT set_binding($1,1,'$demo1','CST_123')", id)
}

func TestFencesAndReplay(t *testing.T) {
	s := testDB(t)
	enroll(t, s)
	ctx := t.Context()
	var wg sync.WaitGroup
	claims := make(chan binding, 12)
	for range cap(claims) {
		wg.Go(func() {
			b, ok, err := s.claim(ctx)
			if err != nil {
				t.Error(err)
			}
			if ok {
				claims <- b
			}
		})
	}
	wg.Wait()
	if len(claims) != 1 {
		t.Fatalf("claimed %d times", len(claims))
	}
	first := <-claims
	execSQL(t, s, "UPDATE bindings SET lease_until=now()-interval '1 minute'")
	second, ok, err := s.claim(ctx)
	if !ok || err != nil || first.Fence == second.Fence {
		t.Fatalf("reclaim: %v", err)
	}
	stale := func(b binding) {
		r := result{Reason: "mismatch"}
		if ok, err := s.finish(ctx, b, r, decide(b, r)); err != nil || ok {
			t.Fatalf("stale applied=%t err=%v", ok, err)
		}
	}
	stale(first)
	execSQL(t, s, "SELECT set_binding($1,2,'$updated','CST_456')", id)
	stale(second)
	enroll(t, s)
	assertSQL(t, s, "SELECT state='pending' AND version=2 AND handle='$updated' FROM bindings")
	execSQL(t, s, "SELECT set_binding($1,3,NULL,NULL)", id)
	enroll(t, s)
	assertSQL(t, s, "SELECT state='inactive' AND customer_id IS NULL AND handle IS NULL AND due_at IS NULL FROM bindings")
	assertSQL(t, s, "SELECT count(*)=0 FROM outbox")
}

func TestFleetAdmissionAndCooldown(t *testing.T) {
	s := testDB(t)
	s.spacing = time.Minute
	enroll(t, s)
	execSQL(t, s, "SELECT set_binding(gen_random_uuid(),1,'demo2','CST_456')")
	ctx := t.Context()
	b, ok, err := s.claim(ctx)
	if !ok || err != nil {
		t.Fatal(err)
	}
	blocked := func() {
		if _, ok, err := s.claim(ctx); ok || err != nil {
			t.Fatalf("admission=%t err=%v", ok, err)
		}
	}
	blocked()
	r := result{"limited", time.Hour}
	if ok, err := s.finish(ctx, b, r, decide(b, r)); !ok || err != nil {
		t.Fatal(err)
	}
	execSQL(t, s, "UPDATE provider_gate SET next_slot=now()")
	blocked()
	assertSQL(t, s, "SELECT paused_until>now()+interval '59 minutes' FROM provider_gate")
	assertSQL(t, s, "SELECT count(*)=1 FROM bindings WHERE reason='limited' AND attempts=1 AND state='pending'")
}

func TestOutageAndExpiredEvidence(t *testing.T) {
	s := testDB(t)
	enroll(t, s)
	ctx := t.Context()
	for i := range 5 {
		execSQL(t, s, "UPDATE bindings SET due_at=now()")
		b, ok, err := s.claim(ctx)
		if !ok || err != nil {
			t.Fatalf("claim %d: %v", i, err)
		}
		r := result{Reason: "service"}
		if ok, err = s.finish(ctx, b, r, decide(b, r)); !ok || err != nil {
			t.Fatal(err)
		}
	}
	assertSQL(t, s, "SELECT failures=5 AND paused_until>now() FROM provider_gate")
	execSQL(t, s, "UPDATE provider_gate SET paused_until=now()")
	execSQL(t, s, "UPDATE bindings SET state='suspect',mismatch_at=now()-interval '3 hours',due_at=now()")
	b, ok, err := s.claim(ctx)
	if !ok || err != nil || b.Confirmable {
		t.Fatalf("stale evidence: %v", err)
	}
	r := result{Reason: "mismatch"}
	if ok, err = s.finish(ctx, b, r, decide(b, r)); !ok || err != nil {
		t.Fatal(err)
	}
	assertSQL(t, s, "SELECT state='suspect' AND due_at>now()+interval '14 minutes' FROM bindings")
	assertSQL(t, s, "SELECT failures=0 FROM provider_gate")
}

func TestEndToEnd(t *testing.T) {
	st := testDB(t)
	enroll(t, st)
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	p, err := producer(strings.Join(cluster.ListenAddrs(), ","), "", "", true, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	reader, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	var calls atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch calls.Add(1) {
		case 2, 4:
			w.WriteHeader(503)
		case 3, 5:
			fmt.Fprint(w, `{"customer":{"id":"CST_123","cashtag":"$renamed"}}`)
		default:
			fmt.Fprint(w, `{"customer":{"id":"CST_123","cashtag":"$demo1"}}`)
		}
	}))
	defer srv.Close()
	s := service{store: st, kafka: p, provider: fixture(t)}
	s.provider.host = strings.TrimPrefix(srv.URL, "https://")
	s.provider.client.Transport = srv.Client().Transport
	rev := int64(0)
	for i, state := range []string{"verified", "verified", "suspect", "suspect", "changed", "verified"} {
		if i > 0 {
			execSQL(t, st, "UPDATE bindings SET due_at=now()")
		}
		if i == 4 {
			execSQL(t, st, "UPDATE bindings SET mismatch_at=now()-interval '16 minutes'")
		}
		if ok, err := s.verify(ctx); err != nil || !ok {
			t.Fatalf("verify %d: %v", i, err)
		}
		assertSQL(t, st, fmt.Sprintf("SELECT state='%s' AND verified_at IS NOT NULL AND due_at>now() AND lease_until IS NULL FROM bindings", state))
		if ok, err := s.verify(ctx); err != nil || ok {
			t.Fatal("early check", err)
		}
		sent, err := s.dispatch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if i == 1 || i == 3 {
			if sent {
				t.Error("transient failure sent event")
			}
			continue
		}
		if !sent {
			t.Fatal("missing transition")
		}
		rev++
		records := reader.PollRecords(ctx, 1).Records()
		if len(records) != 1 {
			t.Fatalf("Kafka receive: %v", ctx.Err())
		}
		rec := records[0]
		var e event
		if err := json.Unmarshal(rec.Value, &e); err != nil || e.State != state || e.Version != 1 || e.Revision != rev || string(rec.Key) != id || e.BindingID != id || strings.Contains(string(rec.Value), "CST_") || strings.Contains(string(rec.Value), "$") {
			t.Fatalf("unexpected event %s", rec.Value)
		}
	}
	assertSQL(t, st, "SELECT count(*)=0 FROM outbox")
	for _, path := range []string{"/live", "/ready", "/metrics"} {
		w := httptest.NewRecorder()
		s.routes().ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 200 || path == "/metrics" && !strings.Contains(w.Body.String(), `cashtag_events_total{reason="published"} 4`) {
			t.Fatalf("%s %d %s", path, w.Code, w.Body.String())
		}
	}
}

func TestOutboxRecovery(t *testing.T) {
	s := testDB(t)
	ctx := t.Context()
	execSQL(t, s, "SELECT set_binding($1,1,'demo',NULL)", id)
	worker := service{store: s}
	if ok, err := worker.verify(ctx); err != nil || !ok {
		t.Fatal(err)
	}
	assertSQL(t, s, "SELECT state='needs_link' AND due_at IS NULL FROM bindings")
	e, a, err := s.nextEvent(ctx)
	if err != nil || !e.current {
		t.Fatal(err)
	}
	if err = s.ack(ctx, e.ID, a, true); err != nil {
		t.Fatal(err)
	}
	assertSQL(t, s, "SELECT attempts=1 AND due_at>now() FROM outbox")
	execSQL(t, s, "UPDATE outbox SET due_at=now()")
	e2, a2, err := s.nextEvent(ctx)
	if err != nil || e2.ID != e.ID || a2 != a+1 {
		t.Fatal(err)
	}
	if err = s.ack(ctx, e.ID, a, false); err != nil {
		t.Fatal(err)
	}
	assertSQL(t, s, "SELECT count(*)=1 FROM outbox")
	execSQL(t, s, "SELECT set_binding($1,2,NULL,NULL)", id)
	execSQL(t, s, "UPDATE outbox SET due_at=now()")
	if ok, err := worker.dispatch(ctx); !ok || err != nil {
		t.Fatal(err)
	}
	assertSQL(t, s, "SELECT count(*)=0 FROM outbox")
}

func TestSecureKafka(t *testing.T) {
	// Reuse the loopback certificate generated for Go's HTTPS test server.
	server := httptest.NewTLSServer(http.NotFoundHandler())
	defer server.Close()
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	password := rand.Text()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic),
		kfake.TLS(&tls.Config{MinVersion: tls.VersionTLS12, Certificates: server.TLS.Certificates}),
		kfake.EnableSASL(), kfake.Superuser("SCRAM-SHA-512", "verifier", password))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	client, err := producer(strings.Join(cluster.ListenAddrs(), ","), "verifier", password, false, roots)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := client.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte("test")}).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

func TestAtomicFailureAndRetry(t *testing.T) {
	s := testDB(t)
	enroll(t, s)
	ctx := t.Context()
	b, ok, err := s.claim(ctx)
	if !ok || err != nil {
		t.Fatal(err)
	}
	execSQL(t, s, "ALTER TABLE outbox ADD CONSTRAINT block_insert CHECK (false)")
	r := result{Reason: "match"}
	if _, err := s.finish(ctx, b, r, decide(b, r)); err == nil {
		t.Fatal("expected outbox failure")
	}
	assertSQL(t, s, "SELECT state='pending' AND verified_at IS NULL AND revision=0 FROM bindings")
	execSQL(t, s, "ALTER TABLE outbox DROP CONSTRAINT block_insert")
	if ok, err := s.finish(ctx, b, r, decide(b, r)); !ok || err != nil {
		t.Fatal(err)
	}
	if ok, err := s.finish(ctx, b, r, decide(b, r)); ok || err != nil {
		t.Fatal("result applied twice", err)
	}
	assertSQL(t, s, "SELECT count(*)=1 FROM outbox")
}

func TestServiceLifecycle(t *testing.T) {
	s := testDB(t)
	cfg := s.db.Config()
	u, err := url.Parse(os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal("invalid test URL")
	}
	q := u.Query()
	q.Set("search_path", cfg.ConnConfig.RuntimeParams["search_path"])
	u.RawQuery = q.Encode()
	t.Setenv("DATABASE_URL", u.String())
	_ = fixture(t)
	t.Setenv("WORKERS", "2")
	t.Setenv("QPS", "2")
	t.Setenv("KAFKA_LOCAL", "true")
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:9092")
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	t.Setenv("LISTEN", addr)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- run(ctx, nil) }()
	for {
		select {
		case err := <-done:
			t.Fatalf("unexpected exit: %v", err)
		case <-ctx.Done():
			t.Fatal("startup timeout")
		case <-time.After(25 * time.Millisecond):
		}
		req, _ := http.NewRequestWithContext(ctx, "GET", "http://"+addr+"/ready", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			continue
		}
		resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatal(resp.Status)
		}
		break
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown timeout")
	}
	t.Setenv("CASH_CLIENT_ID", "other")
	if err := run(t.Context(), nil); err == nil || !strings.Contains(err.Error(), "provider scope") {
		t.Fatal("allowed cross-client reuse", err)
	}
}
