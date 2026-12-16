package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

var version = "v0.1.0-rc.1"
var revision = "development"

var regionCode = regexp.MustCompile(`^[A-Z]{3}$`)

func setting(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func number(key string, fallback, limit int) (int, error) {
	n, err := strconv.Atoi(setting(key, strconv.Itoa(fallback)))
	if err != nil || n < 1 || n > limit {
		return 0, fmt.Errorf("invalid %s", key)
	}
	return n, nil
}

func provider() (cashApp, error) {
	c := cashApp{host: "sandbox.api.cash.app", region: os.Getenv("CASH_REGION"),
		clientID: os.Getenv("CASH_CLIENT_ID"), keyID: os.Getenv("CASH_KEY_ID"), secret: os.Getenv("CASH_SECRET"),
		client: &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	switch setting("CASH_ENV", "sandbox") {
	case "sandbox":
	case "production":
		c.host = "api.cash.app"
	default:
		return c, errors.New("invalid CASH_ENV")
	}
	if !regionCode.MatchString(c.region) || c.secret == "" || c.clientID == "" || c.keyID == "" || strings.ContainsAny(c.clientID+c.keyID, " \t\r\n") {
		return c, errors.New("invalid Cash App settings")
	}
	return c, nil
}

func localBrokers(list string) bool {
	for _, addr := range strings.Split(list, ",") {
		host, _, err := net.SplitHostPort(addr)
		if err != nil || !net.ParseIP(host).IsLoopback() {
			return false
		}
	}
	return true
}

func run(ctx context.Context, args []string) error {
	mode := "serve"
	if len(args) == 1 {
		mode = args[0]
	}
	if len(args) > 1 {
		return errors.New("expected one command")
	}
	switch mode {
	case "version":
		fmt.Println("cashtag-verifier", version, revision)
		return nil
	case "demo":
		return demo(ctx, os.Stdout)
	case "serve", "migrate":
	default:
		return errors.New("usage: cashtag-verifier [serve|migrate|demo|version]")
	}
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return errors.New("missing DATABASE_URL")
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return errors.New("invalid DATABASE_URL")
	}
	if os.Getenv("CASH_ENV") == "production" {
		tls := cfg.ConnConfig.TLSConfig
		if tls == nil || tls.InsecureSkipVerify || len(cfg.ConnConfig.Fallbacks) > 0 {
			return errors.New("require sslmode=verify-full")
		}
	}
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return errors.New("database configuration failed")
	}
	defer db.Close()
	startup, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if mode == "migrate" {
		return migrate(startup, db)
	}
	if !schemaReady(startup, db) {
		return errors.New("database unavailable or schema mismatch, check migration")
	}
	c, err := provider()
	if err != nil {
		return err
	}
	workers, err := number("WORKERS", 4, 32)
	if err != nil {
		return err
	}
	qps, err := number("QPS", 5, 50)
	if err != nil {
		return err
	}
	brokers, user, pass := os.Getenv("KAFKA_BROKERS"), os.Getenv("KAFKA_USER"), os.Getenv("KAFKA_PASSWORD")
	local := os.Getenv("KAFKA_LOCAL") == "true"
	if brokers == "" || local && (c.host == "api.cash.app" || !localBrokers(brokers)) || !local && (user == "" || pass == "") {
		return errors.New("invalid Kafka settings")
	}
	kafka, err := producer(brokers, user, pass, local, nil)
	if err != nil {
		return errors.New("Kafka configuration failed")
	}
	defer kafka.Close()
	s := service{store: store{db, time.Second / time.Duration(qps)}, provider: c, kafka: kafka}
	var ready bool
	if db.QueryRow(startup, `UPDATE provider_gate SET client_scope=$1
		WHERE client_scope IS NULL OR client_scope=$1 RETURNING singleton`, c.host+"/"+c.clientID).Scan(&ready) != nil {
		return errors.New("check database, migration and provider scope")
	}
	listener, err := net.Listen("tcp", setting("LISTEN", "127.0.0.1:9090"))
	if err != nil {
		return errors.New("monitoring address unavailable")
	}
	server := &http.Server{Handler: s.routes(), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	failure := make(chan error, 1)
	go func() { failure <- server.Serve(listener) }()
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() { s.loop(ctx, s.verify, s.spacing) })
	}
	wg.Go(func() { s.loop(ctx, s.dispatch, 250*time.Millisecond) })
	slog.Info("verifier started", "version", version, "revision", revision, "workers", workers, "qps", qps, "host", c.host)
	select {
	case <-ctx.Done():
	case <-failure:
		err = errors.New("monitoring server stopped")
	}
	stop()
	shutdown, done := context.WithTimeout(context.Background(), 5*time.Second)
	defer done()
	_ = server.Shutdown(shutdown)
	wg.Wait()
	return err
}

func errorType(err error) string { return fmt.Sprintf("%T", err) }

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		slog.Error("stopped", "cause", err.Error())
		os.Exit(1)
	}
}
