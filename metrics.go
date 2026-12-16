package main

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

type metrics struct{ counters sync.Map }

func (m *metrics) count(name string) {
	c, _ := m.counters.LoadOrStore(name, new(atomic.Uint64))
	c.(*atomic.Uint64).Add(1)
}

func (s *service) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /live", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		var ok bool
		if s.db.QueryRow(ctx, `SELECT EXISTS(SELECT FROM provider_gate) AND
 to_regclass('bindings') IS NOT NULL AND to_regclass('outbox') IS NOT NULL`).Scan(&ok) != nil || !ok {
			http.Error(w, "database unavailable", 503)
		}
	})
	mux.HandleFunc("GET /metrics", s.scrape)
	return mux
}

func (s *service) scrape(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	var lag, age, pause float64
	var review int64
	err := s.db.QueryRow(ctx, `SELECT
 greatest(0,extract(epoch FROM now()-(SELECT min(due_at) FROM bindings))),
 greatest(0,extract(epoch FROM now()-(SELECT min(created_at) FROM outbox))),
 greatest(0,extract(epoch FROM paused_until-now())),
 (SELECT count(*) FROM bindings WHERE state IN ('suspect','changed','unavailable','invalid_format','needs_link'))
 FROM provider_gate`).Scan(&lag, &age, &pause, &review)
	if err != nil {
		http.Error(w, "metrics unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(w, "cashtag_overdue_seconds %g\ncashtag_outbox_age_seconds %g\ncashtag_pause_seconds %g\ncashtag_review_bindings %d\n", lag, age, pause, review)
	s.metrics.counters.Range(func(k, v any) bool {
		fmt.Fprintf(w, "cashtag_events_total{reason=%q} %d\n", k, v.(*atomic.Uint64).Load())
		return true
	})
}
