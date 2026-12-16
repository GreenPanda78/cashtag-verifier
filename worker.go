package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

type service struct {
	store
	provider cashApp
	kafka    *kgo.Client
	metrics  metrics
}

const topic = "cashtag.verification.v1"

func producer(brokers, user, password string, local bool, roots *x509.CertPool) (*kgo.Client, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.RecordRetries(2), kgo.RecordDeliveryTimeout(10 * time.Second),
		kgo.AllowIdempotentProduceCancellation(),
	}
	if local {
		// Brokers can advertise different addresses after bootstrap.
		opts = append(opts, kgo.Dialer(func(ctx context.Context, network, address string) (net.Conn, error) {
			if !localBrokers(address) {
				return nil, errors.New("non-loopback plaintext broker")
			}
			return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, address)
		}))
	} else {
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}),
			kgo.SASL(scram.Auth{User: user, Pass: password}.AsSha512Mechanism()))
	}
	return kgo.NewClient(opts...)
}

func (s *service) verify(ctx context.Context) (bool, error) {
	b, ok, err := s.claim(ctx)
	if err != nil || !ok {
		return false, err
	}
	start := time.Now()
	r := s.provider.check(ctx, b)
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	d := decide(b, r)
	applied, err := s.finish(ctx, b, r, d)
	if err != nil {
		return false, err
	}
	s.metrics.count(r.Reason)
	if b.Attempts+1 == maxAttempts && (r.Reason == "limited" || r.Reason == "transport" || r.Reason == "service") {
		s.metrics.count("exhausted")
	}
	if !applied {
		s.metrics.count("stale")
		return true, nil
	}
	level := slog.LevelInfo
	if r.Reason != "match" {
		level = slog.LevelWarn
	}
	slog.Log(ctx, level, "verification", "reason", r.Reason, "state", d.State, "attempt", b.Attempts+1, "duration_ms", time.Since(start).Milliseconds())
	return true, nil
}

func (s *service) dispatch(ctx context.Context) (bool, error) {
	e, attempt, err := s.nextEvent(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if e.current {
		payload, err := json.Marshal(e)
		if err != nil {
			return false, err
		}
		rec := &kgo.Record{Topic: topic, Key: []byte(e.BindingID), Value: payload}
		if err = s.kafka.ProduceSync(ctx, rec).FirstErr(); err != nil {
			s.metrics.count("publish_error")
			slog.Error("Kafka delivery failed", "attempt", attempt)
			return false, s.ack(ctx, e.ID, attempt, true)
		}
		s.metrics.count("published")
	}
	return true, s.ack(ctx, e.ID, attempt, false)
}

func (s *service) loop(ctx context.Context, work func(context.Context) (bool, error), idle time.Duration) {
	delay := idle
	for ctx.Err() == nil {
		job, cancel := context.WithTimeout(ctx, 25*time.Second)
		busy, err := work(job)
		cancel()
		if err != nil && ctx.Err() == nil {
			s.metrics.count("worker_error")
			slog.Error("worker operation failed", "error_type", errorType(err))
			delay = time.Second * 3
		} else if busy {
			delay = idle
			continue
		} else {
			delay = min(2*time.Second, delay*2)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay/2 + rand.N(delay/2)):
		}
	}
}
