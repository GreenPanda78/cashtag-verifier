package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func fixture(t *testing.T) cashApp {
	t.Helper()
	t.Setenv("CASH_CLIENT_ID", "demo")
	t.Setenv("CASH_KEY_ID", "key")
	t.Setenv("CASH_SECRET", "fixture")
	t.Setenv("CASH_REGION", "PDX")
	t.Setenv("CASH_ENV", "sandbox")
	c, err := provider()
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestSigningAndConfig(t *testing.T) {
	c := fixture(t)
	req, err := c.request(t.Context(), "CST_123")
	if err != nil {
		t.Fatal(err)
	}
	if req.URL.String() != "https://sandbox.api.cash.app/network/v1/customers/CST_123" || req.Header.Get("X-Region") != "PDX" ||
		req.Header.Get("X-Signature") != "V1 cb8d0b9dbe01ec3d0e15c3509202c4f23a0db73e8519ecb83146a71bee862542" {
		t.Fatal("canonical request or signature changed")
	}
	for _, bad := range []string{"", "CST_../pay", "CST_abc?x=1", "CST_\r\n", "CST_a%2F"} {
		if _, err := c.request(t.Context(), bad); err == nil {
			t.Error("unsafe customer ID accepted")
		}
	}
	t.Setenv("CASH_ENV", "https://example.net")
	if _, err := provider(); err == nil {
		t.Error("accepted arbitrary host")
	}
	t.Setenv("CASH_ENV", "production")
	t.Setenv("CASH_SECRET", "")
	if _, err := provider(); err == nil {
		t.Error("allowed unsigned request")
	}
	if localBrokers("127.0.0.1:9092,example.com:9092") || !localBrokers("[::1]:9092") {
		t.Error("plaintext broker guard")
	}
}

func TestProvider(t *testing.T) {
	for _, tc := range []struct {
		name         string
		code         int
		body, reason string
	}{
		{"valid", 200, `{"customer":{"id":"CST_123","cashtag":"$DEmo1"}}`, "match"},
		{"renamed", 200, `{"customer":{"id":"CST_123","cashtag":"different"}}`, "mismatch"},
		{"wrong customer", 200, `{"customer":{"id":"CST_other","cashtag":"demo1"}}`, "protocol"},
		{"bad tag", 200, `{"customer":{"id":"CST_123","cashtag":"$"}}`, "protocol"},
		{"ambiguous", 200, `{"customer":{"id":"CST_123","cashtag":"demo1"},"errors":[{}]}`, "protocol"},
		{"empty", 200, "{}", "protocol"},
		{"invalid JSON", 200, "{", "protocol"},
		{"oversized", 200, strings.Repeat(" ", 65537), "protocol"},
		{"redirect", 302, "", "protocol"},
		{"challenge", 200, "<html>", "protocol"},
		{"expired", 401, "", "auth"},
		{"denied", 403, "", "auth"},
		{"missing", 404, `{"errors":[{"code":"NOT_FOUND"}]}`, "not_found"},
		{"contradictory 404", 404, `{"errors":[{"code":"NOT_FOUND"}],"customer":{"cashtag":"$demo1"}}`, "protocol"},
		{"mixed errors", 404, `{"errors":[{"code":"NOT_FOUND"},{"code":"UNAUTHORIZED"}]}`, "protocol"},
		{"missing customer", 200, `{"customer":null}`, "protocol"},
		{"generic 404", 404, "{}", "protocol"},
		{"rate limit", 429, "", "limited"},
		{"timeout", 408, "", "service"},
		{"bad gateway", 502, "", "service"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Method != "GET" || r.URL.Path != "/network/v1/customers/CST_123" || r.Header.Get("X-Signature") == "" {
					t.Error("unexpected request")
				}
				w.Header().Set("Location", "/redirect")
				w.Header().Set("Retry-After", "120")
				w.Header().Set("Content-Type", "application/json; charset=utf-8")
				if tc.name == "challenge" {
					w.Header().Set("Content-Type", "text/html")
				}
				w.WriteHeader(tc.code)
				fmt.Fprint(w, tc.body)
			}))
			defer srv.Close()
			c := fixture(t)
			c.host = strings.TrimPrefix(srv.URL, "https://")
			c.client.Transport = srv.Client().Transport
			got := c.check(t.Context(), binding{Handle: "demo1", Customer: "CST_123"})
			if got.Reason != tc.reason || calls.Load() != 1 {
				t.Fatalf("result=%+v calls=%d", got, calls.Load())
			}
			if tc.code == 429 && got.RetryAfter != 2*time.Minute {
				t.Error("lost retry-after")
			}
		})
	}
}

func TestLocalChecksAndDeadline(t *testing.T) {
	c := fixture(t)
	c.client = nil // invalid or unlinked records must never initiate HTTP
	for _, s := range []string{"", "$", "12345", "$$tag", "a/b", "a b", "tag\n", "аbc", "a" + strings.Repeat("x", 20)} {
		if c.check(t.Context(), binding{Handle: s}).Reason != "invalid_format" {
			t.Errorf("accepted %q", s)
		}
	}
	if c.check(t.Context(), binding{Handle: "$demo1"}).Reason != "needs_link" {
		t.Fatal("expected linking")
	}
	c = fixture(t)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer srv.Close()
	c.host = strings.TrimPrefix(srv.URL, "https://")
	c.client.Transport = srv.Client().Transport
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if c.check(ctx, binding{Handle: "demo", Customer: "CST_abc"}).Reason != "transport" {
		t.Fatal("timeout treated as evidence")
	}
}

func TestDecisions(t *testing.T) {
	b := binding{State: "verified"}
	d := decide(b, result{Reason: "mismatch"})
	if d.State != "suspect" || d.Delay < confirmationDelay {
		t.Fatal(d)
	}
	b.State = d.State
	if decide(b, result{Reason: "mismatch"}).State != "suspect" {
		t.Error("stale or premature confirmation")
	}
	b.Confirmable = true
	for _, reason := range []string{"auth", "protocol", "transport", "service", "limited"} {
		d = decide(b, result{Reason: reason})
		if d.State != "suspect" || d.Delay <= 0 {
			t.Fatal(d)
		}
	}
	if decide(b, result{Reason: "mismatch"}).State != "changed" || decide(b, result{Reason: "match"}).State != "verified" {
		t.Error("confirmation or recovery")
	}
	for i := range maxAttempts {
		d = decide(b, result{Reason: "service"})
		if i == maxAttempts-1 {
			if d.Attempts != 0 || d.Delay < 30*time.Minute {
				t.Fatal("retry budget")
			}
		} else if d.Delay < time.Second<<i || d.Delay >= time.Second<<(i+1) || d.Attempts != i+1 {
			t.Fatal("jitter range")
		}
		b.Attempts = d.Attempts
	}
	d = decide(b, result{"limited", time.Hour})
	if d.Pause != time.Hour || d.Delay < time.Hour {
		t.Fatal(d)
	}
	now := time.Unix(1_800_000_000, 0).UTC()
	for input, want := range map[string]time.Duration{"-2": 0, "1": time.Second, "broken": 0, "9223372036854775807": 24 * time.Hour, now.Add(time.Minute).Format(http.TimeFormat): time.Minute} {
		if retryAfter(input, now) != want {
			t.Error(input)
		}
	}
}
