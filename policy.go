package main

import (
	"math/rand/v2"
	"regexp"
	"strings"
	"time"
)

const (
	checkInterval     = 6 * time.Hour
	confirmationDelay = 15 * time.Minute
	maxAttempts       = 4
	lease             = 45 * time.Second
)

type binding struct {
	ID, Handle, Customer, State string
	Version, Fence              int64
	Attempts                    int
	Confirmable                 bool
}

type result struct {
	Reason     string
	RetryAfter time.Duration
}

type decision struct {
	State    string
	Attempts int
	Delay    time.Duration
	Pause    time.Duration
}

var tagPattern = regexp.MustCompile(`^[a-zA-Z0-9]{1,20}$`)
var customerPattern = regexp.MustCompile(`^CST_[A-Za-z0-9_-]{1,160}$`)

// This is a conservative local input policy, not proof of account validity.
func normalize(s string) string {
	s = strings.TrimPrefix(s, "$")
	if !tagPattern.MatchString(s) || !strings.ContainsAny(s, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ") {
		return ""
	}
	return strings.ToLower(s)
}

// Equal jitter retains a lower bound even during a fleet-wide outage.
func backoff(n int) time.Duration {
	bound := time.Second << min(n, 8)
	return bound/2 + rand.N(bound/2)
}

func decide(b binding, r result) decision {
	d := decision{State: b.State, Delay: checkInterval + rand.N(30*time.Minute)}
	switch r.Reason {
	case "match":
		d.State = "verified"
	case "mismatch":
		if (b.State == "suspect" && b.Confirmable) || b.State == "changed" {
			d.State = "changed"
		} else {
			d.State = "suspect"
			d.Delay = confirmationDelay + rand.N(time.Minute)
		}
	case "not_found":
		d.State = "unavailable"
		d.Delay = 0 // Cash App documents NOT_FOUND as terminal for this ID
	case "invalid_format", "needs_link":
		d.State = r.Reason
		d.Delay = 0 // wait for the next binding version
	case "auth", "protocol":
		d.Pause = 5 * time.Minute
		d.Delay = d.Pause + rand.N(time.Minute)
	default:
		if b.Attempts+1 < maxAttempts {
			d.Attempts = b.Attempts + 1
			d.Delay = backoff(d.Attempts)
		} else {
			d.Delay = 30*time.Minute + rand.N(5*time.Minute)
		}
		if r.Reason == "limited" || r.RetryAfter > 0 {
			d.Pause = max(30*time.Second, r.RetryAfter)
			d.Delay = max(d.Delay, d.Pause) + rand.N(time.Second)
		}
	}
	return d
}
