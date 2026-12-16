package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// This transport exists only in the demo command. It never opens a socket.
type fixtureResponse struct {
	status int
	body   string
}

func (f fixtureResponse) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodGet || req.URL.Host != "offline.invalid" || req.Header.Get("X-Signature") == "" {
		return nil, fmt.Errorf("invalid demo request")
	}
	return &http.Response{StatusCode: f.status, Header: http.Header{"Content-Type": {"application/json"}},
		Body: io.NopCloser(strings.NewReader(f.body))}, nil
}

func demo(ctx context.Context, w io.Writer) error {
	const match = `{"customer":{"id":"CST_demo","cashtag":"$Example1"}}`
	const changed = `{"customer":{"id":"CST_demo","cashtag":"$Other2"}}`
	c := cashApp{host: "offline.invalid", region: "PDX", clientID: "demo", keyID: "test", secret: "synthetic"}
	b := binding{State: "pending", Handle: "$Example1", Customer: "CST_demo"}
	fmt.Fprintln(w, "Offline simulation / synthetic observations / no external requests")
	for _, step := range []struct {
		label         string
		response      fixtureResponse
		confirmable   bool
		reason, state string
	}{
		{"Enrollment", fixtureResponse{200, match}, false, "match", "verified"},
		{"Provider outage", fixtureResponse{503, ""}, false, "service", "verified"},
		{"First mismatch", fixtureResponse{200, changed}, false, "mismatch", "suspect"},
		{"Rate limited", fixtureResponse{429, ""}, false, "limited", "suspect"},
		{"16 minutes later", fixtureResponse{200, changed}, true, "mismatch", "changed"},
		{"Recovery", fixtureResponse{200, match}, false, "match", "verified"},
		{"Customer unavailable", fixtureResponse{404, `{"errors":[{"code":"NOT_FOUND"}]}`}, false, "not_found", "unavailable"},
	} {
		c.client = &http.Client{Transport: step.response}
		b.Confirmable = step.confirmable
		r := c.check(ctx, b)
		d := decide(b, r)
		if r.Reason != step.reason || d.State != step.state {
			return fmt.Errorf("demo check failed at %s", step.label)
		}
		if _, err := fmt.Fprintf(w, "%-22s %-12s %s -> %s\n", step.label, r.Reason, b.State, d.State); err != nil {
			return err
		}
		b.State, b.Attempts = d.State, d.Attempts
	}
	return nil
}
