package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type cashApp struct {
	client                                *http.Client
	host, region, clientID, keyID, secret string
}

func (c cashApp) request(ctx context.Context, id string) (*http.Request, error) {
	if !customerPattern.MatchString(id) {
		return nil, fmt.Errorf("invalid customer id")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+c.host+"/network/v1/customers/"+id, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Client "+c.clientID+" "+c.keyID)
	req.Header.Set("X-Region", c.region)
	req.Header.Set("User-Agent", "cashtag-verifier/1.0")
	mac := hmac.New(sha256.New, []byte(c.secret))
	fmt.Fprintf(mac, "GET\n%s\naccept:application/json\nauthorization:%s\nhost:%s\n%x",
		req.URL.RequestURI(), req.Header.Get("Authorization"), req.URL.Host, sha256.Sum256(nil))
	req.Header.Set("X-Signature", fmt.Sprintf("V1 %x", mac.Sum(nil)))
	return req, nil
}

func retryAfter(s string, now time.Time) time.Duration {
	if n, err := strconv.ParseInt(s, 10, 64); err == nil && n > 0 {
		return time.Duration(min(n, 86400)) * time.Second
	}
	if t, err := http.ParseTime(s); err == nil {
		return min(24*time.Hour, max(time.Duration(0), t.Sub(now)))
	}
	return 0
}

func (c cashApp) check(ctx context.Context, b binding) result {
	want := normalize(b.Handle)
	if want == "" {
		return result{Reason: "invalid_format"}
	}
	if b.Customer == "" {
		return result{Reason: "needs_link"}
	}
	req, err := c.request(ctx, b.Customer)
	if err != nil {
		return result{Reason: "protocol"}
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return result{Reason: "transport"}
	}
	defer resp.Body.Close()
	after := retryAfter(resp.Header.Get("Retry-After"), time.Now())
	switch {
	case resp.StatusCode == 429:
		return result{"limited", after}
	case resp.StatusCode == 408 || resp.StatusCode >= 500:
		return result{"service", after}
	case resp.StatusCode == 401 || resp.StatusCode == 403:
		return result{Reason: "auth"}
	case resp.StatusCode != 200 && resp.StatusCode != 404:
		return result{Reason: "protocol"}
	}
	typ, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || !strings.EqualFold(typ, "application/json") {
		return result{Reason: "protocol"}
	}
	const limit = 64 << 10
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return result{Reason: "transport"}
	}
	var data struct {
		Customer *struct {
			ID      string `json:"id"`
			Cashtag string `json:"cashtag"`
		} `json:"customer"`
		Errors []struct {
			Code string `json:"code"`
		} `json:"errors"`
	}
	if len(body) > limit || json.Unmarshal(body, &data) != nil {
		return result{Reason: "protocol"}
	}
	if resp.StatusCode == 404 && len(data.Errors) == 1 && data.Errors[0].Code == "NOT_FOUND" && data.Customer == nil {
		return result{Reason: "not_found"}
	}
	if resp.StatusCode != 200 || len(data.Errors) != 0 || data.Customer == nil || data.Customer.ID != b.Customer {
		return result{Reason: "protocol"}
	}
	got := normalize(data.Customer.Cashtag)
	if got == "" {
		return result{Reason: "protocol"}
	}
	if got != want {
		return result{Reason: "mismatch"}
	}
	return result{Reason: "match"}
}
