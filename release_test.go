package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestOfflineDemo(t *testing.T) {
	t.Setenv("DATABASE_URL", "invalid")
	t.Setenv("CASH_ENV", "production")
	t.Setenv("CASH_SECRET", "never-print-this")
	var output bytes.Buffer
	if err := demo(t.Context(), &output); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"pending -> verified", "verified -> verified", "suspect -> suspect", "suspect -> changed", "changed -> verified", "verified -> unavailable"} {
		if !strings.Contains(output.String(), want) {
			t.Errorf("missing transition %s", want)
		}
	}
	if strings.Contains(output.String(), "never-print-this") {
		t.Error("exposed environment")
	}
	if err := run(t.Context(), []string{"demo"}); err != nil {
		t.Fatal(err)
	}
	if err := run(t.Context(), []string{"version"}); err != nil {
		t.Fatal(err)
	}
}

func TestUnsafeConfiguration(t *testing.T) {
	t.Setenv("CASH_ENV", "production")
	t.Setenv("DATABASE_URL", "postgres://user:never-print-this@127.0.0.1/test?sslmode=disable")
	for _, args := range [][]string{nil, {"migrate"}, {"invalid"}, {"demo", "extra"}} {
		err := run(t.Context(), args)
		if err == nil || strings.Contains(err.Error(), "never-print-this") {
			t.Fatal("unsafe configuration accepted or exposed")
		}
	}
	for _, bad := range []string{"0", "-1", "51", "5.1"} {
		t.Setenv("QPS", bad)
		if _, err := number("QPS", 5, 50); err == nil {
			t.Error("accepted invalid QPS", bad)
		}
	}
}
