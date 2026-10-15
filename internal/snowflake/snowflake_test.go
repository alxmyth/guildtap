package snowflake

import (
	"testing"
	"time"
)

func TestTime(t *testing.T) {
	got, err := Time("175928847299117063")
	if err != nil {
		t.Fatal(err)
	}
	want := time.Date(2016, 4, 30, 11, 18, 25, 796_000_000, time.UTC)
	if !got.Equal(want) {
		t.Fatalf("got %s, want %s", got, want)
	}
	if _, err := Time("abc"); err == nil {
		t.Fatal("expected error for non-numeric id")
	}
}
