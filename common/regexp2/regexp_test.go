package regexp2

import (
	"errors"
	"strings"
	"testing"

	dregexp2 "github.com/dlclark/regexp2"
)

func TestCompileAppliesBoundedMatchTimeout(t *testing.T) {
	re, err := Compile("a+", None)
	if err != nil {
		t.Fatal(err)
	}
	if re.inner.MatchTimeout != MatchTimeout {
		t.Fatalf("MatchTimeout = %s, want %s", re.inner.MatchTimeout, MatchTimeout)
	}
}

func TestSafeErrorDoesNotExposeMatchInput(t *testing.T) {
	err := SafeError(errors.New("match timeout after 100ms on input `private-input`"))
	if strings.Contains(err.Error(), "private-input") {
		t.Fatalf("SafeError() exposed match input: %v", err)
	}
}

func TestUnmarshalTextAppliesBoundedMatchTimeout(t *testing.T) {
	var re Regexp
	if err := re.UnmarshalText([]byte("a+")); err != nil {
		t.Fatal(err)
	}
	if re.inner.MatchTimeout != MatchTimeout {
		t.Fatalf("MatchTimeout = %s, want %s", re.inner.MatchTimeout, MatchTimeout)
	}
}

func TestCompileReturnsInvalidExpressionError(t *testing.T) {
	if _, err := Compile("(", dregexp2.None); err == nil {
		t.Fatal("Compile() error = nil, want invalid expression error")
	}
}
