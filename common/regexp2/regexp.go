package regexp2

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	dregexp2 "github.com/dlclark/regexp2"
)

const MatchTimeout = 100 * time.Millisecond

type RegexOptions = dregexp2.RegexOptions

const (
	None       = dregexp2.None
	IgnoreCase = dregexp2.IgnoreCase
)

var ErrUninitialized = errors.New("regexp is not initialized")

type RuntimeError struct {
	cause error
}

func (e *RuntimeError) Error() string {
	if strings.Contains(e.cause.Error(), "match timeout") {
		return fmt.Sprintf("regexp match timed out after %s", MatchTimeout)
	}
	return fmt.Sprintf("regexp execution failed (%T)", e.cause)
}

func (e *RuntimeError) Unwrap() error {
	return e.cause
}

func SafeError(err error) error {
	if err == nil {
		return nil
	}
	return &RuntimeError{cause: err}
}

// Regexp ensures every backtracking expression used by mihomo has the same
// finite execution budget, including expressions decoded from configuration.
type Regexp struct {
	inner     *dregexp2.Regexp
	errorOnce sync.Once
}

func Compile(expression string, options RegexOptions) (*Regexp, error) {
	compiled, err := dregexp2.Compile(expression, options)
	if err != nil {
		return nil, err
	}
	compiled.MatchTimeout = MatchTimeout
	return &Regexp{inner: compiled}, nil
}

func (r *Regexp) UnmarshalText(text []byte) error {
	compiled, err := Compile(string(text), dregexp2.None)
	if err != nil {
		return err
	}
	r.inner = compiled.inner
	return nil
}

func (r *Regexp) String() string {
	if r == nil || r.inner == nil {
		return ""
	}
	return r.inner.String()
}

func (r *Regexp) MatchString(input string) (bool, error) {
	if r == nil || r.inner == nil {
		return false, ErrUninitialized
	}
	return r.inner.MatchString(input)
}

func (r *Regexp) Replace(input, replacement string, startAt, count int) (string, error) {
	if r == nil || r.inner == nil {
		return "", ErrUninitialized
	}
	return r.inner.Replace(input, replacement, startAt, count)
}

func (r *Regexp) ReportError(err error, report func(error)) {
	if r == nil || err == nil || report == nil {
		return
	}
	r.errorOnce.Do(func() {
		report(err)
	})
}
