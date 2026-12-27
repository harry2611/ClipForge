// Package config reads typed settings from environment variables, collecting
// every problem so a misconfigured service reports them all at once.
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"
)

type Loader struct{ errs []error }

func (l *Loader) String(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func (l *Loader) Required(key string) string {
	v := os.Getenv(key)
	if v == "" {
		l.errs = append(l.errs, fmt.Errorf("%s is required", key))
	}
	return v
}

func (l *Loader) Duration(key string, def time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		l.errs = append(l.errs, fmt.Errorf("%s: want a positive duration, got %q", key, v))
		return def
	}
	return d
}

func (l *Loader) Int(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 {
		l.errs = append(l.errs, fmt.Errorf("%s: want a positive number, got %q", key, v))
		return def
	}
	return n
}

func (l *Loader) Bool(key string, def bool) bool {
	switch v := os.Getenv(key); v {
	case "":
		return def
	case "true":
		return true
	case "false":
		return false
	default:
		l.errs = append(l.errs, fmt.Errorf("%s: want true or false, got %q", key, v))
		return def
	}
}

func (l *Loader) Err() error { return errors.Join(l.errs...) }
