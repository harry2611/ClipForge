package auth

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

func TestPassword(t *testing.T) {
	ctx := context.Background()
	h, err := hashPassword(ctx, "correct horse")
	if err != nil {
		t.Fatal(err)
	}
	for pw, want := range map[string]bool{"correct horse": true, "wrong horse": false} {
		if ok, err := verifyPassword(ctx, h, pw); err != nil || ok != want {
			t.Errorf("%q: got %v, %v", pw, ok, err)
		}
	}
	if _, err := verifyPassword(ctx, "junk", "x"); err == nil {
		t.Error("accepted a malformed hash")
	}
}

func TestSigner(t *testing.T) {
	s, err := NewSigner(strings.Repeat("k", 32), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	tok, _, err := s.Sign(id)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := s.Verify(tok); err != nil || got != id {
		t.Fatalf("got %v, %v", got, err)
	}

	other, _ := NewSigner(strings.Repeat("x", 32), time.Minute)
	if _, err := other.Verify(tok); err == nil {
		t.Error("accepted a token signed with another key")
	}
	none, err := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.RegisteredClaims{
		Issuer: issuer, Subject: id.String(), ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
	}).SignedString(jwt.UnsafeAllowNoneSignatureType)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Verify(none); err == nil {
		t.Error("accepted an unsigned token")
	}
	s.now = func() time.Time { return time.Now().Add(2 * time.Minute) }
	if _, err := s.Verify(tok); err == nil {
		t.Error("accepted an expired token")
	}
	if _, err := NewSigner("short", time.Minute); err == nil {
		t.Error("accepted a short secret")
	}
}
