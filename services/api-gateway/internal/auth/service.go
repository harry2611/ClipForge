// Package auth owns users, passwords, access tokens and refresh tokens.
package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/mail"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/harry2611/clipforge/pkg/pg"
	"github.com/harry2611/clipforge/services/api-gateway/internal/store"
)

var (
	ErrEmailTaken         = errors.New("email is already registered")
	ErrInvalidCredentials = errors.New("invalid email or password")
	ErrInvalidRefresh     = errors.New("invalid refresh token")
)

// ValidationError is safe to show to the user.
type ValidationError string

func (e ValidationError) Error() string { return string(e) }

type Session struct {
	User          store.User
	AccessToken   string
	AccessExpiry  time.Time
	RefreshToken  string
	RefreshExpiry time.Time
}

type Service struct {
	pool       *pgxpool.Pool
	q          *store.Queries
	signer     *Signer
	refreshTTL time.Duration
	dummyHash  string
}

func NewService(ctx context.Context, pool *pgxpool.Pool, signer *Signer, refreshTTL time.Duration) (*Service, error) {
	dummy, err := hashPassword(ctx, rand.Text())
	if err != nil {
		return nil, err
	}
	return &Service{pool: pool, q: store.New(pool), signer: signer, refreshTTL: refreshTTL, dummyHash: dummy}, nil
}

func (s *Service) Signup(ctx context.Context, email, name, password string) (*Session, error) {
	email, err := normalizeEmail(email)
	if err != nil {
		return nil, err
	}
	name = strings.TrimSpace(name)
	if n := utf8.RuneCountInString(name); n < 1 || n > 50 {
		return nil, ValidationError("display name must be 1 to 50 characters")
	}
	if len(password) < 10 || len(password) > 128 {
		return nil, ValidationError("password must be 10 to 128 bytes")
	}
	hash, err := hashPassword(ctx, password)
	if err != nil {
		return nil, err
	}
	id, err := uuid.NewV7()
	if err != nil {
		return nil, err
	}
	u, err := s.q.InsertUser(ctx, store.InsertUserParams{ID: id, Email: email, DisplayName: name, PasswordHash: hash})
	if pg.IsUniqueViolation(err) {
		return nil, ErrEmailTaken
	}
	if err != nil {
		return nil, fmt.Errorf("insert user: %w", err)
	}
	return s.newSession(ctx, s.q, u, uuid.New())
}

func (s *Service) Login(ctx context.Context, email, password string) (*Session, error) {
	email, err := normalizeEmail(email)
	if err != nil {
		return nil, ErrInvalidCredentials
	}
	u, err := s.q.GetUserByEmail(ctx, email)
	found := !pg.IsNoRows(err)
	if err != nil && found {
		return nil, fmt.Errorf("get user: %w", err)
	}
	// Verify against a dummy hash for unknown emails, so response time does
	// not reveal which addresses have accounts.
	hash := s.dummyHash
	if found {
		hash = u.PasswordHash
	}
	ok, err := verifyPassword(ctx, hash, password)
	if err != nil {
		return nil, fmt.Errorf("verify password: %w", err)
	}
	if !ok || !found {
		return nil, ErrInvalidCredentials
	}
	return s.newSession(ctx, s.q, u, uuid.New())
}

// reuseGrace is how long a used refresh token still works. A page reload can
// throw away the response that carried the new token, and the browser then
// honestly sends the old one again.
const reuseGrace = 10 * time.Second

// Refresh swaps a refresh token for a new session. Presenting a token that was
// used longer than reuseGrace ago suggests that it was stolen, so it revokes
// every token descended from the same login.
func (s *Service) Refresh(ctx context.Context, token string) (*Session, error) {
	var sess *Session
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)
		// The row lock makes concurrent refreshes of one token take turns.
		rt, err := q.LockRefreshToken(ctx, hashToken(token))
		if pg.IsNoRows(err) {
			return ErrInvalidRefresh
		}
		if err != nil {
			return fmt.Errorf("lock refresh token: %w", err)
		}
		if rt.RevokedAt != nil || !time.Now().Before(rt.ExpiresAt) {
			return ErrInvalidRefresh
		}
		if rt.UsedAt != nil && time.Since(*rt.UsedAt) > reuseGrace {
			// Return nil so the revocation commits; sess stays nil.
			return q.RevokeFamily(ctx, rt.FamilyID)
		}
		if err := q.MarkRefreshTokenUsed(ctx, rt.TokenHash); err != nil {
			return fmt.Errorf("mark token used: %w", err)
		}
		u, err := q.GetUser(ctx, rt.UserID)
		if err != nil {
			return fmt.Errorf("get user: %w", err)
		}
		sess, err = s.newSession(ctx, q, u, rt.FamilyID)
		return err
	})
	if err != nil {
		return nil, err
	}
	if sess == nil {
		return nil, ErrInvalidRefresh
	}
	return sess, nil
}

// Logout revokes the session the token belongs to. Unknown tokens are ignored.
func (s *Service) Logout(ctx context.Context, token string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)
		// Locking makes an in-flight refresh finish first, so the token it
		// issues is revoked too.
		rt, err := q.LockRefreshToken(ctx, hashToken(token))
		if pg.IsNoRows(err) {
			return nil
		}
		if err != nil {
			return err
		}
		return q.RevokeFamily(ctx, rt.FamilyID)
	})
}

func (s *Service) User(ctx context.Context, id uuid.UUID) (store.User, error) {
	return s.q.GetUser(ctx, id)
}

// DisplayNames returns names by user ID.
func (s *Service) DisplayNames(ctx context.Context, ids []uuid.UUID) (map[string]string, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := s.q.GetDisplayNames(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("get display names: %w", err)
	}
	names := make(map[string]string, len(rows))
	for _, r := range rows {
		names[r.ID.String()] = r.DisplayName
	}
	return names, nil
}

func (s *Service) Verify(accessToken string) (uuid.UUID, error) { return s.signer.Verify(accessToken) }

func (s *Service) newSession(ctx context.Context, q *store.Queries, u store.User, family uuid.UUID) (*Session, error) {
	access, accessExp, err := s.signer.Sign(u.ID)
	if err != nil {
		return nil, fmt.Errorf("sign access token: %w", err)
	}
	refresh, refreshExp := rand.Text(), time.Now().Add(s.refreshTTL)
	// Only the hash is stored, so a database leak does not leak sessions. A
	// fast hash is fine because the token itself is random.
	err = q.InsertRefreshToken(ctx, store.InsertRefreshTokenParams{
		TokenHash: hashToken(refresh), FamilyID: family, UserID: u.ID, ExpiresAt: refreshExp,
	})
	if err != nil {
		return nil, fmt.Errorf("insert refresh token: %w", err)
	}
	return &Session{User: u, AccessToken: access, AccessExpiry: accessExp, RefreshToken: refresh, RefreshExpiry: refreshExp}, nil
}

func hashToken(t string) []byte {
	h := sha256.Sum256([]byte(t))
	return h[:]
}

func normalizeEmail(s string) (string, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	a, err := mail.ParseAddress(s)
	if err != nil || a.Address != s || len(s) > 254 {
		return "", ValidationError("email address is not valid")
	}
	return s, nil
}
