package api

import (
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/harry2611/clipforge/pkg/pg"
	"github.com/harry2611/clipforge/services/api-gateway/internal/auth"
	"github.com/harry2611/clipforge/services/api-gateway/internal/store"
)

const refreshCookie = "clipforge_refresh"

type userJSON struct {
	ID          uuid.UUID `json:"id"`
	Email       string    `json:"email"`
	DisplayName string    `json:"display_name"`
	CreatedAt   time.Time `json:"created_at"`
}

func toUserJSON(u store.User) userJSON {
	return userJSON{ID: u.ID, Email: u.Email, DisplayName: u.DisplayName, CreatedAt: u.CreatedAt}
}

func (a *API) signup(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Email       string `json:"email"`
		DisplayName string `json:"display_name"`
		Password    string `json:"password"`
	}
	if !decode(w, r, &in) {
		return
	}
	s, err := a.Auth.Signup(r.Context(), in.Email, in.DisplayName, in.Password)
	a.writeSession(w, r, http.StatusCreated, s, err)
}

func (a *API) login(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Email    string `json:"email"`
		Password string `json:"password"`
	}
	if !decode(w, r, &in) {
		return
	}
	s, err := a.Auth.Login(r.Context(), in.Email, in.Password)
	a.writeSession(w, r, http.StatusOK, s, err)
}

func (a *API) refresh(w http.ResponseWriter, r *http.Request) {
	c, err := r.Cookie(refreshCookie)
	if err != nil {
		a.fail(w, r, auth.ErrInvalidRefresh)
		return
	}
	s, err := a.Auth.Refresh(r.Context(), c.Value)
	a.writeSession(w, r, http.StatusOK, s, err)
}

func (a *API) logout(w http.ResponseWriter, r *http.Request) {
	if c, err := r.Cookie(refreshCookie); err == nil {
		if err := a.Auth.Logout(r.Context(), c.Value); err != nil {
			a.fail(w, r, err)
			return
		}
	}
	a.setRefreshCookie(w, "", -1)
	w.WriteHeader(http.StatusNoContent)
}

func (a *API) me(w http.ResponseWriter, r *http.Request) {
	id, _ := r.Context().Value(userKey{}).(uuid.UUID)
	u, err := a.Auth.User(r.Context(), id)
	if pg.IsNoRows(err) {
		writeError(w, r, http.StatusUnauthorized, "unauthenticated", "account no longer exists")
		return
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toUserJSON(u))
}

func (a *API) writeSession(w http.ResponseWriter, r *http.Request, code int, s *auth.Session, err error) {
	if err != nil {
		a.fail(w, r, err)
		return
	}
	a.setRefreshCookie(w, s.RefreshToken, int(time.Until(s.RefreshExpiry).Seconds()))
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, code, map[string]any{
		"access_token": s.AccessToken, "expires_at": s.AccessExpiry.UTC(), "user": toUserJSON(s.User),
	})
}

// The refresh token lives in an HttpOnly cookie, so page scripts cannot read
// it, and SameSite=Strict keeps other sites from sending it.
func (a *API) setRefreshCookie(w http.ResponseWriter, value string, maxAge int) {
	http.SetCookie(w, &http.Cookie{
		Name: refreshCookie, Value: value, Path: "/v1/auth", MaxAge: maxAge,
		HttpOnly: true, Secure: a.SecureCookie, SameSite: http.SameSiteStrictMode,
	})
}
