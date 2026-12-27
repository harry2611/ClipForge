package api

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	feedv1 "github.com/harry2611/clipforge/gen/feed/v1"
)

const namesTimeout = 500 * time.Millisecond

type feedItemJSON struct {
	clipJSON
	OwnerName string `json:"owner_name"`
	Views     int64  `json:"views"`
}

// pageParams reads ?limit= and ?cursor=. It reports false after writing an error.
func pageParams(w http.ResponseWriter, r *http.Request) (size int32, cursor string, ok bool) {
	if s := r.URL.Query().Get("limit"); s != "" {
		n, err := strconv.ParseInt(s, 10, 32)
		if err != nil || n < 1 {
			writeError(w, r, http.StatusBadRequest, "invalid_argument", "limit must be a positive number")
			return 0, "", false
		}
		size = int32(n)
	}
	return size, r.URL.Query().Get("cursor"), true
}

func (a *API) trending(w http.ResponseWriter, r *http.Request) {
	size, cursor, ok := pageParams(w, r)
	if !ok {
		return
	}
	resp, err := a.Feed.ListTrending(r.Context(), &feedv1.ListTrendingRequest{PageSize: size, PageToken: cursor})
	a.writeFeed(w, r, resp.GetItems(), resp.GetNextPageToken(), err)
}

func (a *API) recent(w http.ResponseWriter, r *http.Request) {
	size, cursor, ok := pageParams(w, r)
	if !ok {
		return
	}
	resp, err := a.Feed.ListRecent(r.Context(), &feedv1.ListRecentRequest{PageSize: size, PageToken: cursor})
	a.writeFeed(w, r, resp.GetItems(), resp.GetNextPageToken(), err)
}

func (a *API) writeFeed(w http.ResponseWriter, r *http.Request, items []*feedv1.FeedItem, next string, err error) {
	if err != nil {
		a.fail(w, r, err)
		return
	}
	var owners []uuid.UUID
	for _, i := range items {
		if id, err := uuid.Parse(i.GetClip().GetOwnerId()); err == nil {
			owners = append(owners, id)
		}
	}
	// A feed without names is better than no feed, so Postgres may be down or slow.
	ctx, cancel := context.WithTimeout(r.Context(), namesTimeout)
	defer cancel()
	names, err := a.Auth.DisplayNames(ctx, owners)
	if err != nil {
		a.Log.WarnContext(r.Context(), "showing feed without names", "error", err)
	}
	out := make([]feedItemJSON, 0, len(items))
	for _, i := range items {
		out = append(out, feedItemJSON{a.toClipJSON(i.GetClip()), names[i.GetClip().GetOwnerId()], i.GetViews()})
	}
	writeJSON(w, http.StatusOK, map[string]any{"clips": out, "next_cursor": next})
}

func (a *API) recordView(w http.ResponseWriter, r *http.Request) {
	viewer := userID(r)
	if viewer == "" {
		viewer = a.clientIP(r) + "|" + r.UserAgent()
	}
	// A keyed hash, so stored view markers do not reveal addresses.
	h := hmac.New(sha256.New, a.ViewerKey)
	h.Write([]byte(viewer))
	_, err := a.Feed.RecordView(r.Context(), &feedv1.RecordViewRequest{
		ClipId: chi.URLParam(r, "id"), ViewerKey: hex.EncodeToString(h.Sum(nil)[:16]),
	})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
