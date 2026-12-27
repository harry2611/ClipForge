package api

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
)

type clipJSON struct {
	ID         string    `json:"id"`
	OwnerID    string    `json:"owner_id"`
	VideoID    string    `json:"video_id"`
	Title      string    `json:"title"`
	StartMS    int64     `json:"start_ms"`
	EndMS      int64     `json:"end_ms"`
	Status     string    `json:"status"`
	Visibility string    `json:"visibility"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`

	PlaybackURL   string `json:"playback_url,omitempty"`
	PosterURL     string `json:"poster_url,omitempty"`
	FailureReason string `json:"failure_reason,omitempty"`
}

func (a *API) toClipJSON(c *clipv1.Clip) clipJSON {
	out := clipJSON{
		ID: c.GetId(), OwnerID: c.GetOwnerId(), VideoID: c.GetVideoId(), Title: c.GetTitle(),
		StartMS: c.GetStartMs(), EndMS: c.GetEndMs(),
		Status:     strings.ToLower(strings.TrimPrefix(c.GetStatus().String(), "CLIP_STATUS_")),
		Visibility: strings.ToLower(strings.TrimPrefix(c.GetVisibility().String(), "VISIBILITY_")),
		CreatedAt:  c.GetCreatedAt().AsTime(), UpdatedAt: c.GetUpdatedAt().AsTime(),
		FailureReason: c.GetFailureReason(),
	}
	if c.GetStatus() == clipv1.ClipStatus_CLIP_STATUS_READY {
		base := a.MediaBaseURL + "/" + c.GetOutputPrefix()
		out.PlaybackURL, out.PosterURL = base+"/master.m3u8", base+"/poster.jpg"
	}
	return out
}

// parseVisibility yields UNSPECIFIED for unknown names; clip-service rejects it.
func parseVisibility(s string) clipv1.Visibility {
	switch s {
	case "public":
		return clipv1.Visibility_VISIBILITY_PUBLIC
	case "unlisted":
		return clipv1.Visibility_VISIBILITY_UNLISTED
	}
	return clipv1.Visibility_VISIBILITY_UNSPECIFIED
}

func (a *API) createClip(w http.ResponseWriter, r *http.Request) {
	var in struct {
		VideoID    string `json:"video_id"`
		Title      string `json:"title"`
		StartMS    int64  `json:"start_ms"`
		EndMS      int64  `json:"end_ms"`
		Visibility string `json:"visibility"`
	}
	if !decode(w, r, &in) {
		return
	}
	resp, err := a.Clips.CreateClip(r.Context(), &clipv1.CreateClipRequest{
		OwnerId: userID(r), VideoId: in.VideoID, Title: in.Title, StartMs: in.StartMS, EndMs: in.EndMS,
		Visibility: parseVisibility(in.Visibility), IdempotencyKey: r.Header.Get("Idempotency-Key"),
	})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	w.Header().Set("Location", "/v1/clips/"+resp.GetClip().GetId())
	writeJSON(w, http.StatusCreated, a.toClipJSON(resp.GetClip()))
}

func (a *API) getClip(w http.ResponseWriter, r *http.Request) {
	resp, err := a.Clips.GetClip(r.Context(), &clipv1.GetClipRequest{Id: chi.URLParam(r, "id"), ViewerId: userID(r)})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, a.toClipJSON(resp.GetClip()))
}

func (a *API) listClips(w http.ResponseWriter, r *http.Request) {
	var size int64
	if s := r.URL.Query().Get("limit"); s != "" {
		var err error
		if size, err = strconv.ParseInt(s, 10, 32); err != nil || size < 1 {
			writeError(w, r, http.StatusBadRequest, "invalid_argument", "limit must be a positive number")
			return
		}
	}
	resp, err := a.Clips.ListClips(r.Context(), &clipv1.ListClipsRequest{
		OwnerId: userID(r), PageSize: int32(size), PageToken: r.URL.Query().Get("cursor"),
	})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	clips := make([]clipJSON, 0, len(resp.GetClips()))
	for _, c := range resp.GetClips() {
		clips = append(clips, a.toClipJSON(c))
	}
	writeJSON(w, http.StatusOK, map[string]any{"clips": clips, "next_cursor": resp.GetNextPageToken()})
}

func (a *API) updateClip(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Title      *string `json:"title"`
		Visibility *string `json:"visibility"`
	}
	if !decode(w, r, &in) {
		return
	}
	req := &clipv1.UpdateClipRequest{Id: chi.URLParam(r, "id"), OwnerId: userID(r), Title: in.Title}
	if in.Visibility != nil {
		req.Visibility = parseVisibility(*in.Visibility).Enum()
	}
	resp, err := a.Clips.UpdateClip(r.Context(), req)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, a.toClipJSON(resp.GetClip()))
}

func (a *API) deleteClip(w http.ResponseWriter, r *http.Request) {
	_, err := a.Clips.DeleteClip(r.Context(), &clipv1.DeleteClipRequest{Id: chi.URLParam(r, "id"), OwnerId: userID(r)})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
