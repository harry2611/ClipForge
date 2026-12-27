package api

import (
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	uploadv1 "github.com/harry2611/clipforge/gen/upload/v1"
)

type uploadJSON struct {
	ID            string    `json:"id"`
	Filename      string    `json:"filename"`
	ContentType   string    `json:"content_type"`
	SizeBytes     int64     `json:"size_bytes"`
	PartSize      int64     `json:"part_size"`
	PartCount     int32     `json:"part_count"`
	Status        string    `json:"status"`
	UploadedParts []int32   `json:"uploaded_parts"`
	CreatedAt     time.Time `json:"created_at"`
	ExpiresAt     time.Time `json:"expires_at"`
}

func toUploadJSON(u *uploadv1.Upload) uploadJSON {
	return uploadJSON{
		ID: u.GetId(), Filename: u.GetFilename(), ContentType: u.GetContentType(), SizeBytes: u.GetSizeBytes(),
		PartSize: u.GetPartSize(), PartCount: u.GetPartCount(),
		Status:        strings.ToLower(strings.TrimPrefix(u.GetStatus().String(), "UPLOAD_STATUS_")),
		UploadedParts: append([]int32{}, u.GetUploadedParts()...), // [] rather than null
		CreatedAt:     u.GetCreatedAt().AsTime(), ExpiresAt: u.GetExpiresAt().AsTime(),
	}
}

func (a *API) createUpload(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Filename    string `json:"filename"`
		ContentType string `json:"content_type"`
		SizeBytes   int64  `json:"size_bytes"`
	}
	if !decode(w, r, &in) {
		return
	}
	resp, err := a.Uploads.CreateUpload(r.Context(), &uploadv1.CreateUploadRequest{
		OwnerId: userID(r), Filename: in.Filename, ContentType: in.ContentType, SizeBytes: in.SizeBytes,
	})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	w.Header().Set("Location", "/v1/uploads/"+resp.GetUpload().GetId())
	writeJSON(w, http.StatusCreated, toUploadJSON(resp.GetUpload()))
}

func (a *API) getUpload(w http.ResponseWriter, r *http.Request) {
	resp, err := a.Uploads.GetUpload(r.Context(), &uploadv1.GetUploadRequest{Id: chi.URLParam(r, "id"), OwnerId: userID(r)})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toUploadJSON(resp.GetUpload()))
}

func (a *API) presignParts(w http.ResponseWriter, r *http.Request) {
	var in struct {
		PartNumbers []int32 `json:"part_numbers"`
	}
	if !decode(w, r, &in) {
		return
	}
	resp, err := a.Uploads.PresignParts(r.Context(), &uploadv1.PresignPartsRequest{
		Id: chi.URLParam(r, "id"), OwnerId: userID(r), PartNumbers: in.PartNumbers,
	})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	type part struct {
		PartNumber int32  `json:"part_number"`
		URL        string `json:"url"`
		SizeBytes  int64  `json:"size_bytes"`
	}
	parts := make([]part, 0, len(resp.GetParts()))
	for _, p := range resp.GetParts() {
		parts = append(parts, part{p.GetPartNumber(), p.GetUrl(), p.GetSizeBytes()})
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{"parts": parts})
}

func (a *API) uploadSource(w http.ResponseWriter, r *http.Request) {
	resp, err := a.Uploads.PresignSource(r.Context(), &uploadv1.PresignSourceRequest{Id: chi.URLParam(r, "id"), OwnerId: userID(r)})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]string{"url": resp.GetUrl()})
}

func (a *API) completeUpload(w http.ResponseWriter, r *http.Request) {
	resp, err := a.Uploads.CompleteUpload(r.Context(), &uploadv1.CompleteUploadRequest{Id: chi.URLParam(r, "id"), OwnerId: userID(r)})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toUploadJSON(resp.GetUpload()))
}

func (a *API) abortUpload(w http.ResponseWriter, r *http.Request) {
	_, err := a.Uploads.AbortUpload(r.Context(), &uploadv1.AbortUploadRequest{Id: chi.URLParam(r, "id"), OwnerId: userID(r)})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
