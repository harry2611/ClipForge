# 3. Browsers upload straight to object storage

**Status:** accepted

## Context
Source videos can be 2 GB, and connections drop. Sending the bytes through our
services would tie up their bandwidth and memory and make resuming our problem.

## Decision
- Upload-service opens an S3 multipart upload and hands out presigned URLs, one
  per 8 MiB part. The browser PUTs parts directly to storage.
- Each URL is signed for an exact length, so storage rejects oversized parts.
- Storage is the source of truth for which parts exist. To resume, a client asks
  for the list and sends what is missing.
- Completing joins the parts first, then updates Postgres and writes the event
  in one transaction. A retry after a crash between the two finds the finished
  object and carries on.
- A janitor aborts uploads left for 24 hours. It changes the status before it
  deletes data, so it cannot remove an upload that is completing.

## Consequences
- Services never handle video bytes during upload.
- The browser must be able to reach storage, which needs CORS and a public
  address that differs from the internal one in development.
- We trust the declared content type until the worker inspects the file.
- Deployed buckets need a lifecycle rule for incomplete multipart uploads, to
  catch any the database never recorded.
