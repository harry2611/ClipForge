"""A small API client shared by the load and chaos tests. Standard library only."""
import json, math, os, random, subprocess, tempfile, time, urllib.error, urllib.request

API = os.environ.get("BASE_URL", "http://localhost:8080")


def call(method, path, body=None, token=None, patience=60):
    """Calls the API, retrying through outages and rate limits like a patient user."""
    # Port 8080 trusts this header, so each caller can have an address of its own.
    headers = {"X-Real-IP": f"10.{random.randrange(256)}.{random.randrange(256)}.{random.randrange(1, 255)}"}
    if token:
        headers["Authorization"] = "Bearer " + token
    if method == "POST" and path == "/v1/clips":
        headers["Idempotency-Key"] = f"{random.getrandbits(128):032x}"  # makes retrying safe
    data = json.dumps(body).encode() if body is not None else None
    deadline = time.time() + patience
    while True:
        try:
            with urllib.request.urlopen(urllib.request.Request(API + path, data, headers, method=method), timeout=15) as r:
                raw = r.read()
                return json.loads(raw) if raw else None
        except urllib.error.HTTPError as e:
            if e.code != 429 and e.code < 500 or time.time() > deadline:
                raise RuntimeError(f"{method} {path}: {e.code} {e.read()[:300]}") from e
        except OSError:
            if time.time() > deadline:
                raise
        time.sleep(0.5)


def signup(name):
    email = f"{name}-{random.getrandbits(48):x}@example.com"
    return call("POST", "/v1/auth/signup", {"email": email, "display_name": name, "password": "a long password"})["access_token"]


def upload(token, seconds):
    """Uploads a generated 720p video at 3 Mbit/s and returns its ID."""
    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, "v.mp4")
        subprocess.run(["ffmpeg", "-v", "error", "-f", "lavfi", "-i", "testsrc2=size=1280x720:rate=30,noise=alls=12:allf=t",
                        "-f", "lavfi", "-i", "sine", "-t", str(seconds), "-c:v", "libx264", "-preset", "ultrafast",
                        "-b:v", "3M", "-maxrate", "3M", "-bufsize", "3M", "-c:a", "aac", path], check=True)
        size = os.path.getsize(path)
        up = call("POST", "/v1/uploads", {"filename": "v.mp4", "content_type": "video/mp4", "size_bytes": size}, token)
        numbers = list(range(1, math.ceil(size / up["part_size"]) + 1))
        with open(path, "rb") as f:
            for part in call("POST", f"/v1/uploads/{up['id']}/parts", {"part_numbers": numbers}, token)["parts"]:
                req = urllib.request.Request(part["url"], f.read(up["part_size"]), method="PUT")
                urllib.request.urlopen(req, timeout=60).read()
    call("POST", f"/v1/uploads/{up['id']}/complete", {}, token)
    return up["id"]


def create_clip(token, video, title, start_ms, length_ms, visibility="public"):
    return call("POST", "/v1/clips", {"video_id": video, "title": title, "start_ms": start_ms,
                                      "end_ms": start_ms + length_ms, "visibility": visibility}, token)["id"]


def wait_ready(token, ids, timeout):
    """Waits until every clip is ready and returns them."""
    deadline = time.time() + timeout
    while True:
        clips = [call("GET", f"/v1/clips/{i}", token=token) for i in ids]
        left = [c for c in clips if c["status"] != "ready"]
        if not left:
            return clips
        if any(c["status"] == "failed" for c in left) or time.time() > deadline:
            raise RuntimeError(f"clips not ready: {[(c['id'], c['status']) for c in left]}")
        time.sleep(1)
