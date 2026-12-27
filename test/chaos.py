#!/usr/bin/env python3
"""Kills parts of the running Compose stack while clips are being made, then checks
that every clip was published exactly once.

    test/chaos.py [--rounds 5]

Every round starts six clips and kills a worker (SIGKILL) that is busy with two.
Then a busy worker is frozen until others have finished its clips, and woken up
again. Last, Kafka and Postgres are killed for five seconds each."""
import argparse, collections, statistics, subprocess, sys, time, urllib.request
from client import create_clip, signup, upload, wait_ready

READY, FAILED = 3, 4  # clip.v1.ClipStatus


def sh(*args):
    return subprocess.run(args, check=True, capture_output=True, text=True).stdout


def sql(db, query):
    out = sh("docker", "compose", "exec", "-T", "postgres", "psql", "-U", "postgres", "-At", "-F", "|", "-d", db, "-c", query)
    return [line.split("|") for line in out.splitlines()]


def container(service):
    return sh("docker", "compose", "ps", "-q", service).split()


def quoted(ids):
    return ",".join(f"'{i}'" for i in ids)


def until(what, check, timeout=120):
    deadline = time.time() + timeout
    while not (result := check()):
        if time.time() > deadline:
            sys.exit(f"FAIL: timed out waiting for {what}")
        time.sleep(0.2)
    return result


def fields(payload):
    """Decodes a protobuf message far enough to read its numbers and strings."""
    out, i = {}, 0

    def varint():
        nonlocal i
        n = shift = 0
        while True:
            b = payload[i]
            i += 1
            n |= (b & 127) << shift
            shift += 7
            if b < 128:
                return n

    while i < len(payload):
        tag = varint()
        if tag & 7 == 0:
            out[tag >> 3] = varint()
        else:  # the events use no other types than numbers, strings and messages
            size = varint()
            out[tag >> 3] = payload[i:i + size]
            i += size
    return out


def outcomes(db, topic, status_field, ids):
    """Counts the READY and FAILED events that were recorded for each clip."""
    n = collections.Counter()
    for key, payload in sql(db, f"SELECT key, encode(payload, 'hex') FROM outbox WHERE topic = '{topic}' AND key IN ({quoted(ids)})"):
        status = fields(bytes.fromhex(payload)).get(status_field)
        if status in (READY, FAILED):
            n[key, status] += 1
    return n


def busy_worker(ids):
    """Finds a worker that has been busy with two of these clips for a second."""
    rows = sql("transcode", f"""SELECT worker_id, clip_id, attempt FROM jobs WHERE state = 'running' AND clip_id IN ({quoted(ids)})
                                AND lease_until < now() + interval '29 seconds'""")
    held = collections.defaultdict(list)
    for worker, clip, attempt in rows:
        held[worker].append((clip, int(attempt)))
    return next(((w, jobs) for w, jobs in held.items() if len(jobs) == 2), None)


def main():
    args = argparse.ArgumentParser()
    args.add_argument("--rounds", type=int, default=5)
    rounds = args.parse_args().rounds
    sh("docker", "compose", "up", "-d", "--no-recreate", "--scale", "transcode-worker=2")
    token = signup("chaos")
    video = upload(token, 90)
    everything, reclaimed, recovered = [], [], []

    def start_clips():
        ids = [create_clip(token, video, f"Chaos {len(everything) + i}", i * 1000, 60_000) for i in range(6)]
        everything.extend(ids)
        return ids

    for n in range(rounds):
        ids = start_clips()
        worker, jobs = until("a busy worker", lambda: busy_worker(ids))
        killed = float(sql("transcode", "SELECT extract(epoch FROM clock_timestamp())")[0][0])
        sh("docker", "kill", "--signal", "KILL", worker)
        sh("docker", "start", worker)  # as Kubernetes would
        wait_ready(token, ids, 180)
        for clip, attempt in jobs:
            again, done, attempts = sql("transcode", f"""
                SELECT extract(epoch FROM o.created_at), extract(epoch FROM j.finished_at), j.attempt
                FROM jobs j JOIN outbox o ON o.key = j.clip_id::text
                WHERE j.clip_id = '{clip}' ORDER BY o.seq OFFSET 1 LIMIT 1""")[0]
            if int(attempts) != attempt + 1:
                sys.exit(f"FAIL: clip {clip} took {attempts} attempts; the kill at attempt {attempt} may have missed")
            reclaimed.append(float(again) - killed)
            recovered.append(float(done) - killed)
        print(f"round {n + 1}: killed a worker with 2 clips; taken over after {max(reclaimed[-2:]):.1f}s, "
              f"ready after {max(recovered[-2:]):.1f}s", flush=True)

    # The harder case: this worker does not know that it lost its jobs.
    ids = start_clips()
    worker, jobs = until("a busy worker", lambda: busy_worker(ids))
    sh("docker", "pause", worker)
    try:
        wait_ready(token, ids, 180)
    finally:
        sh("docker", "unpause", worker)
    until("the frozen worker to give up", lambda: sh("docker", "logs", worker).count("lease lost; discarding output") >= len(jobs), 60)
    print("froze a worker with 2 clips until others had finished them: it threw its own work away", flush=True)

    for service in ("redpanda", "postgres"):
        ids = start_clips()
        until("a busy worker", lambda: busy_worker(ids))
        started = time.time()
        [c] = container(service)
        sh("docker", "kill", "--signal", "KILL", c)
        time.sleep(5)
        sh("docker", "start", c)
        wait_ready(token, ids, 240)
        print(f"killed {service} for 5s: all clips ready {time.time() - started:.1f}s later", flush=True)

    # Clip-service announces what the worker reported. Give it a moment to finish.
    until("empty outboxes", lambda: all(sql(db, "SELECT count(*) FROM outbox WHERE published_at IS NULL") == [["0"]] for db in ("transcode", "clips")))
    time.sleep(2)
    for name, counts in (("worker", outcomes("transcode", "clip.status", 2, everything)), ("clip-service", outcomes("clips", "clip.changed", 6, everything))):
        wrong = {i: (counts[i, READY], counts[i, FAILED]) for i in everything if (counts[i, READY], counts[i, FAILED]) != (1, 0)}
        if wrong:
            sys.exit(f"FAIL: {name} did not announce these clips exactly once (ready, failed): {wrong}")
    for clip in wait_ready(token, everything, 10):
        playlist = urllib.request.urlopen(clip["playback_url"], timeout=10).read()
        assert playlist.startswith(b"#EXTM3U"), clip["id"]
    retried = sql("transcode", f"SELECT count(*) FROM jobs WHERE attempt > 1 AND clip_id IN ({quoted(everything)})")[0][0]
    print(f"\n{len(everything)} clips, {retried} of them interrupted. Each was published exactly once and plays.")
    if reclaimed:
        for what, v in (("taken over", reclaimed), ("ready", recovered)):
            print(f"  from kill until {what}: median {statistics.median(v):.1f}s, from {min(v):.1f}s to {max(v):.1f}s ({len(v)} clips)")


if __name__ == "__main__":
    main()
