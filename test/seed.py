#!/usr/bin/env python3
"""Creates what the load test reads: 50 users and 60 public clips. Prints JSON."""
import json, sys
from client import create_clip, signup, upload, wait_ready

tokens = [signup(f"load{i}") for i in range(50)]
clips = []
for t in tokens[:3]:
    video = upload(t, 30)
    ids = [create_clip(t, video, f"Load {i}", i * 1000, 5000) for i in range(20)]
    wait_ready(t, ids, 180)
    clips += ids
json.dump({"tokens": tokens, "clips": clips}, sys.stdout)
