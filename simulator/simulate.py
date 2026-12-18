#!/usr/bin/env python3
"""Lightweight device fleet simulator with offline buffering, burst replay, duplicates, OOO, and malformed injection."""

import argparse
import random
import time
import uuid
from datetime import datetime, timezone

import httpx

LOCATIONS = ["dc-east", "dc-west", "eu-central"]


def reconcile_buffer(sent_chunk: list[dict], results: list[dict]) -> list[dict]:
    """Return only events not acknowledged by the server (accepted, duplicate, and rejected are dropped)."""
    acked_indices = {
        r["index"]
        for r in results
        if isinstance(r.get("index"), int) and r.get("status") in ("accepted", "duplicate", "rejected")
    }
    return [ev for i, ev in enumerate(sent_chunk) if i not in acked_indices]


def ensure_setup(client: httpx.Client, count: int) -> list[dict]:
    devices = []
    for i in range(1, count + 1):
        did = f"sim-dev-{i:02d}"
        loc = LOCATIONS[(i - 1) % len(LOCATIONS)]
        key = f"sim-key-{did}"
        while True:
            try:
                r = client.post(
                    "/api/v1/devices",
                    json={"id": did, "name": f"Simulated Sensor {i:02d}", "location": loc, "api_key": key},
                )
                if r.status_code != 409:
                    r.raise_for_status()
                break
            except (httpx.RequestError, httpx.HTTPStatusError) as exc:
                print(f"[setup] waiting for API ({exc})")
                time.sleep(2.0)
        devices.append({"id": did, "key": key, "seq": 0, "buffer": [], "offline_until": 0.0})

    r_rules = client.get("/api/v1/rules")
    r_rules.raise_for_status()
    if not r_rules.json():
        defaults = [
            {
                "name": "High Temperature (>80C)",
                "rule_type": "threshold",
                "severity": "critical",
                "scope_type": "all",
                "config": {"field": "temp", "op": ">", "value": 80, "consecutive": 1},
            },
            {
                "name": "Device Fault Event",
                "rule_type": "event_type",
                "severity": "warning",
                "scope_type": "all",
                "config": {"event_type": "fault"},
            },
            {
                "name": "Device Silence (25s)",
                "rule_type": "silence",
                "severity": "critical",
                "scope_type": "all",
                "config": {"silence_seconds": 25, "auto_resolve": True},
            },
        ]
        for rule in defaults:
            client.post("/api/v1/rules", json=rule).raise_for_status()
        print("[setup] Seeded 3 default rules")
    return devices


def make_event(dev: dict, malformed_rate: float) -> dict:
    dev["seq"] += 1
    if random.random() < malformed_rate:
        return {"event_id": "malformed-uuid", "device_id": dev["id"], "seq": dev["seq"]}

    is_fault = random.random() < 0.04
    temp = round(random.uniform(82.0, 96.0) if random.random() < 0.08 else random.uniform(42.0, 68.0), 2)
    return {
        "event_id": str(uuid.uuid4()),
        "device_id": dev["id"],
        "seq": dev["seq"],
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "type": "fault" if is_fault else "telemetry",
        "payload": {"temp": temp, "humidity": round(random.uniform(30, 60), 1)} if not is_fault else {"code": "E_FAN"},
    }


def send_events(client: httpx.Client, dev: dict, events: list[dict], max_retries: int = 3) -> list[dict]:
    """Send events in chunks; return any unacknowledged events to keep in buffer."""
    remaining: list[dict] = []
    for i in range(0, len(events), 100):
        chunk = events[i : i + 100]
        sent_ok = False
        attempt = 0
        while attempt < max_retries:
            try:
                r = client.post("/api/v1/events", json=chunk, headers={"X-Device-Key": dev["key"]})
            except httpx.RequestError as exc:
                attempt += 1
                delay = min(15.0, (2 ** (attempt - 1)) * random.uniform(0.8, 1.2))
                print(f"[network-err] {dev['id']} {exc.__class__.__name__}; keeping {len(chunk)} buffered, retry in {delay:.1f}s")
                time.sleep(delay)
                continue

            if r.status_code == 429:
                wait = max(1, int(r.headers.get("Retry-After", "2")))
                print(f"[backpressure] {dev['id']} got 429, sleeping {wait}s")
                time.sleep(wait)
                attempt += 1
                continue

            if r.status_code == 202:
                body = r.json()
                unacked = reconcile_buffer(chunk, body.get("results", []))
                remaining.extend(unacked)
                print(
                    f"[ingest] {dev['id']} sent={len(chunk)} accepted={body['accepted']} dup={body['duplicate']} rejected={body['rejected']}"
                )
                sent_ok = True
                break

            attempt += 1
            delay = min(15.0, (2 ** (attempt - 1)) * random.uniform(0.8, 1.2))
            print(f"[error] {dev['id']} HTTP {r.status_code}: {r.text[:100]}; retry in {delay:.1f}s")
            time.sleep(delay)

        if not sent_ok:
            remaining.extend(chunk)
    return remaining


def main() -> None:
    p = argparse.ArgumentParser(description="Device fleet simulator")
    p.add_argument("--url", default="http://localhost:8000")
    p.add_argument("--devices", type=int, default=4)
    p.add_argument("--rate", type=float, default=1.0, help="Events per second per device")
    p.add_argument("--duration", type=int, default=75, help="Total run seconds (0 = forever)")
    p.add_argument("--offline-every", type=int, default=20)
    p.add_argument("--offline-duration", type=int, default=35)
    p.add_argument("--dup-rate", type=float, default=0.15)
    p.add_argument("--ooo-rate", type=float, default=0.2)
    p.add_argument("--malformed-rate", type=float, default=0.05)
    args = p.parse_args()

    with httpx.Client(base_url=args.url, timeout=5.0) as client:
        devices = ensure_setup(client, args.devices)
        start = time.monotonic()
        next_offline = start + args.offline_every
        interval = 1.0 / max(args.rate, 0.1)

        while args.duration == 0 or (time.monotonic() - start) < args.duration:
            now = time.monotonic()
            if args.offline_every > 0 and now >= next_offline:
                victim = random.choice(devices)
                victim["offline_until"] = now + args.offline_duration
                print(f"[offline] {victim['id']} going offline for {args.offline_duration}s")
                next_offline = now + args.offline_every

            for dev in devices:
                ev = make_event(dev, args.malformed_rate)
                if now < dev["offline_until"]:
                    dev["buffer"].append(ev)
                    continue

                if dev["buffer"]:
                    buf = dev["buffer"]
                    dups = [e for e in buf if e.get("event_id") != "malformed-uuid" and random.random() < args.dup_rate]
                    replay = buf + dups + [ev]
                    if random.random() < args.ooo_rate and len(replay) > 2:
                        random.shuffle(replay)
                    print(f"[replay] {dev['id']} reconnecting with {len(buf)} buffered + {len(dups)} duplicates")
                    dev["buffer"] = send_events(client, dev, replay)
                else:
                    dev["buffer"] = send_events(client, dev, [ev])

            time.sleep(interval)

        for dev in devices:
            while dev["buffer"]:
                print(f"[flush] {dev['id']} flushing {len(dev['buffer'])} buffered events")
                dev["buffer"] = send_events(client, dev, dev["buffer"])
                if dev["buffer"]:
                    time.sleep(2.0)


if __name__ == "__main__":
    main()
