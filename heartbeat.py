#!/usr/bin/env python3
"""Zero-secret 24h container heartbeat & wake-latency probe.

Pure Python 3.12 standard library only. No secrets, no API keys, no trading code.
Listens on 0.0.0.0:$PORT (default 8080).
"""
import json
import os
import socket
import threading
import time
import uuid
import urllib.error
import urllib.request
from collections import deque
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

SERVICE = "deployvera-heartbeat-probe"
def _resolve_data_dir():
    """Use /app/data inside the container; fall back to ./data next to this file
    for local runs where /app is not writable."""
    override = os.environ.get("DATA_DIR")
    candidates = [Path(override)] if override else [Path("/app/data"), Path(__file__).resolve().parent / "data"]
    for cand in candidates:
        try:
            cand.mkdir(parents=True, exist_ok=True)
            probe = cand / ".write_test"
            probe.write_text("ok")
            probe.unlink()
            return cand
        except OSError:
            continue
    return candidates[-1]


DATA_DIR = _resolve_data_dir()
DATA_FILE = DATA_DIR / "heartbeat.jsonl"
PROBE_TIMEOUT_S = 6
USER_AGENT = "deployvera-heartbeat-probe/1.0 (read-only)"

BOOT_ID = str(uuid.uuid4())[:12]
STARTED_AT = time.time()
STARTED_MONO = time.monotonic()
STARTED_UTC = datetime.fromtimestamp(STARTED_AT, timezone.utc).isoformat().replace("+00:00", "Z")

LOCK = threading.Lock()
STATE = {
    "prior_boots_seen": 0,
    "prior_boot_ids": [],
    "data_writable": None,
    "data_error": None,
    "egress": None,
    "binance_fapi_public_time": None,
    "minute_ticks_total": 0,
    "minute_late_gt_2s": 0,
    "minute_late_gt_5s": 0,
    "minute_max_delay_s": 0.0,
    "hourly_ticks_total": 0,
    "hourly_late_gt_2s": 0,
    "hourly_late_gt_5s": 0,
    "hourly_max_delay_s": 0.0,
    "last_minute_tick": None,
    "last_hourly_tick": None,
}
MINUTE_TICKS = deque(maxlen=200)
HOURLY_TICKS = deque(maxlen=72)


def utc_iso(ts=None):
    if ts is None:
        ts = time.time()
    return datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def log(msg):
    print(f"[{utc_iso()}] {msg}", flush=True)


def append_jsonl(record):
    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        with open(DATA_FILE, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(record, ensure_ascii=False) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        with LOCK:
            STATE["data_writable"] = True
            STATE["data_error"] = None
        return True
    except OSError as exc:
        with LOCK:
            STATE["data_writable"] = False
            STATE["data_error"] = f"{type(exc).__name__}: {exc}"
        log(f"jsonl write failed: {type(exc).__name__}: {exc}")
        return False


def scan_prior_boots():
    prior_ids = []
    try:
        if DATA_FILE.exists():
            with open(DATA_FILE, "r", encoding="utf-8", errors="replace") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                    except ValueError:
                        continue
                    if isinstance(rec, dict) and rec.get("event") == "boot" and rec.get("boot_id"):
                        prior_ids.append(rec["boot_id"])
    except OSError as exc:
        log(f"prior boot scan failed: {type(exc).__name__}: {exc}")
    with LOCK:
        STATE["prior_boots_seen"] = len(prior_ids)
        STATE["prior_boot_ids"] = prior_ids[-20:]
    return prior_ids


def http_get_json(url):
    """GET url, return (status, parsed_json_or_none, latency_ms, error)."""
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=PROBE_TIMEOUT_S) as resp:
            body = resp.read(65536)
            status = resp.status
        latency = round((time.monotonic() - t0) * 1000, 1)
        try:
            data = json.loads(body.decode("utf-8", errors="replace"))
        except ValueError:
            data = None
        return status, data, latency, None
    except urllib.error.HTTPError as exc:
        latency = round((time.monotonic() - t0) * 1000, 1)
        try:
            body = exc.read(4096).decode("utf-8", errors="replace")
        except Exception:
            body = ""
        return exc.code, None, latency, f"HTTP {exc.code}: {body[:200]}".strip()
    except (urllib.error.URLError, socket.timeout, TimeoutError, OSError) as exc:
        latency = round((time.monotonic() - t0) * 1000, 1)
        return None, None, latency, f"{type(exc).__name__}: {exc}"


def probe_egress():
    result = {"ip": None, "country": None, "region": None, "city": None, "org": None,
              "source": None, "probe_utc": utc_iso(), "error": None}
    errors = []
    for source, url in (("ipinfo.io", "https://ipinfo.io/json"), ("ifconfig.co", "https://ifconfig.co/json")):
        status, data, latency, err = http_get_json(url)
        if err is None and isinstance(data, dict) and data.get("ip"):
            result.update({
                "ip": data.get("ip"),
                "country": data.get("country") or data.get("country_iso"),
                "region": data.get("region") or data.get("region_name"),
                "city": data.get("city"),
                "org": data.get("org") or data.get("asn_org"),
                "source": source,
                "http_status": status,
                "latency_ms": latency,
                "probe_utc": utc_iso(),
                "error": "; ".join(errors) if errors else None,
            })
            return result
        errors.append(f"{source}: {err or f'HTTP {status} unexpected body'}")
    result["error"] = "; ".join(errors)
    result["probe_utc"] = utc_iso()
    return result


def probe_binance_time():
    status, data, latency, err = http_get_json("https://fapi.binance.com/fapi/v1/time")
    server_time = data.get("serverTime") if isinstance(data, dict) else None
    return {
        "endpoint": "https://fapi.binance.com/fapi/v1/time",
        "http_status": status,
        "latency_ms": latency,
        "server_time_ms": server_time,
        "geo_blocked_451": status == 451,
        "probe_utc": utc_iso(),
        "error": err,
    }


def run_startup_probes():
    egress = probe_egress()
    with LOCK:
        STATE["egress"] = egress
    binance = probe_binance_time()
    with LOCK:
        STATE["binance_fapi_public_time"] = binance
    append_jsonl({"event": "startup_probe", "boot_id": BOOT_ID, "egress": egress,
                  "binance_fapi_public_time": binance})
    log(f"startup probes done: egress={egress.get('country')} binance_status={binance.get('http_status')}")


def next_target(now_ts):
    """Next HH:MM:05 UTC strictly after now_ts."""
    now = datetime.fromtimestamp(now_ts, timezone.utc)
    target = now.replace(second=5, microsecond=0)
    if target.timestamp() <= now_ts:
        target += timedelta(minutes=1)
    return target


def scheduler():
    prev_mono = None
    while True:
        target = next_target(time.time())
        scheduled_ts = target.timestamp()
        while True:
            remaining = scheduled_ts - time.time()
            if remaining <= 0:
                break
            time.sleep(min(remaining, 1.0))
        actual_ts = time.time()
        actual_mono = time.monotonic()
        delay_s = round(actual_ts - scheduled_ts, 3)
        mono_elapsed_s = round(actual_mono - prev_mono, 3) if prev_mono is not None else None
        prev_mono = actual_mono

        w0 = time.monotonic()
        time.sleep(0.05)
        work_ms = round((time.monotonic() - w0) * 1000, 3)

        is_hourly = target.minute == 1
        tick = {
            "event": "hourly_tick" if is_hourly else "minute_tick",
            "boot_id": BOOT_ID,
            "scheduled_utc": target.isoformat().replace("+00:00", "Z"),
            "actual_utc": utc_iso(actual_ts),
            "delay_s": delay_s,
            "monotonic_elapsed_s": mono_elapsed_s,
            "work_ms": work_ms,
            "is_hourly_target": is_hourly,
        }
        if is_hourly:
            tick["binance_fapi_public_time"] = probe_binance_time()

        with LOCK:
            STATE["minute_ticks_total"] += 1
            if delay_s > 2:
                STATE["minute_late_gt_2s"] += 1
            if delay_s > 5:
                STATE["minute_late_gt_5s"] += 1
            STATE["minute_max_delay_s"] = max(STATE["minute_max_delay_s"], delay_s)
            STATE["last_minute_tick"] = tick
            MINUTE_TICKS.append(tick)
            if is_hourly:
                STATE["hourly_ticks_total"] += 1
                if delay_s > 2:
                    STATE["hourly_late_gt_2s"] += 1
                if delay_s > 5:
                    STATE["hourly_late_gt_5s"] += 1
                STATE["hourly_max_delay_s"] = max(STATE["hourly_max_delay_s"], delay_s)
                STATE["last_hourly_tick"] = tick
                HOURLY_TICKS.append(tick)
        append_jsonl(tick)
        log(f"tick scheduled={tick['scheduled_utc']} delay_s={delay_s} work_ms={work_ms} hourly={is_hourly}")


class Handler(BaseHTTPRequestHandler):
    server_version = SERVICE
    sys_version = ""

    def log_message(self, fmt, *args):
        pass

    def _send(self, payload, status=200):
        body = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        path = self.path.split("?", 1)[0].rstrip("/") or "/"
        with LOCK:
            if path in ("/", "/health"):
                now = time.time()
                payload = {
                    "service": SERVICE,
                    "status": "ok",
                    "boot_id": BOOT_ID,
                    "started_utc": STARTED_UTC,
                    "now_utc": utc_iso(now),
                    "uptime_s": round(now - STARTED_AT, 3),
                    "prior_boots_seen": STATE["prior_boots_seen"],
                    "prior_boot_ids": list(STATE["prior_boot_ids"]),
                    "data_file": str(DATA_FILE),
                    "data_writable": STATE["data_writable"],
                    "data_error": STATE["data_error"],
                    "counters": {k: STATE[k] for k in (
                        "minute_ticks_total", "minute_late_gt_2s", "minute_late_gt_5s", "minute_max_delay_s",
                        "hourly_ticks_total", "hourly_late_gt_2s", "hourly_late_gt_5s", "hourly_max_delay_s")},
                    "last_minute_tick": STATE["last_minute_tick"],
                    "last_hourly_tick": STATE["last_hourly_tick"],
                    "egress": STATE["egress"],
                    "binance_fapi_public_time": STATE["binance_fapi_public_time"],
                    "endpoints": ["/", "/health", "/hourly", "/recent"],
                }
                # also expose counters at top level for easy reading
                payload.update(payload["counters"])
            elif path == "/hourly":
                ticks = list(HOURLY_TICKS)
                payload = {"boot_id": BOOT_ID, "count": len(ticks), "ticks": ticks}
            elif path == "/recent":
                ticks = list(MINUTE_TICKS)[-120:]
                payload = {"boot_id": BOOT_ID, "count": len(ticks), "ticks": ticks}
            else:
                payload = None
        if payload is None:
            self._send({"status": "not_found", "path": path,
                        "endpoints": ["/", "/health", "/hourly", "/recent"]}, 404)
        else:
            self._send(payload)


def main():
    port = int(os.environ.get("PORT", "8080"))
    prior = scan_prior_boots()
    append_jsonl({"event": "boot", "boot_id": BOOT_ID, "started_utc": STARTED_UTC,
                  "prior_boots_seen": len(prior), "hostname": socket.gethostname()})
    log(f"boot boot_id={BOOT_ID} prior_boots_seen={len(prior)} data_file={DATA_FILE}")

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    server.daemon_threads = True
    threading.Thread(target=run_startup_probes, name="startup-probes", daemon=True).start()
    threading.Thread(target=scheduler, name="scheduler", daemon=True).start()
    log(f"listening on 0.0.0.0:{port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
