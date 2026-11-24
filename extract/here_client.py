"""
here_client.py

Extract step: poll the HERE Traffic Flow API and store each snapshot as a raw
JSON file. Snapshots piling up in data/raw/ are the training data for the
forecasting model; later the same `fetch_snapshot` output can be published to
Kafka instead of (or as well as) written to disk.

Run (from the project root):

    python -m extract.here_client                 # all regions, every 300 s
    python -m extract.here_client --once          # one snapshot per region
    python -m extract.here_client --interval 600  # custom interval in seconds
    python -m extract.here_client --regions trung_tam,nga_tu_so
    python -m extract.here_client --kafka localhost:9092   # also publish to Kafka

Each poll makes ONE API request PER REGION (see extract/regions.py), so with 3
regions and a 300 s interval that is ~864 requests/day.

Configuration (environment variables or the .env file):
    HERE_API_KEY   required

Security note: the API key travels in the URL query string, so URLs are never
put into log lines or exception messages here.
"""

from __future__ import annotations

import argparse
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Callable

from extract.regions import Region, select_regions

FLOW_URL = "https://data.traffic.hereapi.com/v7/flow"
DEFAULT_OUT_DIR = Path("data/raw")
DEFAULT_INTERVAL_S = 300


class ExtractError(Exception):
    """Raised when a snapshot cannot be fetched or is malformed."""


def load_env_file(path: str | Path = ".env") -> None:
    """Minimal .env loader (KEY=VALUE lines). Existing env vars win."""
    p = Path(path)
    if not p.is_file():
        return
    for line in p.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        os.environ.setdefault(key.strip(), value.strip().strip("'\""))


def build_url(api_key: str, region: Region) -> str:
    query = urllib.parse.urlencode(
        {"in": region.in_param, "locationReferencing": "shape", "apiKey": api_key}
    )
    return f"{FLOW_URL}?{query}"


def fetch_snapshot(api_key: str, region: Region, timeout: float = 30) -> dict[str, Any]:
    """
    Call the API once for one region and return the parsed snapshot, tagged
    with the region name under the key "region".

    Raises:
        ExtractError: on HTTP/network/JSON problems or an unexpected payload.
            The message never contains the request URL (it holds the key).
    """
    try:
        with urllib.request.urlopen(build_url(api_key, region), timeout=timeout) as resp:
            snapshot = json.load(resp)
    except urllib.error.HTTPError as e:
        raise ExtractError(f"HERE API returned HTTP {e.code}") from None
    except (urllib.error.URLError, TimeoutError, OSError):
        raise ExtractError("network error while calling HERE API") from None
    except json.JSONDecodeError:
        raise ExtractError("HERE API returned invalid JSON") from None

    if not isinstance(snapshot, dict) or "sourceUpdated" not in snapshot or "results" not in snapshot:
        raise ExtractError("unexpected payload: missing 'sourceUpdated' or 'results'")
    snapshot["region"] = region.name
    return snapshot


def snapshot_path(snapshot: dict[str, Any], out_dir: str | Path = DEFAULT_OUT_DIR) -> Path:
    """File name from region + sourceUpdated, e.g. hanoi_flow_nga_tu_so_20261113T083547Z.json."""
    stamp = snapshot["sourceUpdated"].replace("-", "").replace(":", "")
    region = snapshot.get("region", "hanoi")
    return Path(out_dir) / f"hanoi_flow_{region}_{stamp}.json"


def save_snapshot(snapshot: dict[str, Any], out_dir: str | Path = DEFAULT_OUT_DIR) -> Path | None:
    """
    Write the snapshot to disk. Returns the path, or None if a snapshot with the
    same sourceUpdated already exists (HERE refreshes less often than we poll,
    so identical snapshots are skipped instead of stored twice).

    An EMPTY existing file counts as missing: it is what a crash/WSL shutdown can
    leave behind, and it must not block the snapshot from being saved again.
    """
    path = snapshot_path(snapshot, out_dir)
    if path.exists() and path.stat().st_size > 0:
        return None
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(json.dumps(snapshot, separators=(",", ":")))
        f.flush()
        os.fsync(f.fileno())  # data on disk BEFORE the rename, else a crash can leave 0 bytes
    tmp.replace(path)  # atomic: readers never see a half-written file
    return path


def check_output_writable(out_dir: str | Path) -> None:
    """
    Fail fast, BEFORE any API call, if snapshots cannot be written.

    Without this, a read-only/wrong-owner volume makes the collector fetch a
    snapshot (one billable API request), fail to save it and crash; with a
    restart policy that repeats forever and burns request quota for nothing.

    Raises:
        ExtractError: if out_dir cannot be created or written to.
    """
    out = Path(out_dir)
    try:
        out.mkdir(parents=True, exist_ok=True)
        probe = out / ".write_probe"
        probe.write_bytes(b"ok")
        probe.unlink()
    except OSError as e:
        raise ExtractError(f"cannot write to {out}: {type(e).__name__}") from None


def run(
    api_key: str,
    regions: list[Region],
    out_dir: Path,
    interval_s: float,
    once: bool,
    publish: Callable[[], int] | None = None,
) -> None:
    """
    Poll every region and save new snapshots. After each poll `publish()` (e.g.
    FilePublisher.publish_pending) is called once to push everything not yet
    delivered to Kafka, including any backlog from an earlier Kafka outage.
    """
    while True:
        failures = 0
        for region in regions:
            try:
                path = save_snapshot(fetch_snapshot(api_key, region), out_dir)
                print(f"[{region.name}] " + (f"saved {path}" if path else "no new data, skipped"), flush=True)
            except ExtractError as e:
                # One failed region/poll must not stop a long-running collector.
                failures += 1
                print(f"[{region.name}] extract failed: {e}", flush=True)
        if publish is not None:
            try:
                sent = publish()
                if sent:
                    print(f"published {sent} messages to Kafka", flush=True)
            except Exception as e:  # noqa: BLE001 - Kafka down must not stop collection
                # Files are safe on disk; the next poll retries the backlog.
                failures += 1
                print(f"Kafka publish FAILED ({type(e).__name__}); will retry next poll", flush=True)
        if once:
            if failures:
                raise SystemExit(1)
            return
        time.sleep(interval_s)


def main() -> None:
    parser = argparse.ArgumentParser(description="Poll HERE traffic flow and store raw snapshots.")
    parser.add_argument("--once", action="store_true", help="fetch one snapshot and exit")
    parser.add_argument("--interval", type=float, default=DEFAULT_INTERVAL_S, help="seconds between polls")
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    parser.add_argument("--kafka", metavar="BOOTSTRAP", help="also deliver every saved snapshot to Kafka (with catch-up after outages), e.g. localhost:9092")
    parser.add_argument("--regions", default="", help="comma-separated region names (default: all)")
    args = parser.parse_args()
    try:
        regions = select_regions([n for n in args.regions.split(",") if n])
    except ValueError as e:
        raise SystemExit(str(e))

    load_env_file()
    api_key = os.environ.get("HERE_API_KEY")
    if not api_key:
        raise SystemExit("HERE_API_KEY is not set (put it in .env or the environment)")
    try:
        check_output_writable(args.out_dir)
    except ExtractError as e:
        raise SystemExit(f"{e}. Not calling the API. Check the data/raw volume permissions.")
    publish = None
    if args.kafka:
        from streaming.producer import FilePublisher

        publish = FilePublisher(args.out_dir, args.kafka).publish_pending
    run(api_key, regions, args.out_dir, args.interval, args.once, publish)


if __name__ == "__main__":
    main()
