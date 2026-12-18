"""Live terminal progress bar for a bulk action, fed by the SSE endpoint.

  API_KEY=bap_... python -m scripts.watch <action_id> [--url http://localhost:8000] [--log]

--log prints one timestamped line per event instead of redrawing the bar
(useful to see that events really arrive incrementally).
"""

import argparse
import json
import os
import sys
import time

import httpx


def bar(d: dict, width: int = 32) -> str:
    pct = d["progressPercent"] or 0
    filled = int(width * pct / 100)
    rate = f"{d['entitiesPerMinute']:,}/min" if d.get("entitiesPerMinute") else "-"
    return (
        f"[{'#' * filled}{'.' * (width - filled)}] {pct:6.2f}%  "
        f"{d['processed']:,}/{d['total'] or 0:,}  ok={d['successCount']:,} "
        f"fail={d['failureCount']:,} skip={d['skippedCount']:,}  {rate}  {d['status']}"
    )


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("action_id")
    ap.add_argument("--url", default="http://localhost:8000")
    ap.add_argument("--log", action="store_true")
    ap.add_argument("--key", default=os.environ.get("API_KEY"), help="API key (default: $API_KEY)")
    a = ap.parse_args()
    if not a.key:
        ap.error("an API key is required: set API_KEY or pass --key")

    t0 = time.monotonic()
    event = None
    url = f"{a.url}/bulk-actions/{a.action_id}/progress"
    # No read timeout: the stream is long-lived; the server sends heartbeats.
    with httpx.stream("GET", url, headers={"X-API-Key": a.key}, timeout=httpx.Timeout(10.0, read=None)) as r:
        r.raise_for_status()
        for line in r.iter_lines():
            if line.startswith("event: "):
                event = line[7:]
            elif line.startswith("data: ") and event:
                d = json.loads(line[6:])
                stamp = f"{time.monotonic() - t0:7.2f}s"
                if event == "throttled":
                    msg = f"rate limited: batch {d['batchNo']} retries in {d['retryInMs'] / 1000:.1f}s"
                    print(f"\n{stamp} {msg}" if not a.log else f"{stamp} throttled  {msg}")
                elif a.log:
                    print(f"{stamp} {event:9}  {bar(d)}")
                else:
                    sys.stdout.write(f"\r{stamp} {bar(d)}")
                    sys.stdout.flush()
                if event == "done":
                    print()
                    return


if __name__ == "__main__":
    main()
