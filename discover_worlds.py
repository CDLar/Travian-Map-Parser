"""
Discover active Travian worlds from Travian's own official lobby metadata
API and emit them in the same shape as worlds.json.

Source: https://lobby.legends.travian.com/api/metadata — the same endpoint
the official Gameworld Calendar page (travian.com/<domain>/calendar) calls
client-side (found via its startpage.*.js bundle: Config.lobby.host +
"/api/metadata"). Returns every gameworld Travian has ever scheduled —
past, current, and upcoming — each with start/end unix timestamps and a
metadata block (speed, url, display name, type, domain).

Kept: type == "normal" worlds in the enabled regions (see ALLOWED_DOMAINS),
currently running (start has passed, end hasn't), not gated behind a
registration key. ALLOWED_DOMAINS is deliberately narrowed to europe +
international for now to keep the DB load down; widen it to re-enable
america / asia / arabics.
Excluded: "LocalServer" (regional one-offs like Travian CZSK), "NYS"
(New Year Special), "TTQ" (tournament qualifiers), "CW" (Community Week),
"RoG" (Alpha/season-pass) — these are niche or key-gated event worlds
rather than the main regional server groups.

Usage:
    python discover_worlds.py > worlds.json
    python discover_worlds.py --out worlds.json
"""

import argparse
import json
import logging
import time

import requests

log = logging.getLogger(__name__)

METADATA_URL = "https://lobby.legends.travian.com/api/metadata"
# Temporarily narrowed to europe + international to reduce DB load.
# Full set: {"international", "america", "asia", "europe", "arabics"}
ALLOWED_DOMAINS = {"international", "europe"}
ALLOWED_TYPES = {"normal"}
REQUEST_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json",
}
MAX_RETRIES = 3
RETRY_DELAY_SECONDS = 5


def fetch_metadata() -> list[dict]:
    last_exc = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            log.info("Fetching %s (attempt %d/%d)", METADATA_URL, attempt, MAX_RETRIES)
            resp = requests.get(METADATA_URL, timeout=30, headers=REQUEST_HEADERS)
            resp.raise_for_status()
            return resp.json()
        except (requests.RequestException, ValueError) as exc:
            last_exc = exc
            log.warning("Fetch failed: %s", exc)
            if attempt < MAX_RETRIES:
                time.sleep(RETRY_DELAY_SECONDS)
    raise RuntimeError(f"Failed to fetch gameworld metadata after {MAX_RETRIES} attempts") from last_exc


def is_active(entry: dict, now: int) -> bool:
    if entry.get("start", 0) > now:
        return False
    end = entry.get("end")
    if end is not None and end <= now:
        return False
    return True


def discover(domains: set[str] = ALLOWED_DOMAINS) -> list[dict]:
    entries = fetch_metadata()
    now = int(time.time())
    worlds = []

    for entry in entries:
        domain = entry.get("domain")
        metadata = entry.get("metadata") or {}
        if domain not in domains:
            continue
        if metadata.get("type") not in ALLOWED_TYPES:
            continue
        if (entry.get("flags") or {}).get("registrationKeyRequired"):
            continue
        if not is_active(entry, now):
            continue

        code = entry.get("name")
        url = metadata.get("url")
        if not code or not url:
            continue

        worlds.append(
            {
                "name": code,
                "url": url.rstrip("/") + "/map.sql",
                "label": metadata.get("name", code),
                "speed": metadata.get("speed", 1),
            }
        )

    if not worlds:
        raise RuntimeError("No active worlds found; refusing to emit an empty world list")

    worlds.sort(key=lambda w: w["name"])
    return worlds


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", help="Write JSON to this file instead of stdout")
    parser.add_argument("--domains", help=(
        "Comma-separated subset of domains to discover (e.g. 'international' "
        "or 'europe'). Defaults to all of: " + ", ".join(sorted(ALLOWED_DOMAINS))
    ))
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

    domains = ALLOWED_DOMAINS
    if args.domains:
        domains = {d.strip() for d in args.domains.split(",") if d.strip()}
        unknown = domains - ALLOWED_DOMAINS
        if unknown:
            raise SystemExit(f"ABORT: unknown domain(s) {sorted(unknown)}; "
                              f"allowed: {sorted(ALLOWED_DOMAINS)}")

    worlds = discover(domains)
    log.info("Discovered %d active world(s)", len(worlds))

    output = json.dumps(worlds, indent=2)
    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            f.write(output + "\n")
    else:
        print(output)


if __name__ == "__main__":
    main()
