"""
Discover active Travian worlds from Travian's own official lobby metadata
API and emit them in the same shape as worlds.json.

Source: https://lobby.legends.travian.com/api/metadata — the same endpoint
the official Gameworld Calendar page (travian.com/<domain>/calendar) calls
client-side (found via its startpage.*.js bundle: Config.lobby.host +
"/api/metadata"). Returns every gameworld Travian has ever scheduled —
past, current, and upcoming — each with start/end unix timestamps and a
metadata block (speed, url, display name, type, domain).

Kept, when currently running (start has passed, end hasn't) and not gated
behind a registration key:
  - type == "normal" worlds in the regional domains (REGIONAL_DOMAINS:
    international, europe, america, asia, arabics), each its own group;
  - type == "LocalServer" worlds (national servers like Travian CZSK, on
    domains cz/si/pt/it/id/...), all lumped into the one "local" group so
    new national domains are picked up without a code change.
Excluded: "NYS" (New Year Special), "TTQ" (tournament qualifiers), "CW"
(Community Week), "RoG" (Alpha/season-pass), "PTR" (test realm).

Groups are what --domains (and the workflow's `domains` input) select by.

Usage:
    python discover_worlds.py > worlds.json
    python discover_worlds.py --out worlds.json
    python discover_worlds.py --merge worlds.discovered.json --into worlds.json --domains asia
        # no fetch: replace only the asia entries of worlds.json with the
        # discovered ones, keeping every other group's entries as they are
"""

import argparse
import json
import logging
import re
import time

import requests

log = logging.getLogger(__name__)

METADATA_URL = "https://lobby.legends.travian.com/api/metadata"
REGIONAL_DOMAINS = {"international", "europe", "america", "asia", "arabics"}
LOCAL_GROUP = "local"
ALLOWED_GROUPS = REGIONAL_DOMAINS | {LOCAL_GROUP}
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


def group_of(domain: str | None, world_type: str | None) -> str | None:
    """Which group a lobby entry belongs to, or None if it isn't tracked."""
    if world_type == "normal" and domain in REGIONAL_DOMAINS:
        return domain
    if world_type == "LocalServer":
        return LOCAL_GROUP
    return None


def group_of_code(code: str) -> str:
    """The group a world code belongs to: its regional domain prefix
    ('europe12' -> 'europe'), else 'local' for national servers ('cz1')."""
    m = re.match(r"^[a-z]+", code)
    domain = m.group(0) if m else code
    return domain if domain in REGIONAL_DOMAINS else LOCAL_GROUP


def merge_worlds(existing: list[dict], discovered: list[dict], groups: set[str]) -> list[dict]:
    """Pure. Replace the entries of `groups` in `existing` with `discovered`;
    entries of every other group are kept untouched. A region-scoped run only
    sees its own groups, so it must never drop anyone else's worlds."""
    kept = [w for w in existing if group_of_code(w["name"]) not in groups]
    return sorted(kept + discovered, key=lambda w: w["name"])


def discover(groups: set[str] = ALLOWED_GROUPS) -> list[dict]:
    entries = fetch_metadata()
    now = int(time.time())
    worlds = []

    for entry in entries:
        metadata = entry.get("metadata") or {}
        if group_of(entry.get("domain"), metadata.get("type")) not in groups:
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
    parser.add_argument("--merge", metavar="DISCOVERED",
                        help="merge this discovered list into --into instead of fetching")
    parser.add_argument("--into", metavar="WORLDS_JSON",
                        help="with --merge: the full world list to update in place")
    parser.add_argument("--domains", help=(
        "Comma-separated subset of groups to discover (e.g. 'international' "
        "or 'local'). Defaults to all of: " + ", ".join(sorted(ALLOWED_GROUPS))
    ))
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

    groups = ALLOWED_GROUPS
    if args.domains:
        groups = {d.strip() for d in args.domains.split(",") if d.strip()}
        unknown = groups - ALLOWED_GROUPS
        if unknown:
            raise SystemExit(f"ABORT: unknown group(s) {sorted(unknown)}; "
                              f"allowed: {sorted(ALLOWED_GROUPS)}")

    if args.merge:
        if not args.into:
            raise SystemExit("ABORT: --merge needs --into")
        with open(args.merge, encoding="utf-8") as f:
            discovered = json.load(f)
        with open(args.into, encoding="utf-8") as f:
            existing = json.load(f)
        merged = merge_worlds(existing, discovered, groups)
        with open(args.into, "w", encoding="utf-8") as f:
            f.write(json.dumps(merged, indent=2) + "\n")
        log.info("Merged %d discovered world(s) for %s into %s (%d total)",
                 len(discovered), ", ".join(sorted(groups)), args.into, len(merged))
        return

    worlds = discover(groups)
    log.info("Discovered %d active world(s)", len(worlds))

    output = json.dumps(worlds, indent=2)
    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            f.write(output + "\n")
    else:
        print(output)


if __name__ == "__main__":
    main()
