"""
Discover active Travian worlds from Travian's own official lobby metadata
API and emit them in the same shape as worlds.json.

Source: https://lobby.legends.travian.com/api/metadata — the same endpoint
the official Gameworld Calendar page (travian.com/<domain>/calendar) calls
client-side (found via its startpage.*.js bundle: Config.lobby.host +
"/api/metadata"). Returns every gameworld Travian has ever scheduled —
past, current, and upcoming — each with start/end unix timestamps and a
metadata block (speed, url, display name, type, domain).

Every world that is currently running (start has passed, end hasn't) is
kept, whatever its type, in one of these groups:
  - "international", "europe", "america", "asia", "arabics": type == "normal"
    worlds on that regional domain, each region its own group;
  - "local": national servers (type "LocalServer", domains cz/si/pt/it/...),
    plus any "normal" world on a non-regional domain;
  - "special": every other type (RoG, CW, TTF finals, NYS, TTQ, PTR, and any
    type Travian invents later), whatever its domain.

Groups are what --domains (and the workflow's `domains` input) select by.
A world's group can't always be read off its code (RoG "international15"
looks like an international world), so each emitted entry carries its
"group", along with its "type" and its "start" timestamp (a code reused for a
new world gets a new start, which the pipeline uses to reset its data).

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
from collections import Counter

import requests

log = logging.getLogger(__name__)

METADATA_URL = "https://lobby.legends.travian.com/api/metadata"
REGIONAL_DOMAINS = {"international", "europe", "america", "asia", "arabics"}
LOCAL_GROUP = "local"
SPECIAL_GROUP = "special"
ALLOWED_GROUPS = REGIONAL_DOMAINS | {LOCAL_GROUP, SPECIAL_GROUP}
NORMAL_TYPES = {"normal", "LocalServer"}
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


def group_of(domain: str | None, world_type: str | None) -> str:
    """Which group a lobby entry belongs to."""
    if world_type not in NORMAL_TYPES:
        return SPECIAL_GROUP
    if world_type == "normal" and domain in REGIONAL_DOMAINS:
        return domain
    return LOCAL_GROUP


def group_of_code(code: str) -> str:
    """Best guess at a world's group from its code alone: its regional domain
    prefix ('europe12' -> 'europe'), else 'local' ('cz1'). Wrong for special
    worlds — only a fallback for entries that don't record their group."""
    m = re.match(r"^[a-z]+", code)
    domain = m.group(0) if m else code
    return domain if domain in REGIONAL_DOMAINS else LOCAL_GROUP


def world_group(world: dict) -> str:
    """The group of a worlds.json entry: the one it records, else a guess
    from its code (entries written before groups were recorded)."""
    return world.get("group") or group_of_code(world["name"])


def world_label(name: str, world_type: str | None) -> str:
    """Display name; special worlds get their type appended, since e.g. a RoG
    world is just called 'Europe - x1'."""
    if world_type in NORMAL_TYPES or not world_type:
        return name
    return f"{name} ({world_type})"


def merge_worlds(existing: list[dict], discovered: list[dict], groups: set[str]) -> list[dict]:
    """Pure. Replace the entries of `groups` in `existing` with `discovered`;
    entries of every other group are kept untouched. A region-scoped run only
    sees its own groups, so it must never drop anyone else's worlds."""
    kept = [w for w in existing if world_group(w) not in groups]
    return sorted(kept + discovered, key=lambda w: w["name"])


def discover(groups: set[str] = ALLOWED_GROUPS) -> list[dict]:
    entries = fetch_metadata()
    now = int(time.time())
    worlds = []

    for entry in entries:
        metadata = entry.get("metadata") or {}
        world_type = metadata.get("type")
        group = group_of(entry.get("domain"), world_type)
        if group not in groups:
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
                "label": world_label(metadata.get("name", code), world_type),
                "speed": metadata.get("speed", 1),
                "group": group,
                "type": world_type,
                "start": entry.get("start"),
            }
        )

    if not worlds:
        raise RuntimeError("No active worlds found; refusing to emit an empty world list")

    by_type = Counter(w["type"] for w in worlds)
    log.info("Active worlds by type: %s",
             ", ".join(f"{t}={n}" for t, n in sorted(by_type.items(), key=lambda x: str(x[0]))))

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
        "Comma-separated subset of groups to discover (e.g. 'international', "
        "'local' or 'special'). Defaults to all of: " + ", ".join(sorted(ALLOWED_GROUPS))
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
