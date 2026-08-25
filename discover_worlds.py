"""
Discover active Travian worlds from Getter-Tools' public server list and
emit them in the same shape as worlds.json.

Getter-Tools marks up each server row with schema.org/GameServer microdata,
so we read that instead of scraping raw table layout:
    itemprop='alternateName' -> game world hostname (e.g. ts1.x1.international.travian.com)
    itemprop='serverStatus'  -> content="Online" | "OfflineTemporarily" | ...
    itemprop="name"          -> display name (e.g. "Server 1")
    itemprop="description"   -> Travian version ("Travian Legends" / "Travian Kingdoms")

Only "Travian Legends" worlds are kept: the pipeline parses the public
map.sql `x_world` dump format, which is a Legends-only export — Kingdoms
worlds aren't known to publish the same file.

Usage:
    python discover_worlds.py > worlds.json
    python discover_worlds.py --out worlds.json
"""

import argparse
import html
import json
import logging
import random
import re
import time

import requests

log = logging.getLogger(__name__)

REGIONS = ["International", "America", "Asia", "Europe", "Arabics"]
LIST_URL = "https://www.gettertools.com/en/67-Travian-server-list?l={region}"

REQUEST_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}
MAX_RETRIES = 3
BASE_BACKOFF_SECONDS = 5
MIN_DELAY_BETWEEN_REQUESTS = 2.0
MAX_DELAY_BETWEEN_REQUESTS = 4.0

ALLOWED_VERSIONS = {"Travian Legends"}

ROW_RE = re.compile(
    r"<tr itemscope itemtype=\"http://schema\.org/GameServer\">(.*?)</tr>",
    re.DOTALL,
)
TD_RE = re.compile(r"<td[^>]*>(.*?)</td>", re.DOTALL)
NAME_RE = re.compile(r'itemprop="name">([^<]+)<')
STATUS_CONTENT_RE = re.compile(r'content="([^"]+)"')

# Column order in the table (0-indexed), per Getter-Tools' header row:
# Name | URL | Version | Last update(x2) | Running since | Gameday | Players
# | Romans% | Teutons% | Gauls% | Deleted | Pop/Player | Online | Statistics
COL_HOSTNAME = 1
COL_VERSION = 2
COL_GAMEDAY = 6
COL_PLAYERS = 7
COL_STATUS = 13
EXPECTED_COLS = 15


def strip_tags(fragment: str) -> str:
    return html.unescape(re.sub(r"<[^>]+>", "", fragment)).strip()


def infer_speed(hostname: str) -> int:
    for segment in hostname.split("."):
        match = re.fullmatch(r"x(\d+)", segment, re.IGNORECASE) or re.search(
            r"x(\d+)$", segment, re.IGNORECASE
        )
        if match:
            return int(match.group(1))
    return 1


def make_code(region: str, hostname: str) -> str:
    prefix = hostname.split(".")[0].lower()
    return f"{region.lower()}_{prefix}"


def parse_region(region: str, page_html: str) -> list[dict]:
    worlds = []
    for row_match in ROW_RE.finditer(page_html):
        row = row_match.group(1)
        cols = TD_RE.findall(row)
        if len(cols) < EXPECTED_COLS:
            log.warning("Skipping malformed row in %s (%d cols)", region, len(cols))
            continue

        version = strip_tags(cols[COL_VERSION])
        if version not in ALLOWED_VERSIONS:
            continue

        status_match = STATUS_CONTENT_RE.search(cols[COL_STATUS])
        status = status_match.group(1) if status_match else strip_tags(cols[COL_STATUS])
        if status != "Online":
            continue

        try:
            players = int(strip_tags(cols[COL_PLAYERS]).replace(",", "") or "0")
        except ValueError:
            players = 0
        if players <= 0:
            continue

        name_match = NAME_RE.search(cols[0])
        display_name = name_match.group(1).strip() if name_match else strip_tags(cols[0])
        hostname = strip_tags(cols[COL_HOSTNAME])
        if not hostname:
            continue

        worlds.append(
            {
                "name": make_code(region, hostname),
                "url": f"https://{hostname}/map.sql",
                "label": f"{region} {display_name}",
                "speed": infer_speed(hostname),
                "tribes": 3,
            }
        )
    return worlds


def fetch_region(region: str, session: requests.Session) -> str:
    url = LIST_URL.format(region=region)
    for attempt in range(1, MAX_RETRIES + 1):
        log.info("Fetching %s (attempt %d/%d)", url, attempt, MAX_RETRIES)
        resp = session.get(url, timeout=30, headers=REQUEST_HEADERS)
        if resp.status_code == 429 and attempt < MAX_RETRIES:
            retry_after = resp.headers.get("Retry-After")
            wait = float(retry_after) if retry_after else BASE_BACKOFF_SECONDS * (2 ** (attempt - 1))
            wait += random.uniform(0, 1)
            log.warning("Rate limited on %s, waiting %.1fs before retry", region, wait)
            time.sleep(wait)
            continue
        resp.raise_for_status()
        return resp.text
    resp.raise_for_status()
    return resp.text


def discover(regions: list[str]) -> list[dict]:
    session = requests.Session()
    worlds = []
    seen_hostnames = set()
    failures = 0

    for i, region in enumerate(regions):
        if i > 0:
            time.sleep(random.uniform(MIN_DELAY_BETWEEN_REQUESTS, MAX_DELAY_BETWEEN_REQUESTS))
        try:
            page_html = fetch_region(region, session)
        except requests.RequestException as exc:
            log.error("Failed to fetch %s: %s", region, exc)
            failures += 1
            continue

        for world in parse_region(region, page_html):
            hostname = world["url"]
            if hostname in seen_hostnames:
                continue
            seen_hostnames.add(hostname)
            worlds.append(world)

    if failures == len(regions):
        raise RuntimeError("All region fetches failed; refusing to emit an empty world list")

    worlds.sort(key=lambda w: w["name"])
    return worlds


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", help="Write JSON to this file instead of stdout")
    parser.add_argument("--regions", nargs="+", default=REGIONS, help="Regions to scan")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

    worlds = discover(args.regions)
    log.info("Discovered %d active world(s)", len(worlds))

    output = json.dumps(worlds, indent=2)
    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            f.write(output + "\n")
    else:
        print(output)


if __name__ == "__main__":
    main()
