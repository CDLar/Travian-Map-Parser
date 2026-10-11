"""
Run observability for pipeline.py: a [world/step] prefix on every log line,
GitHub Actions annotations for safeguards and failures, and the markdown
run report built from sync_runs rows.

Annotations (::error / ::warning / ::notice) surface at the top of the run
page and in `gh run view`, so a tripped safeguard is visible without opening
each matrix job's log. Outside Actions they degrade to ordinary log lines.
"""

import logging
import os
import sys

log = logging.getLogger("pipeline")

# ---------------------------------------------------------------------------
# Log context — which world / step the process is working on
# ---------------------------------------------------------------------------
_ctx: dict[str, str | None] = {"world": None, "step": None}
_UNSET = object()


def set_log_context(world=_UNSET, step=_UNSET):
    if world is not _UNSET:
        _ctx["world"] = world
    if step is not _UNSET:
        _ctx["step"] = step


def current_step() -> str | None:
    return _ctx["step"]


def context_prefix() -> str:
    parts = [p for p in (_ctx["world"], _ctx["step"]) if p]
    return f"[{'/'.join(parts)}] " if parts else ""


def install_log_context():
    """Give every LogRecord a `ctx` attribute (used as %(ctx)s in the format)."""
    base_factory = logging.getLogRecordFactory()

    def factory(*args, **kwargs):
        record = base_factory(*args, **kwargs)
        record.ctx = context_prefix()
        return record

    logging.setLogRecordFactory(factory)


# ---------------------------------------------------------------------------
# GitHub Actions annotations + step summary
# ---------------------------------------------------------------------------
_LEVELS = {"error": logging.ERROR, "warning": logging.WARNING, "notice": logging.INFO}


def _in_actions() -> bool:
    return os.getenv("GITHUB_ACTIONS") == "true"


def _escape_data(s: str) -> str:
    return s.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")


def _escape_property(s: str) -> str:
    return _escape_data(s).replace(":", "%3A").replace(",", "%2C")


def format_annotation(level: str, title: str, message: str) -> str:
    return f"::{level} title={_escape_property(title)}::{_escape_data(message)}"


def annotate(level: str, title: str, message: str):
    """Log the message, and in Actions also raise it as a run-page annotation."""
    log.log(_LEVELS[level], f"{title}: {message}")
    if _in_actions():
        sys.stderr.flush()
        print(format_annotation(level, title, context_prefix() + message), flush=True)


def write_step_summary(markdown: str):
    path = os.getenv("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as f:
            f.write(markdown + "\n")
    else:
        log.info("Run report:\n" + markdown)


# ---------------------------------------------------------------------------
# Run report — one table for the whole run, from sync_runs rows (pure)
# ---------------------------------------------------------------------------
_STATUS_ORDER = {"failed": 0, "aborted": 1, "ok": 2}


def _num(v) -> str:
    return "–" if v is None else f"{v:,}"


def _cell(text: str | None) -> str:
    return (text or "").replace("|", "\\|").replace("\n", " ").strip()


def _status_label(row: dict) -> str:
    if row["status"] == "failed":
        return "❌ failed"
    if row["status"] == "aborted":
        return "⛔ aborted"
    return "⚠️ ok" if row.get("warnings") else "✅ ok"


def problem_worlds(rows: list[dict], expected: list[str]) -> tuple[list[str], list[str]]:
    """(worlds that recorded failed/aborted, expected worlds with no record)."""
    recorded = {r["world"] for r in rows}
    bad = sorted(r["world"] for r in rows if r["status"] in ("failed", "aborted"))
    missing = sorted(set(expected) - recorded)
    return bad, missing


def format_run_report(rows: list[dict], expected: list[str], *, source: str | None,
                      domains: str | None, run_id: str, attempt: str | None) -> str:
    syncs = [r for r in rows if r["status"] != "dropped"]
    dropped = sorted(r["world"] for r in rows if r["status"] == "dropped")
    bad, missing = problem_worlds(syncs, expected)
    n_ok = sum(1 for r in syncs if r["status"] == "ok")

    lines = [
        f"### Travian sync — {domains or 'all groups'}",
        "",
        f"Run `{run_id}` (attempt {attempt or 1}) · world list: **{source or 'unknown'}** · "
        f"**{n_ok}/{len(expected)}** worlds synced",
        "",
    ]
    if source == "fallback":
        lines += ["> ⚠️ World discovery failed — synced the committed `worlds.json`; "
                  "stale-world cleanup was skipped.", ""]
    if bad or missing:
        lines += [f"> ❌ Needs attention: {', '.join(bad + missing)}", ""]

    lines += [
        "| Status | World | Rows | vs last | Written | Unchanged | Pruned | Inactive | Retries | Time | Notes |",
        "|---|---|--:|--:|--:|--:|--:|--:|--:|--:|---|",
    ]
    for r in sorted(syncs, key=lambda r: (_STATUS_ORDER.get(r["status"], 9),
                                          not r.get("warnings"), r["world"])):
        ratio = "new" if r.get("ratio") is None else f"{r['ratio']:.1%}"
        secs = "–" if r.get("duration_ms") is None else f"{r['duration_ms'] / 1000:.0f}s"
        notes = r.get("reason") or r.get("warnings")
        if r.get("failed_step"):
            notes = f"at `{r['failed_step']}`: {notes}"
        lines.append(
            f"| {_status_label(r)} | {r['world']} | {_num(r.get('rows_kept'))} | {ratio} | "
            f"{_num(r.get('latest_written'))} | {_num(r.get('latest_skipped'))} | "
            f"{_num(r.get('latest_pruned'))} | {_num(r.get('inactive_flagged'))} | "
            f"{_num(r.get('retries'))} | {secs} | {_cell(notes)} |"
        )
    for world in missing:
        lines.append(f"| ❓ no record | {world} | | | | | | | | | job ended before recording — see its log |")

    if dropped:
        lines += ["", f"🗑️ Dropped ended worlds: {', '.join(dropped)}"]
    return "\n".join(lines)
