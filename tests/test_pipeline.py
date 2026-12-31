import datetime

import pytest

import discover_worlds
import pipeline
import reporting

D = datetime.date


# ---------------------------------------------------------------------------
# parse_rows
# ---------------------------------------------------------------------------
def test_parse_rows_types_and_indices():
    sql_text = (
        "INSERT INTO `x_world` VALUES "
        "(1,-5,10,3,'12345','Rome',67,'Alice',0,'ALLY',250,'99',TRUE,FALSE,FALSE,0);\n"
        "INSERT INTO `x_world` VALUES "
        "(2,1,2,1,'222','Villa',1,'Natars',NULL,NULL,100,'1',FALSE,FALSE,FALSE,0);\n"
        "-- a comment line that must be ignored\n"
    )
    rows = pipeline.parse_rows(sql_text)
    assert len(rows) == 2

    r0 = rows[0]
    assert r0[4] == "12345"          # Village ID
    assert r0[6] == "67"             # Player ID
    assert r0[7] == "Alice"          # Player name
    assert r0[10] == "250"           # Population
    assert r0[12] is True            # Capital

    r1 = rows[1]
    assert r1[8] is None             # Alliance ID -> NULL
    assert r1[9] is None
    assert r1[12] is False


# ---------------------------------------------------------------------------
# short-dump guard
# ---------------------------------------------------------------------------
def test_rebaseline_confirmed():
    # arabics4: real drop 4,764 -> ~2,000 that the guard rejected every day after
    assert pipeline._rebaseline_confirmed(2021, [2020, 1993])
    assert not pipeline._rebaseline_confirmed(2021, [1993])           # not enough evidence yet
    assert not pipeline._rebaseline_confirmed(2021, [])
    assert not pipeline._rebaseline_confirmed(2021, [1500, 2000])     # sizes disagree -> still suspect
    assert not pipeline._rebaseline_confirmed(0, [0, 0])
    assert pipeline._rebaseline_confirmed(2021, [2020, 1993, 100])    # only the newest N count


def test_guard_verdict():
    assert pipeline._guard_verdict(100, 1000) == ("abort", 0.1)      # collapsed
    assert pipeline._guard_verdict(599, 1000)[0] == "abort"          # just under 60%
    assert pipeline._guard_verdict(600, 1000)[0] == "warn"           # at the abort line
    assert pipeline._guard_verdict(799, 1000)[0] == "warn"           # just under 80%
    assert pipeline._guard_verdict(800, 1000)[0] == "ok"
    assert pipeline._guard_verdict(1200, 1000) == ("ok", 1.2)        # growth is fine
    assert pipeline._guard_verdict(5, 0) == ("no-baseline", None)
    assert pipeline._guard_verdict(5, None) == ("no-baseline", None)  # never recorded


def test_prune_is_unusual():
    assert pipeline._prune_is_unusual(200, 1000, True) is True       # 16.7% of table
    assert pipeline._prune_is_unusual(100, 1000, True) is False      # 9.1%
    assert pipeline._prune_is_unusual(11471, 16291, False) is False  # first tracked sync


# ---------------------------------------------------------------------------
# compute_inactivity
# ---------------------------------------------------------------------------
def _series(*pairs):
    return [(D(2026, 8, day), pop) for day, pop in pairs]


def test_flat_player_is_inactive():
    totals = {"7": _series((25, 500), (26, 500), (27, 500), (28, 500))}
    m = pipeline.compute_inactivity(totals, D(2026, 8, 28), 7, 3)["7"]
    assert m["net_change"] == 0
    assert m["days_tracked"] == 4
    assert m["last_growth_date"] is None
    assert m["is_inactive"] is True


def test_growing_player_not_inactive():
    totals = {"7": _series((25, 500), (26, 510), (27, 530), (28, 545))}
    m = pipeline.compute_inactivity(totals, D(2026, 8, 28), 7, 3)["7"]
    assert m["net_change"] == 45
    assert m["last_growth_date"] == D(2026, 8, 28)
    assert m["days_since_growth"] == 0
    assert m["is_inactive"] is False


def test_declining_player_is_inactive():
    totals = {"7": _series((25, 500), (26, 480), (27, 470), (28, 460))}
    m = pipeline.compute_inactivity(totals, D(2026, 8, 28), 7, 3)["7"]
    assert m["net_change"] == -40
    assert m["is_inactive"] is True


def test_needs_min_track_days():
    totals = {"7": _series((27, 500), (28, 500))}
    m = pipeline.compute_inactivity(totals, D(2026, 8, 28), 7, 3)["7"]
    assert m["days_tracked"] == 2
    assert m["is_inactive"] is False


def test_natar_excluded():
    totals = {pipeline.NATAR_PLAYER_ID: _series((25, 1), (26, 1), (27, 1), (28, 1))}
    out = pipeline.compute_inactivity(totals, D(2026, 8, 28), 7, 3)
    assert pipeline.NATAR_PLAYER_ID not in out


def test_window_trims_snapshots_outside_lookback():
    totals = {"7": [
        (D(2026, 8, 1), 100),    # outside the 7-day window
        (D(2026, 8, 20), 400),   # outside
        (D(2026, 8, 22), 400),   # inside (>= Aug 21)
        (D(2026, 8, 25), 400),
        (D(2026, 8, 28), 400),
    ]}
    m = pipeline.compute_inactivity(totals, D(2026, 8, 28), 7, 3)["7"]
    assert m["net_change"] == 0          # baseline is the Aug 22 total, not Aug 1
    assert m["days_tracked"] == 3
    assert m["is_inactive"] is True


def test_recovery_after_dip_counts_as_growth():
    # dips then recovers above the prior value -> last_growth_date is the recovery day
    totals = {"7": _series((24, 500), (25, 480), (26, 470), (27, 470), (28, 510))}
    m = pipeline.compute_inactivity(totals, D(2026, 8, 28), 7, 3)["7"]
    assert m["last_growth_date"] == D(2026, 8, 28)
    assert m["net_change"] == 10
    assert m["is_inactive"] is False


def test_village_loss_does_not_make_active_player_inactive():
    # Lost a 600-pop village on the 27th (total drops) but kept building
    # elsewhere every day: organic growth shows the activity.
    totals = {"7": [(D(2026, 8, 25), 2000, 40), (D(2026, 8, 26), 2040, 40),
                    (D(2026, 8, 27), 1470, 30), (D(2026, 8, 28), 1500, 30)]}
    m = pipeline.compute_inactivity(totals, D(2026, 8, 28), 7, 3)["7"]
    assert m["net_change"] == 100          # 40 + 30 + 30; the first row is the baseline
    assert m["last_growth_date"] == D(2026, 8, 28)
    assert m["is_inactive"] is False


def test_conquest_gain_does_not_make_idle_player_active():
    # Total jumps from a conquered village, but the villages held both days didn't grow
    totals = {"7": [(D(2026, 8, 25), 500, 0), (D(2026, 8, 26), 500, 0),
                    (D(2026, 8, 27), 900, 0), (D(2026, 8, 28), 900, 0)]}
    m = pipeline.compute_inactivity(totals, D(2026, 8, 28), 7, 3)["7"]
    assert m["net_change"] == 0
    assert m["last_growth_date"] is None
    assert m["is_inactive"] is True


def test_single_growth_day_keeps_player_active():
    # Overall decline, but one day of growth: someone is playing
    totals = {"7": _series((24, 500), (25, 480), (26, 490), (27, 470), (28, 460))}
    m = pipeline.compute_inactivity(totals, D(2026, 8, 28), 7, 3)["7"]
    assert m["net_change"] == -40
    assert m["last_growth_date"] == D(2026, 8, 26)
    assert m["days_since_growth"] == 2
    assert m["is_inactive"] is False


def test_organic_falls_back_to_total_change_per_day():
    # Days before the organic_growth column existed (None) use the change in total
    totals = {"7": [(D(2026, 8, 25), 500, None), (D(2026, 8, 26), 500, None),
                    (D(2026, 8, 27), 500, None), (D(2026, 8, 28), 300, 0)]}
    m = pipeline.compute_inactivity(totals, D(2026, 8, 28), 7, 3)["7"]
    assert m["net_change"] == 0            # the drop to 300 was a lost village, not decline
    assert m["is_inactive"] is True


# ---------------------------------------------------------------------------
# village changes: organic growth and events
# ---------------------------------------------------------------------------
def _vrow(village_id, player_id, population, name="V", player_name=None, x="0", y="0"):
    r = [None] * 16
    r[1], r[2], r[4], r[5], r[6], r[7], r[10] = (x, y, village_id, name, player_id,
                                                 player_name or f"p{player_id}", population)
    return tuple(r)


def _old(*villages):
    """villages: (village_id, player_id, population)"""
    return {vid: {"village_id": vid, "player_id": pid, "player_name": f"p{pid}",
                  "alliance_id": None, "alliance_tag": None, "village_name": "V",
                  "x": 0, "y": 0, "population": pop}
            for vid, pid, pop in villages}


def test_organic_growth_counts_only_villages_held_both_days():
    old = _old(("1", "7", 300), ("2", "7", 200), ("3", "9", 400))
    rows = [_vrow("1", "7", "320"),      # +20, kept
            _vrow("3", "7", "410"),      # conquered from 9: not organic for anyone
            _vrow("4", "7", "50"),       # newly founded: not counted
            _vrow("5", "11", "80")]      # new player: no village held both days
    growth = pipeline.compute_organic_growth(old, rows)
    assert growth == {"7": 20}           # village 2 lost: doesn't count against 7


def test_organic_growth_reports_zero_for_idle_player():
    growth = pipeline.compute_organic_growth(_old(("1", "7", 300)), [_vrow("1", "7", "300")])
    assert growth == {"7": 0}


def test_detects_conquest():
    old = _old(("1", "7", 300), ("2", "7", 200))
    rows = [_vrow("1", "9", "290", name="Taken", player_name="Bob"), _vrow("2", "7", "200")]
    out = pipeline.detect_village_events(old, rows, set())
    assert out["destroyed"] == [] and out["skipped"] == 0
    [e] = out["conquered"]
    assert e["event_type"] == "conquered" and e["village_id"] == "1"
    assert (e["old_player_id"], e["new_player_id"], e["new_player_name"]) == ("7", "9", "Bob")
    assert (e["old_population"], e["new_population"]) == (300, "290")
    assert e["village_name"] == "Taken"


def test_conquest_from_inactive_or_natar_is_skipped():
    old = _old(("1", "7", 300), ("2", pipeline.NATAR_PLAYER_ID, 500), ("3", "8", 100))
    rows = [_vrow("1", "9", "300"), _vrow("2", "9", "500"), _vrow("3", "8", "100")]
    out = pipeline.detect_village_events(old, rows, inactive_players={"7"})
    assert out["conquered"] == []
    assert out["skipped"] == 2


def test_destroyed_only_while_owner_still_plays():
    old = _old(("1", "7", 300), ("2", "7", 200), ("3", "9", 100))
    rows = [_vrow("2", "7", "200")]      # 1 gone, 7 still has 2; 9 left the game
    out = pipeline.detect_village_events(old, rows, set())
    [e] = out["destroyed"]
    assert e["village_id"] == "1" and e["old_player_id"] == "7"
    assert e["new_player_id"] is None
    assert out["conquered"] == []


def test_conquest_within_same_alliance_is_skipped():
    old = _old(("1", "7", 300), ("2", "7", 200), ("3", "7", 100))
    old["1"]["alliance_id"] = old["2"]["alliance_id"] = old["3"]["alliance_id"] = "42"
    same, other, none_ = (list(_vrow(v, "9", "100")) for v in ("1", "2", "3"))
    same[8], other[8], none_[8] = "42", "43", "0"
    rows = [tuple(same), tuple(other), tuple(none_)]
    out = pipeline.detect_village_events(old, rows, set())
    assert sorted(e["village_id"] for e in out["conquered"]) == ["2", "3"]
    assert out["skipped"] == 1


def test_allianceless_players_are_not_one_alliance():
    old = _old(("1", "7", 300), ("2", "7", 200))
    old["1"]["alliance_id"] = "0"
    taken = list(_vrow("1", "9", "300")); taken[8] = "0"
    out = pipeline.detect_village_events(old, [tuple(taken), _vrow("2", "7", "200")], set())
    assert len(out["conquered"]) == 1 and out["skipped"] == 0


def test_single_village_player_is_never_conquered_or_destroyed():
    # 7 had one village, now held by 9; 8 had one village, gone, yet 8 still
    # appears (new village id) — neither is a real conquest or destruction
    old = _old(("1", "7", 300), ("2", "8", 200))
    rows = [_vrow("1", "9", "300"), _vrow("5", "8", "200")]
    out = pipeline.detect_village_events(old, rows, set())
    assert out["conquered"] == [] and out["destroyed"] == []
    assert out["skipped"] == 1


def test_single_village_player_quitting_is_not_destroyed():
    old = _old(("1", "7", 300), ("2", "9", 200))
    out = pipeline.detect_village_events(old, [_vrow("2", "9", "200")], set())
    assert out == {"conquered": [], "destroyed": [], "skipped": 0}


def test_new_and_unchanged_villages_are_not_events():
    old = _old(("1", "7", 300))
    rows = [_vrow("1", "7", "350"), _vrow("2", "7", "40")]
    out = pipeline.detect_village_events(old, rows, set())
    assert out == {"conquered": [], "destroyed": [], "skipped": 0}


# ---------------------------------------------------------------------------
# ban-penalty detection
# ---------------------------------------------------------------------------
def test_uniform_drop_is_a_penalty():
    old = _old(("1", "7", 1000), ("2", "7", 500), ("3", "7", 300))
    taken = list(_vrow("1", "7", "700", player_name="Alice")); taken[8], taken[9] = "42", "ALLY"
    rows = [tuple(taken), _vrow("2", "7", "352"), _vrow("3", "7", "207")]
    [p] = pipeline.detect_penalties(old, rows)
    assert (p["player_id"], p["player_name"], p["alliance_id"], p["alliance_tag"]) == \
        ("7", "Alice", "42", "ALLY")
    assert p["villages"] == 3
    assert (p["old_population"], p["new_population"], p["population_lost"]) == (1800, 1259, 541)
    assert p["penalty_pct"] == 30.1
    assert p["spread_pct"] <= 3.0


def test_uneven_rebuilt_drop_is_a_penalty():
    # Yukashi-style: a big cut with some villages partly rebuilt the same day
    old = _old(*[(str(i), "7", 800) for i in range(1, 11)])
    rows = [_vrow(str(i), "7", pop) for i, pop in
            zip(range(1, 11), ["440", "480", "500", "520", "540", "460", "700", "490", "510", "530"])]
    [p] = pipeline.detect_penalties(old, rows)
    assert p["penalty_pct"] == 35.4
    assert p["spread_pct"] > 3.0


def test_small_ban_mostly_rebuilt_is_a_penalty():
    # a 10% ban, rebuilt to about 6%, and one village rebuilt past yesterday
    old = _old(("1", "7", 1000), ("2", "7", 800), ("3", "7", 600), ("4", "7", 500))
    rows = [_vrow("1", "7", "930"), _vrow("2", "7", "750"), _vrow("3", "7", "560"),
            _vrow("4", "7", "510")]
    [p] = pipeline.detect_penalties(old, rows)
    assert p["penalty_pct"] == 5.2


def test_catapulted_villages_are_not_a_penalty():
    # one village hit hard, the rest untouched or growing
    old = _old(("1", "7", 1000), ("2", "7", 500), ("3", "7", 400))
    assert pipeline.detect_penalties(old, [_vrow("1", "7", "600"), _vrow("2", "7", "505"),
                                           _vrow("3", "7", "400")]) == []
    # a bigger op hitting two of five villages hard
    old = _old(("1", "7", 1000), ("2", "7", 900), ("3", "7", 800), ("4", "7", 700),
               ("5", "7", 600))
    assert pipeline.detect_penalties(old, [_vrow("1", "7", "500"), _vrow("2", "7", "450"),
                                           _vrow("3", "7", "810"), _vrow("4", "7", "705"),
                                           _vrow("5", "7", "600")]) == []


def test_penalty_needs_three_judged_villages():
    # a single village can't show a pattern
    assert pipeline.detect_penalties(_old(("1", "7", 1000)), [_vrow("1", "7", "500")]) == []
    # two can match by chance, e.g. both catapulted at once
    old = _old(("1", "7", 1000), ("2", "7", 500))
    assert pipeline.detect_penalties(old, [_vrow("1", "7", "500"), _vrow("2", "7", "250")]) == []
    # small villages don't count toward the judged set
    old = _old(("1", "7", 1000), ("2", "7", 800), ("3", "7", 60))
    assert pipeline.detect_penalties(old, [_vrow("1", "7", "500"), _vrow("2", "7", "400"),
                                           _vrow("3", "7", "20")]) == []


def test_small_dip_is_not_a_penalty():
    old = _old(("1", "7", 1000), ("2", "7", 500), ("3", "7", 400))
    # 2% everywhere
    assert pipeline.detect_penalties(old, [_vrow("1", "7", "980"), _vrow("2", "7", "490"),
                                           _vrow("3", "7", "392")]) == []
    # 4% in total, under the 5% line
    assert pipeline.detect_penalties(old, [_vrow("1", "7", "960"), _vrow("2", "7", "480"),
                                           _vrow("3", "7", "384")]) == []


def test_normal_growth_is_not_a_penalty():
    old = _old(("1", "7", 1000), ("2", "7", 500), ("3", "7", 400))
    assert pipeline.detect_penalties(old, [_vrow("1", "7", "1010"), _vrow("2", "7", "505"),
                                           _vrow("3", "7", "404")]) == []


def test_conquered_and_new_villages_are_ignored_for_penalties():
    old = _old(("1", "7", 1000), ("2", "7", 500), ("5", "7", 200), ("3", "7", 400))
    rows = [_vrow("1", "7", "500"), _vrow("2", "7", "250"), _vrow("5", "7", "100"),
            _vrow("3", "9", "400"),                 # lost to 9: not 7's, and 9 didn't hold it
            _vrow("4", "7", "80")]                  # founded today
    [p] = pipeline.detect_penalties(old, rows)
    assert p["player_id"] == "7" and p["villages"] == 3 and p["penalty_pct"] == 50.0


def test_mass_penalties_are_distrusted():
    assert not pipeline._penalties_are_unusual(10, 20)       # a handful is always believed
    assert pipeline._penalties_are_unusual(11, 100)
    assert not pipeline._penalties_are_unusual(11, 1000)     # a ban wave on a big world


# ---------------------------------------------------------------------------
# _aggregate_daily_totals (village -> player rollup for population history)
# ---------------------------------------------------------------------------
def _row(village_id, player_id, population):
    """Minimal 16-element x_world row tuple, matching parse_rows' index map.
    Only village_id (4), player_id (6), and population (10) matter here."""
    r = [None] * 16
    r[4], r[6], r[10] = village_id, player_id, population
    return tuple(r)


def test_aggregate_sums_multiple_villages_per_player():
    rows = [_row("101", "7", "250"), _row("102", "7", "300"), _row("103", "9", "100")]
    totals = pipeline._aggregate_daily_totals(rows)
    assert totals == {"7": 550, "9": 100}


def test_aggregate_skips_unowned_villages():
    rows = [_row("101", "7", "250"), _row("999", None, "40")]
    totals = pipeline._aggregate_daily_totals(rows)
    assert totals == {"7": 250}
    assert None not in totals


def test_aggregate_coerces_population_to_int():
    totals = pipeline._aggregate_daily_totals([_row("101", "7", "250")])
    assert totals["7"] == 250
    assert isinstance(totals["7"], int)


# ---------------------------------------------------------------------------
# domain-scoped stale-world cleanup
# ---------------------------------------------------------------------------
def test_domain_of():
    assert pipeline._domain_of("europe12") == "europe"
    assert pipeline._domain_of("international100") == "international"
    assert pipeline._domain_of("america5") == "america"


def test_unscoped_cleanup_drops_any_missing_code():
    existing = {"europe1", "europe2", "international1"}
    current = {"europe1", "international1"}
    stale = pipeline._compute_stale_codes(existing, current, scoped_domains=None)
    assert stale == {"europe2"}


def test_domain_scoped_run_never_touches_other_domains():
    # An international-only run sees zero europe codes in current_codes —
    # unscoped logic would wrongly nuke every europe world's tables.
    existing = dict.fromkeys({"europe1", "europe2", "international1", "international2"})
    current = {"international1"}  # international2 genuinely ended
    stale = pipeline._compute_stale_codes(existing, current, scoped_domains={"international"})
    assert stale == {"international2"}
    assert "europe1" not in stale
    assert "europe2" not in stale


def test_group_of():
    assert pipeline._group_of("europe12") == "europe"
    assert pipeline._group_of("cz1") == "local"
    assert pipeline._group_of("pt20") == "local"
    # a recorded group wins over the code: RoG international15 is special
    assert pipeline._group_of("international15", "special") == "special"


def test_local_scoped_run_only_touches_national_servers():
    existing = dict.fromkeys({"europe1", "international1", "cz1", "pt20"})
    current = {"cz1"}  # pt20 ended
    stale = pipeline._compute_stale_codes(existing, current, scoped_domains={"local"})
    assert stale == {"pt20"}


def test_regional_scoped_run_never_touches_national_servers():
    existing = dict.fromkeys({"international1", "id30"})
    current = {"international1"}
    stale = pipeline._compute_stale_codes(existing, current, scoped_domains={"international"})
    assert stale == set()


def test_domain_scoped_run_with_no_missing_codes():
    existing = dict.fromkeys({"europe1", "international1"})
    current = {"international1"}
    stale = pipeline._compute_stale_codes(existing, current, scoped_domains={"international"})
    assert stale == set()


def test_regional_run_never_touches_special_worlds_with_regional_codes():
    # RoG international15 isn't in the international run's discovery list,
    # but its recorded group keeps it out of that run's reach.
    existing = {"international1": "international", "international15": "special",
                "international2": None}   # legacy row, no group recorded yet
    stale = pipeline._compute_stale_codes(existing, {"international1"}, {"international"})
    assert stale == {"international2"}


def test_special_run_drops_only_ended_special_worlds():
    existing = {"international1": "international", "international15": "special",
                "europe35": "special"}
    stale = pipeline._compute_stale_codes(existing, {"international15"}, {"special"})
    assert stale == {"europe35"}


def test_is_restart():
    assert pipeline._is_restart(1000, 2000)
    assert not pipeline._is_restart(1000, 1000)
    assert not pipeline._is_restart(None, 2000)   # never recorded: just fill it in
    assert not pipeline._is_restart(1000, None)   # start unknown: leave the world alone


# ---------------------------------------------------------------------------
# reporting
# ---------------------------------------------------------------------------
def test_annotation_escapes_newlines_and_title_separators():
    line = reporting.format_annotation("error", "a: b, c", "50%\nnext")
    assert line == "::error title=a%3A b%2C c::50%25%0Anext"


def test_log_context_prefix():
    reporting.set_log_context(world="int32", step="guard")
    assert reporting.context_prefix() == "[int32/guard] "
    reporting.set_log_context(step=None)
    assert reporting.context_prefix() == "[int32] "
    reporting.set_log_context(world=None)
    assert reporting.context_prefix() == ""


def _run_row(world, status="ok", **kw):
    return {"world": world, "status": status, "rows_kept": 100, "ratio": 0.99,
            "latest_written": 10, "latest_skipped": 90, "latest_pruned": 1,
            "inactive_flagged": 5, "retries": 0, "duration_ms": 12_000, **kw}


def test_problem_worlds_flags_failures_and_missing_records():
    rows = [_run_row("a"), _run_row("b", "aborted"), _run_row("c", "failed")]
    assert reporting.problem_worlds(rows, ["a", "b", "c", "d"]) == (["b", "c"], ["d"])


def test_run_report_orders_problems_first_and_lists_drops():
    rows = [
        _run_row("int1"),
        _run_row("int2", warnings="large prune"),
        _run_row("int32", "aborted", reason="dump is 59% | truncated", failed_step="guard"),
        {"world": "int10", "status": "dropped"},
    ]
    md = reporting.format_run_report(rows, ["int1", "int2", "int32", "int9"],
                                     source="fallback", domains="international",
                                     run_id="42", attempt="1")
    table = [l for l in md.splitlines() if l.startswith("| ") and "World" not in l]
    assert [l.split(" | ")[1] for l in table] == ["int32", "int2", "int1", "int9"]
    assert "at `guard`: dump is 59% \\| truncated" in table[0]   # pipe escaped
    assert "**2/4** worlds synced" in md
    assert "Needs attention: int32, int9" in md
    assert "stale-world cleanup was skipped" in md
    assert "Dropped ended worlds: int10" in md


# ---------------------------------------------------------------------------
# worlds.json merge (region-scoped discovery)
# ---------------------------------------------------------------------------
def _w(name):
    return {"name": name, "url": f"https://{name}/map.sql", "label": name, "speed": 1}


def test_merge_replaces_only_the_scoped_group():
    existing = [_w("asia1"), _w("asia2"), _w("cz1"), _w("europe3")]
    discovered = [_w("asia2"), _w("asia9")]            # asia1 ended, asia9 is new
    merged = discover_worlds.merge_worlds(existing, discovered, {"asia"})
    assert [w["name"] for w in merged] == ["asia2", "asia9", "cz1", "europe3"]


def test_merge_local_group_keeps_regional_worlds():
    existing = [_w("cz1"), _w("pt20"), _w("europe3")]
    merged = discover_worlds.merge_worlds(existing, [_w("it30")], {"local"})
    assert [w["name"] for w in merged] == ["europe3", "it30"]


def test_merge_keeps_special_worlds_with_regional_codes():
    rog = {**_w("international15"), "group": "special"}
    existing = [_w("international1"), rog]
    merged = discover_worlds.merge_worlds(existing, [_w("international2")], {"international"})
    assert [w["name"] for w in merged] == ["international15", "international2"]
    merged = discover_worlds.merge_worlds(existing, [], {"special"})
    assert [w["name"] for w in merged] == ["international1"]


def test_merge_all_groups_is_a_full_replace():
    existing = [_w("asia1"), _w("cz1")]
    merged = discover_worlds.merge_worlds(existing, [_w("europe3")],
                                          discover_worlds.ALLOWED_GROUPS)
    assert [w["name"] for w in merged] == ["europe3"]


# ---------------------------------------------------------------------------
# discovery: every running world, grouped
# ---------------------------------------------------------------------------
def _entry(name, domain, wtype, start=100, end=None, url=None, label=None, **flags):
    return {"name": name, "domain": domain, "start": start, "end": end, "flags": flags,
            "metadata": {"type": wtype, "url": url or f"https://{name}.example/",
                         "name": label or name, "speed": 2}}


def test_group_of_types():
    g = discover_worlds.group_of
    assert g("europe", "normal") == "europe"
    assert g("cz", "LocalServer") == "local"
    assert g("de", "normal") == "local"
    for t in ("RoG", "CW", "TTF", "NYS", "SomethingNew", None):
        assert g("international", t) == "special"


def test_discover_keeps_every_running_world(monkeypatch):
    entries = [
        _entry("europe3", "europe", "normal"),
        _entry("cz1", "cz", "LocalServer"),
        _entry("international15", "international", "RoG", label="International - x1"),
        _entry("international62", "international", "TTF", label="Finals",
               registrationKeyRequired=True),
        _entry("europe35", "europe", "RoG", end=150),          # ended
        _entry("asia9", "asia", "normal", start=10**12),        # not started yet
    ]
    monkeypatch.setattr(discover_worlds, "fetch_metadata", lambda: entries)
    monkeypatch.setattr(discover_worlds.time, "time", lambda: 200)

    worlds = {w["name"]: w for w in discover_worlds.discover()}
    assert sorted(worlds) == ["cz1", "europe3", "international15", "international62"]
    rog = worlds["international15"]
    assert rog["group"] == "special" and rog["type"] == "RoG" and rog["start"] == 100
    assert rog["label"] == "International - x1 (RoG)"
    assert rog["url"] == "https://international15.example/map.sql"
    assert worlds["international62"]["label"] == "Finals (TTF)"
    assert worlds["europe3"]["label"] == "europe3"
    assert worlds["cz1"]["group"] == "local"

    special = discover_worlds.discover({"special"})
    assert [w["name"] for w in special] == ["international15", "international62"]
    with pytest.raises(RuntimeError):   # RoG/TTF on international aren't the international group
        discover_worlds.discover({"international"})
