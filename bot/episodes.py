"""
Follow the shows: their new seasons, episodes and dates reach the database
every night (RUN B5.23). One implementation, two callers: the nightly's Step 14
(bot/main.py, a budget of 60 minutes) and the Backfills job `episodes`,
launched by hand (170 minutes), so a show is right the same day.

Why. Until B5.23 three steps of the nightly did this, and most shows were never
reached. Steps 17 and 17b, the only ones that brought the new episodes and
dates of a season we already had, took the first 50 shows of a read with no
order: on 23/12 and on 27/12 nearly the same 50. Step 14 looked only for season
NUMBERS we did not have, and asked the first 5,000 returning shows by id: there
were 11,132, and the other 6,132 were never asked (NCIS, Law & Order: SVU, The
Tonight Show). So a season stored before its premiere kept the episodes it had
that day. Harry Potter (tv/224377) entered in August with "Episode 1" and kept
only that, while HBO had released two and dated all eight; on 27/12 the bot
asked TMDB for it twice and dropped the answer both times. Of the 100 most
popular shows whose latest season began since August, IMDb's public list had
more episodes than we did in 58 of the 81 it could compare.

Who. Every show that can have something new, each once, the most popular first
(SupabaseClient.get_followed_shows):
  - tv, not gone from TMDB (tmdb_missing_at null), with status Returning
    Series, In Production, Planned or Pilot;
  - and an Ended or Canceled show with a season dated in the last 180 days (a
    miniseries ends before we complete it).
All of them, in keyset pages of 1,000 by id, never a slice; a failed page
raises, and the run follows no show. A show with no season stored and no
enriched_at is skipped: the enrichment brings its seasons with their posters,
and it skips a show that already has seasons.

What, per show. ONE request, /tv/{id} (a 404 is quiet and counted in
`missing`). From its answer, the seasons to read, season 0 never:
  - one we do not have;
  - one whose episode_count or air_date is not the one we hold;
  - the season of last_episode_to_air when that date is at most 14 days ago,
    and of next_episode_to_air when it is at most 60 days ahead (names and
    dates move with the same count).
Only those, one request each, /tv/{id}/season/{n}, through TmdbClient._get: not
get_seasons nor get_season_episodes, which turn a failure into an empty list.
Our seasons are read 100 shows at a time (about 120 reads a night, where Step
14 made about 5,000); a season's episodes once, when that season is read.

What is written. Only the episodes that differ, in one upsert_episodes per
season (on (season_id, episode_number), so a row keeps its id). A name or a
runtime TMDB leaves empty never erases ours; the date is TMDB's, a withdrawn one
included. When the show has no runtime and a written episode has one,
update_tv_runtime once.

The traps.
  - media_seasons.episode_count is the mark. It is written LAST, once the
    episodes landed, with the number of episodes in the season's answer, and a
    new season goes in with 0. Otherwise one failed write would freeze that
    season for good: the next run would find the count it expects and never
    read the season again. That holds for the seasons this module writes: the
    enrichment and backfill_seasons (outside B5.23) still write the detail's
    count before the episodes, so a season whose episodes they failed to bring
    is read again here only when its count or date moves or it is on air.
  - A season we have is never sent to upsert_seasons: its payload carries
    poster_url and would empty it. Only name, air_date and episode_count are
    updated, when they differ and TMDB gives them (update_season, by id).
  - A failed read of our seasons is an error for each show of that read (100
    at a time), never "no seasons": that would insert their seasons over the
    ones we have. So one failed read stops the walk at its 25th show (below),
    and the next run starts again.
  - Nothing is deleted: an episode TMDB no longer lists stays. The users'
    watched marks hang from media_episodes and would go with it.

Limits. A time budget, checked before each show, and a stop after 25 failures
in a row (a show whose seasons could not be read, or whose detail, a season or
a write failed), so a database or a TMDB that is not answering is left alone;
both say how many shows are left. A show TMDB answers 404 is no failure, and a
show where nothing moved costs one request (two while it is on air) and no
write. Every line that quotes an exception goes
through redact_query (a TMDB error quotes the api_key). TMDB's 401 ends the
run, as everywhere (TmdbClient._get exits).

Lines. One per season written: the title, the season, the episodes new and
changed. At the end, on its own line,
    [BOT] EPISODES shows=N seasons_read=N new_seasons=N new_episodes=N changed_episodes=N missing=N errors=N left=N
after the nightly's SUMMARY ([EPISODES] by hand). `shows` counts the shows
whose detail was asked, `left` the ones the budget or the stop did not reach.
In the nightly its errors go into the SUMMARY's errors= and a failure never
ends the run; by hand, exit 1 when errors is above 0.

Run via Actions → Backfills → job episodes (by hand), or:
    python -m bot.episodes
Env: TMDB_API_KEY, SUPABASE_URL, SUPABASE_KEY.
"""

import os
import sys
import time
from datetime import date

import requests

from .supabase_client import SupabaseClient
from .tmdb import TmdbClient
from .utils import redact_query

PREFIX = "[EPISODES]"
NIGHTLY_BUDGET_MIN = 60        # the nightly's Step 14
BY_HAND_BUDGET_MIN = 170       # the Backfills job, inside its 180
MAX_FAILURES_IN_A_ROW = 25
SEASON_CHUNK = 100             # shows whose seasons one read brings
LAST_EPISODE_DAYS = 14         # a season whose last episode aired at most this many days ago is read
NEXT_EPISODE_DAYS = 60         # and one whose next episode airs at most this many days ahead
STAT_KEYS = ("shows", "seasons_read", "new_seasons", "new_episodes", "changed_episodes", "missing", "errors",
             "left")


class ShowError(Exception):
    """An answer the run cannot use: that show's or season's line and a count."""


def load_env() -> dict[str, str]:
    required = ["TMDB_API_KEY", "SUPABASE_URL", "SUPABASE_KEY"]
    config: dict[str, str] = {}
    for key in required:
        value = os.environ.get(key)
        if not value:
            print(f"{PREFIX} ERROR: Required environment variable '{key}' is not set.")
            sys.exit(1)
        config[key] = value
    return config


def empty_stats() -> dict:
    return dict.fromkeys(STAT_KEYS, 0)


def episodes_line(prefix: str, stats: dict) -> str:
    """The run's last line: `<prefix> EPISODES shows=N … left=N`."""
    return f"{prefix} EPISODES " + " ".join(f"{key}={stats[key]}" for key in STAT_KEYS)


def _said(exc: BaseException) -> str:
    return redact_query(str(exc)) or type(exc).__name__


def _day(value) -> date | None:
    """A TMDB or database date as a date; None when there is none."""
    if not value:
        return None
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _blank(value) -> bool:
    return value is None or (isinstance(value, str) and not value.strip())


def seasons_to_read(detail: dict, ours: dict, today: date) -> list[int]:
    """The season numbers whose answer this run asks, from the show's detail
    and our seasons (*ours*, by season_number). Season 0 never."""
    listed: dict = {}
    for entry in detail.get("seasons") or []:
        number = entry.get("season_number") if isinstance(entry, dict) else None
        if isinstance(number, int) and number != 0:
            listed[number] = entry
    wanted = set()
    for number, entry in listed.items():
        mine = ours.get(number)
        if (mine is None or entry.get("episode_count") != mine.get("episode_count")
                or _day(entry.get("air_date")) != _day(mine.get("air_date"))):
            wanted.add(number)
    last, upcoming = detail.get("last_episode_to_air"), detail.get("next_episode_to_air")
    if isinstance(last, dict) and last.get("season_number") in listed:
        aired = _day(last.get("air_date"))
        if aired is not None and (today - aired).days <= LAST_EPISODE_DAYS:
            wanted.add(last["season_number"])
    if isinstance(upcoming, dict) and upcoming.get("season_number") in listed:
        airs = _day(upcoming.get("air_date"))
        if airs is not None and (airs - today).days <= NEXT_EPISODE_DAYS:
            wanted.add(upcoming["season_number"])
    return sorted(wanted)


def episode_rows(answer: list[dict], stored: dict) -> tuple[list[dict], int, int]:
    """(the rows to upsert, how many are new, how many changed): only the
    episodes that differ from ours (*stored*, by episode_number). A name or a
    runtime TMDB leaves empty keeps ours; the date is TMDB's, None included."""
    rows: list[dict] = []
    new = changed = 0
    seen: set = set()
    for episode in answer:
        number = episode.get("episode_number")
        if number is None or number in seen:
            continue
        seen.add(number)
        name = None if _blank(episode.get("name")) else episode["name"]
        runtime = episode.get("runtime") or None
        air = episode.get("air_date") or None
        mine = stored.get(number)
        if mine is None:
            rows.append({"episode_number": number, "name": name or "", "runtime": runtime, "air_date": air})
            new += 1
            continue
        row = {"episode_number": number, "name": mine.get("name") if name is None else name,
               "runtime": mine.get("runtime") if runtime is None else runtime, "air_date": air}
        if (row["name"], row["runtime"], row["air_date"]) != (mine.get("name"), mine.get("runtime"),
                                                              mine.get("air_date") or None):
            rows.append(row)
            changed += 1
    return rows, new, changed


def follow_season(db: SupabaseClient, tmdb: TmdbClient, show: dict, number: int, mine: dict | None,
                  stats: dict) -> tuple[list[dict], str | None]:
    """One season asked and written: (the episode rows written, what its line
    says, None when nothing was written). Raises when it cannot be followed;
    nothing after the failing write is written, the mark least of all."""
    answer = tmdb._get(f"/tv/{show['tmdb_id']}/season/{number}")
    episodes = answer.get("episodes") if isinstance(answer, dict) else None
    if not isinstance(episodes, list):
        raise ShowError(f"TMDB's answer for season {number} carries no episodes; nothing written")
    episodes = [e for e in episodes if isinstance(e, dict) and e.get("episode_number") is not None]
    count = len({e["episode_number"] for e in episodes})
    name = None if _blank(answer.get("name")) else answer["name"]
    air = answer.get("air_date") or None
    if mine is None:
        landed = db.upsert_seasons(media_id=show["id"], seasons=[{
            "season_number": number, "name": name or "", "episode_count": 0, "air_date": air,
            "vote_average": answer.get("vote_average")}])
        season_id = next((r["id"] for r in landed if r.get("season_number") == number), None)
        if season_id is None:
            raise ShowError(f"season {number} did not come back from its insert")
        stats["new_seasons"] += 1
        stored: dict = {}
        fields = {"episode_count": count} if count else {}
    else:
        season_id = mine["id"]
        stored = db.get_stored_episodes(season_id)
        fields = {}
        if name is not None and name != mine.get("name"):
            fields["name"] = name
        if air is not None and air != mine.get("air_date"):
            fields["air_date"] = air
        if count != mine.get("episode_count"):
            fields["episode_count"] = count
    rows, new, changed = episode_rows(episodes, stored)
    if rows:
        db.upsert_episodes(season_id=season_id, episodes=rows)
    stats["new_episodes"] += new
    stats["changed_episodes"] += changed
    if fields:
        db.update_season(season_id, fields)        # LAST: episode_count is the mark
    if not (rows or fields or mine is None):
        return rows, None
    said = f"{new} new, {changed} changed"
    if mine is None:
        said += " (a new season)"
    moved = [key for key in ("name", "air_date") if key in fields]
    if moved:
        said += f"; the season's {' and '.join(moved)}"
    return rows, said


def follow_show(db: SupabaseClient, tmdb: TmdbClient, show: dict, stored: list[dict], today: date, stats: dict,
                prefix: str) -> int:
    """One show: its detail asked once, then the seasons that moved. Returns
    how many of its seasons failed; raises when the show cannot be followed."""
    label = f"{prefix} «{show.get('title')}» tv/{show['tmdb_id']}"
    try:
        detail = tmdb._get(f"/tv/{show['tmdb_id']}", quiet_statuses=frozenset({404}))
    except requests.HTTPError as exc:
        response = getattr(exc, "response", None)
        if response is not None and getattr(response, "status_code", None) == 404:
            stats["missing"] += 1
            print(f"{label} — missing: TMDB answered 404; nothing written")
            return 0
        raise
    if not isinstance(detail, dict) or not isinstance(detail.get("seasons"), list):
        raise ShowError("TMDB's answer carries no seasons; nothing written")
    ours = {season["season_number"]: season for season in stored}
    failures, runtime_written = 0, False
    for number in seasons_to_read(detail, ours, today):
        stats["seasons_read"] += 1
        try:
            rows, said = follow_season(db, tmdb, show, number, ours.get(number), stats)
        except Exception as exc:
            failures += 1
            print(f"{label} season {number} — error: {_said(exc)}")
            continue
        runtime_written = runtime_written or any(row.get("runtime") for row in rows)
        if said:
            print(f"{label} season {number} — {said}")
    if runtime_written and not show.get("runtime"):
        db.update_tv_runtime(media_id=show["id"])
    return failures


def follow_shows(db: SupabaseClient, tmdb: TmdbClient, today: date, budget_min: float, clock,
                 prefix: str = "[BOT]") -> dict:
    """The whole walk; returns its counts (STAT_KEYS). Never raises but for
    TMDB's 401 (SystemExit): a failed read of the shows is one line and one
    error, and no show is followed."""
    stats = empty_stats()
    try:
        shows = db.get_followed_shows(today)
    except Exception as exc:
        stats["errors"] += 1
        print(f"{prefix} Episodes: the shows to follow could not be read — {_said(exc)}; none followed.")
        return stats
    print(f"{prefix} Episodes: {len(shows)} show(s) to follow, the most popular first "
          f"(time budget {budget_min} min).")
    started = clock()
    in_a_row = 0
    seasons: dict = {}
    unread: str | None = None
    for index, show in enumerate(shows):
        if clock() - started >= budget_min * 60:
            stats["left"] = len(shows) - index
            print(f"{prefix} Episodes: time budget of {budget_min} min reached; {stats['left']} show(s) left.")
            break
        if index % SEASON_CHUNK == 0:
            chunk = shows[index:index + SEASON_CHUNK]
            try:
                seasons, unread = db.get_show_seasons([s["id"] for s in chunk]), None
            except Exception as exc:
                seasons, unread = {}, _said(exc)
                print(f"{prefix} Episodes: the seasons of {len(chunk)} show(s) could not be read — {unread}; "
                      "they are errors, never shows without seasons.")
        label = f"{prefix} «{show.get('title')}» tv/{show.get('tmdb_id')}"
        if unread is not None:
            failed = 1
            print(f"{label} — error: our seasons could not be read; nothing written")
        else:
            stored = seasons.get(show["id"], [])
            if not stored and show.get("enriched_at") is None:
                continue                            # the enrichment brings its seasons, with their posters
            stats["shows"] += 1
            try:
                failed = follow_show(db, tmdb, show, stored, today, stats, prefix)
            except Exception as exc:
                failed = 1
                print(f"{label} — error: {_said(exc)}")
        stats["errors"] += failed
        in_a_row = in_a_row + 1 if failed else 0
        if in_a_row >= MAX_FAILURES_IN_A_ROW:
            stats["left"] = len(shows) - index - 1
            print(f"{prefix} Episodes: {MAX_FAILURES_IN_A_ROW} failures in a row; stopping with "
                  f"{stats['left']} show(s) left (the database or TMDB is not answering).")
            break
    return stats


def main(today: date | None = None, clock=None) -> None:
    config = load_env()
    db = SupabaseClient(url=config["SUPABASE_URL"], key=config["SUPABASE_KEY"])
    tmdb = TmdbClient(api_key=config["TMDB_API_KEY"])
    stats = follow_shows(db, tmdb, today or date.today(), budget_min=BY_HAND_BUDGET_MIN,
                         clock=clock or time.monotonic, prefix=PREFIX)
    print(episodes_line(PREFIX, stats))
    if stats["errors"] > 0:
        sys.exit(1)


if __name__ == "__main__":
    main()
