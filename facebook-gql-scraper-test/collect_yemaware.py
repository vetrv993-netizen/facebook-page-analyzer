#!/usr/bin/env python3
"""Anonymous, resumable yearly-sample collector for facebook.com/YemAware.

Uses only facebook-gql-scraper's anonymous mode (login=False, no cookies
file). Posts are appended to YemAware-posts.jsonl as soon as a page returns;
YemAware-collect-state.json keeps per-window cursor/done/error state so a
rerun resumes instead of starting over. No password or session is used.
"""
import argparse
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
os.chdir(HERE)
sys.path.insert(0, os.path.join(HERE, ".venv/lib/python3.12/site-packages"))

import facebook_gql_scraper as fgs  # noqa: E402
from facebook_gql_scraper.facebookGraphql import (  # noqa: E402
    ProfileCometTimelineFeedRefetchQueryGraphQL,
)

PAGE_ID = "100072142611942"
JSONL = os.path.join(HERE, "YemAware-posts.jsonl")
STATE = os.path.join(HERE, "YemAware-collect-state.json")
LOG = os.path.join(HERE, "YemAware-collect.log")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
    handlers=[logging.FileHandler(LOG, encoding="utf-8"), logging.StreamHandler()],
)
log = logging.getLogger("collect_yemaware")


def load_state():
    try:
        with open(STATE, encoding="utf-8") as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {"page_id": PAGE_ID, "windows": {}, "errors": []}


def save_state(state):
    tmp = STATE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)
    os.replace(tmp, STATE)


def load_seen():
    seen = set()
    if os.path.exists(JSONL):
        with open(JSONL, encoding="utf-8") as f:
            for line in f:
                try:
                    seen.add(str(json.loads(line)["id"]))
                except Exception:
                    pass
    return seen


def _find(x, key):
    if isinstance(x, dict):
        if key in x and x[key] is not None:
            return x[key]
        for v in x.values():
            r = _find(v, key)
            if r is not None:
                return r
    elif isinstance(x, list):
        for v in x:
            r = _find(v, key)
            if r is not None:
                return r
    return None


def _count(x, key):
    v = _find(x, key)
    if isinstance(v, dict):
        return v.get("count")
    return v


def normalize(node, window):
    """Extract fields from a raw timeline story node.

    The library parser drops text/date/counts for media posts, while the
    raw GraphQL story node contains them, so we read the raw node here.
    """
    ts = node.get("creation_time")
    msg = _find(node, "message")
    text = msg.get("text") if isinstance(msg, dict) else None
    comments = _find(node, "comment_rendering_instance")
    comments_count = None
    if isinstance(comments, dict):
        comments_count = (comments.get("comments") or {}).get("total_count")
    media_typename = None
    attachments = node.get("attachments") or []
    if attachments and isinstance(attachments[0], dict):
        media = _find(attachments[0], "media")
        if isinstance(media, dict):
            media_typename = media.get("__typename")
    url = _find(node, "wwwURL")
    if url:
        url = url.replace("https://web.facebook.com", "https://www.facebook.com")
    return {
        "id": str(node.get("post_id") or node.get("id")),
        "creation_time": ts,
        "date_utc": datetime.fromtimestamp(ts, timezone.utc).isoformat() if ts else None,
        "text": text,
        "url": url,
        "type": node.get("__typename"),
        "media_type": media_typename,
        "reaction_count": _count(node, "reaction_count"),
        "comments_count": comments_count,
        "share_count": _count(node, "share_count"),
        "view_count": _find(node, "play_count") or _count(node, "video_view_count"),
        "window": window,
        "collected_at": datetime.now(timezone.utc).isoformat(),
    }


def parse_timeline_response(text):
    """Return (story_nodes, page_info) from streamed GraphQL JSONL."""
    nodes = []
    page_info = {}
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        data = obj.get("data") or {}
        # Initial chunk: data.node.timeline_list_feed_units.edges[]
        try:
            edges = data["node"]["timeline_list_feed_units"]["edges"]
            for e in edges:
                if isinstance(e, dict) and isinstance(e.get("node"), dict):
                    nodes.append(e["node"])
            continue
        except (KeyError, TypeError):
            pass
        path = obj.get("path") or []
        # Streamed edge chunk: path [..., 'edges', index], data={node,cursor}
        if len(path) >= 2 and path[-2] == "edges" and isinstance(data.get("node"), dict):
            nodes.append(data["node"])
        # Deferred page_info chunk.
        if isinstance(data.get("page_info"), dict):
            page_info = data["page_info"]
    return nodes, page_info


def fetch_window(ctx, gql, window, after, before, target, state, seen, sleep_s, max_pages):
    """Collect up to target posts in one [after, before) window, resumably."""
    w = state["windows"].setdefault(
        window, {"cursor": None, "done": False, "collected": 0, "pages": 0}
    )
    if w["done"] or w["collected"] >= target:
        log.info("window %s already done/collected=%s", window, w["collected"])
        return "done"
    pages_this_run = 0
    while w["collected"] < target and pages_this_run < max_pages:
        log.info(
            "window %s page=%s cursor=%s collected=%s/%s",
            window, w["pages"] + 1, "yes" if w["cursor"] else "no",
            w["collected"], target,
        )
        resp = gql.send(
            userId=PAGE_ID, cursor=w["cursor"], afterTime=after, beforeTime=before
        )
        feeds, page_info = parse_timeline_response(resp.text)
        if not feeds and not page_info:
            raise RuntimeError(f"unparsable/empty timeline response for {window}")
        new = 0
        with open(JSONL, "a", encoding="utf-8") as out:
            for raw in feeds:
                rec = normalize(raw, window)
                if rec["id"] in seen:
                    continue
                seen.add(rec["id"])
                out.write(json.dumps(rec, ensure_ascii=False) + "\n")
                out.flush()
                os.fsync(out.fileno())
                new += 1
                w["collected"] += 1
                if rec["creation_time"]:
                    oldest = state.get("oldest_creation_time")
                    if oldest is None or rec["creation_time"] < oldest:
                        state["oldest_creation_time"] = rec["creation_time"]
        w["pages"] += 1
        pages_this_run += 1
        has_next = bool(page_info.get("has_next_page"))
        w["cursor"] = page_info.get("end_cursor") if has_next else None
        w["last_page_posts"] = len(feeds)
        w["last_new_posts"] = new
        if not has_next or not feeds:
            w["done"] = True
        save_state(state)
        log.info(
            "window %s got=%s new=%s has_next=%s done=%s",
            window, len(feeds), new, has_next, w["done"],
        )
        if w["done"] or w["collected"] >= target:
            break
        time.sleep(sleep_s)
    return "done" if w["done"] else "partial"


def month_windows(year):
    for month in range(12, 0, -1):
        after = f"{year:04d}-{month:02d}-01 00:00:00"
        if month == 12:
            before = f"{year + 1:04d}-01-01 00:00:00"
        else:
            before = f"{year:04d}-{month + 1:02d}-01 00:00:00"
        yield f"{year:04d}-{month:02d}", after, before


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--years", default="2026-2010", help="descending range, e.g. 2026-2015")
    ap.add_argument("--per-month", type=int, default=10)
    ap.add_argument("--sleep", type=float, default=3.0)
    ap.add_argument("--max-pages-per-window", type=int, default=3)
    ap.add_argument("--max-windows", type=int, default=0, help="0 = all")
    ap.add_argument("--empty-years-stop", type=int, default=3,
                    help="stop after this many consecutive years with zero posts")
    args = ap.parse_args()

    y0, y1 = (int(x) for x in args.years.split("-"))
    years = list(range(y0, y1 - 1, -1))
    state = load_state()
    seen = load_seen()
    log.info("start years=%s per_month=%s already_seen=%s", years, args.per_month, len(seen))

    ctx = fgs.FacebookContext(login=False, cookies_file=None, quiet=False)
    gql = ProfileCometTimelineFeedRefetchQueryGraphQL(ctx)
    # Default count=2/stream_count=1 means a request per ~2 posts. Ask for a
    # modest page instead; still one request at a time with sleeps between.
    gql.VARIABLES = dict(gql.VARIABLES, count=max(args.per_month, 10), stream_count=max(args.per_month, 10))

    windows_done = 0
    empty_years = 0
    try:
        for year in years:
            before_count = len(seen)
            for window, after, before in month_windows(year):
                if args.max_windows and windows_done >= args.max_windows:
                    save_state(state)
                    log.info("stopping: max_windows=%s reached", args.max_windows)
                    return 0
                fetch_window(ctx, gql, window, after, before, args.per_month,
                             state, seen, args.sleep, args.max_pages_per_window)
                windows_done += 1
                time.sleep(args.sleep)
            got_year = len(seen) - before_count
            log.info("year %s new_posts_this_run=%s total_seen=%s", year, got_year, len(seen))
            # A year counts empty only if every month window finished done
            # with zero collected overall (not merely zero new this run).
            year_collected = sum(
                state["windows"].get(f"{year:04d}-{m:02d}", {}).get("collected", 0)
                for m in range(1, 13)
            )
            year_all_done = all(
                state["windows"].get(f"{year:04d}-{m:02d}", {}).get("done")
                for m in range(1, 13)
            )
            if year_all_done and year_collected == 0:
                empty_years += 1
                log.info("year %s fully empty (%s consecutive)", year, empty_years)
                if empty_years >= args.empty_years_stop:
                    log.info("stopping: %s consecutive empty years", empty_years)
                    break
            else:
                empty_years = 0
    except Exception as e:
        state["errors"].append({
            "at": datetime.now(timezone.utc).isoformat(),
            "type": type(e).__name__,
            "message": str(e)[:500],
        })
        save_state(state)
        log.exception("collection stopped with error; saved state is resumable")
        return 1
    save_state(state)
    log.info("finished total_seen=%s oldest=%s", len(seen), state.get("oldest_creation_time"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
