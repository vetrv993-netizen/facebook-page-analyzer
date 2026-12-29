#!/usr/bin/env python3
"""Fast anonymous Facebook Page year analyzer.

Usage:
  ./analyze --page YemAware --year 2020 --workers 6

Collects every post the anonymous timeline exposes for that year (month
windows, paginated to exhaustion), then commenters (top-level + replies)
per post in parallel, attempts reactors once (Facebook currently requires
login for reactor lists in anonymous mode), and writes CSV/JSON/Arabic
report outputs. Incremental JSONL + state file make reruns resumable.
No password or session cookies are used.
"""
import argparse
import copy
import csv
import json
import logging
import os
import shutil
import sys
import threading
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
TOOL_DIR = os.path.join(os.path.dirname(HERE), "facebook-gql-scraper-test")
sys.path.insert(0, os.path.join(TOOL_DIR, ".venv/lib/python3.12/site-packages"))
sys.path.insert(0, TOOL_DIR)

import facebook_gql_scraper as fgs  # noqa: E402
from facebook_gql_scraper.facebookGraphql import (  # noqa: E402
    CommentsListComponentsPaginationQueryGraphQL,
    CometUFIReactionsDialogTabContentRefetchQueryGraphQL,
    Depth1CommentsListPaginationQueryGraphQL,
    ProfileCometTimelineFeedRefetchQueryGraphQL,
)
from facebook_gql_scraper.exceptions import (  # noqa: E402
    LoginRequiredError,
    RateLimitExceededError,
)
from collect_yemaware import normalize, parse_timeline_response  # noqa: E402

log = logging.getLogger("analyze")
STATE_LOCK = threading.Lock()
WRITE_LOCK = threading.Lock()


def make_ctx(state_file):
    return fgs.FacebookContext(
        login=False, cookies_file=None, quiet=True, state_file=state_file
    )


class Analyzer:
    def __init__(self, page, year, workers, out_dir, sleep_s, include_replies=True):
        self.page = page
        self.year = year
        self.workers = max(1, workers)
        self.out = out_dir
        self.sleep_s = sleep_s
        self.include_replies = include_replies
        os.makedirs(out_dir, exist_ok=True)
        self.posts_file = os.path.join(out_dir, "posts.jsonl")
        self.comments_file = os.path.join(out_dir, "comments.jsonl")
        self.reactors_file = os.path.join(out_dir, "reactors.jsonl")
        self.state_file = os.path.join(out_dir, "state.json")
        self.state = self._load_json(self.state_file, {
            "page": page, "year": year, "page_id": None,
            "windows": {}, "posts_done_comments": {},
            "reactors_status": None, "errors": [],
        })
        # Shared doc-id cache: seed from the tool dir so discovery is not
        # repeated; each worker gets its own copy to avoid save races.
        self.cache_seed = os.path.join(out_dir, "doc_id_cache.json")
        seed_src = os.path.join(TOOL_DIR, "facebook_state.json")
        if not os.path.exists(self.cache_seed) and os.path.exists(seed_src):
            shutil.copyfile(seed_src, self.cache_seed)
        self._local = threading.local()
        self.rate_limited = threading.Event()

    @staticmethod
    def _load_json(path, default):
        try:
            with open(path, encoding="utf-8") as f:
                return json.load(f)
        except (FileNotFoundError, json.JSONDecodeError):
            return default

    def save_state(self):
        with STATE_LOCK:
            snapshot = copy.deepcopy(self.state)
            tmp = self.state_file + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(snapshot, f, ensure_ascii=False, indent=2)
            os.replace(tmp, self.state_file)

    def _state_set(self, mapping, key, value):
        with STATE_LOCK:
            mapping[key] = value

    def ctx(self):
        if not hasattr(self._local, "ctx"):
            cache = os.path.join(
                self.out, f"doc_id_cache_{threading.get_ident()}.json")
            if os.path.exists(self.cache_seed) and (
                not os.path.exists(cache)
                or os.path.getmtime(self.cache_seed) > os.path.getmtime(cache)
            ):
                shutil.copyfile(self.cache_seed, cache)
            self._local.ctx = make_ctx(cache)
        return self._local.ctx

    def append_jsonl(self, path, rec):
        with WRITE_LOCK:
            with open(path, "a", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
                f.flush()
                os.fsync(f.fileno())

    @staticmethod
    def read_jsonl(path):
        rows = []
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        try:
                            rows.append(json.loads(line))
                        except json.JSONDecodeError:
                            pass
        return rows

    def send_retry(self, fn, what):
        """Limited retries with backoff; rate limit stops the run."""
        last = None
        for attempt in range(3):
            if self.rate_limited.is_set():
                raise RateLimitExceededError("rate limit earlier in run")
            try:
                return fn()
            except RateLimitExceededError:
                self.rate_limited.set()
                raise
            except LoginRequiredError:
                raise
            except Exception as e:  # timeouts / transient
                last = e
                delay = 2 ** attempt * 2
                log.warning("%s attempt %s failed (%s: %s); retry in %ss",
                            what, attempt + 1, type(e).__name__, str(e)[:160], delay)
                time.sleep(delay)
        raise last

    # ---------- phase 1: posts ----------
    def resolve_page(self):
        if self.state.get("page_id"):
            return self.state["page_id"]
        if str(self.page).isdigit():
            pid = str(self.page)
        else:
            ctx = make_ctx(self.cache_seed)
            profile = fgs.Profile.from_username(ctx, username=self.page)
            pid = str(profile.id)
            self.state["page_name"] = profile.display_name
            self.state["followers"] = profile.followers_count
        self.state["page_id"] = pid
        self.save_state()
        log.info("page %s id=%s", self.page, pid)
        return pid

    def fetch_month(self, month):
        window = f"{self.year:04d}-{month:02d}"
        with STATE_LOCK:
            w = self.state["windows"].setdefault(
                window, {"cursor": None, "done": False, "collected": 0, "pages": 0})
        if w["done"]:
            return window, 0
        after = f"{self.year:04d}-{month:02d}-01 00:00:00"
        before = (f"{self.year + 1:04d}-01-01 00:00:00" if month == 12
                  else f"{self.year:04d}-{month + 1:02d}-01 00:00:00")
        ctx = self.ctx()
        gql = ProfileCometTimelineFeedRefetchQueryGraphQL(ctx)
        gql.VARIABLES = dict(gql.VARIABLES, count=10, stream_count=10)
        seen = {str(r["id"]) for r in self.read_jsonl(self.posts_file)}
        new_total = 0
        while not w["done"]:
            resp = self.send_retry(
                lambda: gql.send(userId=self.state["page_id"], cursor=w["cursor"],
                                 afterTime=after, beforeTime=before),
                f"timeline {window}")
            nodes, page_info = parse_timeline_response(resp.text)
            if not nodes and not page_info:
                raise RuntimeError(f"empty/unparsable timeline for {window}")
            for node in nodes:
                rec = normalize(node, window)
                rec["feedback_id"] = (node.get("feedback") or {}).get("id")
                # Keep only posts actually inside the requested year.
                if rec.get("creation_time"):
                    y = datetime.fromtimestamp(
                        rec["creation_time"], timezone.utc).year
                    if y != self.year:
                        continue
                with WRITE_LOCK:
                    if rec["id"] in seen:
                        continue
                    seen.add(rec["id"])
                self.append_jsonl(self.posts_file, rec)
                w["collected"] += 1
                new_total += 1
            w["pages"] += 1
            has_next = bool(page_info.get("has_next_page"))
            w["cursor"] = page_info.get("end_cursor") if has_next else None
            if not has_next or not nodes:
                w["done"] = True
            self.save_state()
            log.info("%s page=%s nodes=%s collected=%s done=%s",
                     window, w["pages"], len(nodes), w["collected"], w["done"])
            if not w["done"]:
                time.sleep(self.sleep_s)
        return window, new_total

    def collect_posts(self):
        months = list(range(12, 0, -1))
        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            futs = {pool.submit(self.fetch_month, m): m for m in months}
            for fut in as_completed(futs):
                try:
                    window, new = fut.result()
                    log.info("month %s finished new=%s", window, new)
                except Exception as e:
                    with STATE_LOCK:
                        self.state["errors"].append({
                        "phase": "posts", "month": futs[fut],
                        "type": type(e).__name__, "message": str(e)[:300],
                        "at": datetime.now(timezone.utc).isoformat()})
                    self.save_state()
                    log.error("month %s failed: %s", futs[fut], e)

    # ---------- phase 2: reactors (attempt once) ----------
    def try_reactors(self, posts):
        if self.state.get("reactors_status"):
            return self.state["reactors_status"]
        target = next((p for p in posts if p.get("feedback_id")), None)
        if not target:
            self.state["reactors_status"] = "no_feedback_id"
            self.save_state()
            return self.state["reactors_status"]
        ctx = self.ctx()
        gql = CometUFIReactionsDialogTabContentRefetchQueryGraphQL(ctx)
        gql.VARIABLES = dict(gql.VARIABLES, count=50)
        try:
            resp = self.send_retry(
                lambda: gql.send(feedbackId=target["feedback_id"]), "reactors")
            parsed = ctx.parse_graphql_response(resp.text)
            items = []
            if parsed and parsed.parsed_data:
                items = getattr(parsed.parsed_data, "reactors", []) or []
            self.state["reactors_status"] = f"available_sample_{len(items)}"
            log.info("reactors available, sample=%s", len(items))
        except LoginRequiredError:
            self.state["reactors_status"] = "login_required_anonymous"
            log.warning("reactors require login in anonymous mode")
        except Exception as e:
            self.state["reactors_status"] = f"error:{type(e).__name__}"
            log.error("reactors attempt failed: %s", e)
        self.save_state()
        return self.state["reactors_status"]

    # ---------- phase 3: comments ----------
    def fetch_comments_for_post(self, post):
        pid = str(post["id"])
        done_map = self.state["posts_done_comments"]
        if done_map.get(pid, {}).get("done"):
            return pid, 0
        if not post.get("feedback_id"):
            self._state_set(done_map, pid,
                            {"done": True, "collected": 0, "note": "no_feedback_id"})
            self.save_state()
            return pid, 0
        ctx = self.ctx()
        gql = CommentsListComponentsPaginationQueryGraphQL(ctx)
        existing = {str(r["id"]) for r in self.read_jsonl(self.comments_file)
                    if str(r.get("post_id")) == pid}
        cursor = done_map.get(pid, {}).get("cursor")
        collected = done_map.get(pid, {}).get("collected", 0)
        new_total = 0
        while True:
            resp = self.send_retry(
                lambda: gql.send(feedbackId=post["feedback_id"],
                                 commentsAfterCursor=cursor),
                f"comments post {pid}")
            parsed = ctx.parse_graphql_response(resp.text)
            if not parsed or not parsed.parsed_data:
                raise RuntimeError(f"unparsable comments for post {pid}")
            page = parsed.parsed_data
            comments = [c.model_dump(exclude_none=True) for c in page.comments]
            for c in comments:
                rec = self._comment_record(c, pid, is_reply=False)
                if rec["id"] not in existing:
                    existing.add(rec["id"])
                    self.append_jsonl(self.comments_file, rec)
                    collected += 1
                    new_total += 1
                if self.include_replies and (c.get("reply_count") or 0) > 0:
                    new_total += self._fetch_replies(ctx, c, pid, existing)
                    collected = len(existing)
            has_next = bool(page.page_info.has_next_page)
            cursor = page.page_info.end_cursor if has_next else None
            self._state_set(done_map, pid,
                            {"done": not has_next, "cursor": cursor,
                             "collected": collected})
            self.save_state()
            if not has_next:
                break
            time.sleep(self.sleep_s)
        log.info("post %s comments collected=%s", pid, collected)
        return pid, new_total

    def _comment_record(self, c, post_id, is_reply):
        author = c.get("author") or {}
        return {
            "id": str(c.get("id")),
            "post_id": str(post_id),
            "is_reply": is_reply,
            "author_id": str(author.get("id")) if author.get("id") else None,
            "author_name": author.get("display_name"),
            "author_username": author.get("username"),
            "author_url": author.get("url"),
            "text": c.get("text"),
            "creation_time": c.get("creation_time"),
            "reaction_count": c.get("reaction_count"),
            "reply_count": c.get("reply_count"),
        }

    def _fetch_replies(self, ctx, comment, post_id, existing):
        gql = Depth1CommentsListPaginationQueryGraphQL(ctx)
        cursor = None
        new = 0
        while True:
            resp = self.send_retry(
                lambda: gql.send(feedbackId=comment.get("feedback_id"),
                                 expansionToken=comment.get("reply_expansion_token"),
                                 repliesAfterCursor=cursor),
                f"replies comment {comment.get('id')}")
            parsed = ctx.parse_graphql_response(resp.text)
            if not parsed or not parsed.parsed_data:
                break
            page = parsed.parsed_data
            for c in getattr(page, "replies", None) or getattr(page, "comments", []):
                rec = self._comment_record(
                    c.model_dump(exclude_none=True), post_id, is_reply=True)
                if rec["id"] not in existing:
                    existing.add(rec["id"])
                    self.append_jsonl(self.comments_file, rec)
                    new += 1
            if not page.page_info.has_next_page:
                break
            cursor = page.page_info.end_cursor
            time.sleep(self.sleep_s)
        return new

    def collect_comments(self, posts):
        todo = [p for p in posts
                if not self.state["posts_done_comments"].get(str(p["id"]), {}).get("done")]
        log.info("comments: %s/%s posts remaining", len(todo), len(posts))
        with ThreadPoolExecutor(max_workers=self.workers) as pool:
            futs = {pool.submit(self.fetch_comments_for_post, p): p["id"]
                    for p in todo}
            for fut in as_completed(futs):
                try:
                    fut.result()
                except Exception as e:
                    with STATE_LOCK:
                        self.state["errors"].append({
                        "phase": "comments", "post_id": futs[fut],
                        "type": type(e).__name__, "message": str(e)[:300],
                        "at": datetime.now(timezone.utc).isoformat()})
                    self.save_state()
                    log.error("comments post %s failed: %s", futs[fut], e)
                    if self.rate_limited.is_set():
                        log.error("rate limited; stopping comment phase")
                        break

    # ---------- outputs ----------
    def write_outputs(self, elapsed):
        posts = [r for r in self.read_jsonl(self.posts_file)
                 if r.get("creation_time") and
                 datetime.fromtimestamp(r["creation_time"], timezone.utc).year == self.year]
        # Dedupe posts by id.
        uniq = {}
        for r in posts:
            uniq.setdefault(str(r["id"]), r)
        posts = sorted(uniq.values(), key=lambda r: r["creation_time"])
        comments = self.read_jsonl(self.comments_file)
        cuniq = {}
        for r in comments:
            cuniq.setdefault(str(r["id"]), r)
        comments = list(cuniq.values())

        people = {}
        for c in comments:
            key = c.get("author_id") or c.get("author_name") or "unknown"
            p = people.setdefault(key, {
                "author_id": c.get("author_id"),
                "name": c.get("author_name"),
                "username": c.get("author_username"),
                "url": c.get("author_url"),
                "comments": 0, "replies": 0, "reactions_given": None,
                "posts_commented": set(),
            })
            p["comments"] += 1
            if c.get("is_reply"):
                p["replies"] += 1
            p["posts_commented"].add(str(c.get("post_id")))
            if not p["name"] and c.get("author_name"):
                p["name"] = c["author_name"]
        ranking = sorted(
            people.values(),
            key=lambda p: (p["comments"], len(p["posts_commented"])),
            reverse=True)
        for p in ranking:
            p["posts_commented_count"] = len(p.pop("posts_commented"))
            p["is_page_itself"] = str(p.get("author_id")) == str(self.state.get("page_id"))
            p["total_engagement_known"] = p["comments"]

        totals = {
            "posts": len(posts),
            "reactions": sum(r.get("reaction_count") or 0 for r in posts),
            "comments_reported": sum(r.get("comments_count") or 0 for r in posts),
            "comments_collected": len(comments),
            "shares": sum(r.get("share_count") or 0 for r in posts),
            "views": sum(r.get("view_count") or 0 for r in posts),
            "people_commenters": len(ranking),
        }
        averages = {
            k: round(totals[k] / len(posts), 2) if posts else 0
            for k in ("reactions", "comments_reported", "shares")
        }
        top_posts = sorted(posts, key=lambda r: r.get("reaction_count") or 0,
                           reverse=True)[:10]
        summary = {
            "page": self.page, "page_id": self.state.get("page_id"),
            "page_name": self.state.get("page_name"),
            "year": self.year, "elapsed_seconds": round(elapsed, 1),
            "workers": self.workers, "totals": totals, "averages": averages,
            "oldest_post": posts[0]["date_utc"] if posts else None,
            "newest_post": posts[-1]["date_utc"] if posts else None,
            "reactors_status": self.state.get("reactors_status"),
            "sharers_names": "unavailable_facebook_does_not_expose",
            "top_posts": [{
                "date_utc": r["date_utc"], "reaction_count": r.get("reaction_count"),
                "comments_count": r.get("comments_count"),
                "share_count": r.get("share_count"),
                "view_count": r.get("view_count"), "url": r.get("url"),
                "text_start": (r.get("text") or "")[:140].replace("\n", " "),
            } for r in top_posts],
            "top_people": ranking[:100],
            "errors": self.state.get("errors", []),
            "completeness_note": (
                "Anonymous timeline is sparse: these are all posts the "
                "anonymous GraphQL timeline exposed for the year, not proof "
                "of every post the page published."),
        }
        with open(os.path.join(self.out, "summary.json"), "w", encoding="utf-8") as f:
            json.dump(summary, f, ensure_ascii=False, indent=2)

        with open(os.path.join(self.out, "people.csv"), "w", newline="",
                  encoding="utf-8-sig") as f:
            w = csv.writer(f)
            w.writerow(["rank", "name", "author_id", "username", "url",
                        "comments", "replies", "posts_commented",
                        "reactions_given", "total_engagement_known",
                        "is_page_itself"])
            for i, p in enumerate(ranking, 1):
                w.writerow([i, p["name"], p["author_id"], p["username"],
                            p["url"], p["comments"], p["replies"],
                            p["posts_commented_count"],
                            "" if p["reactions_given"] is None else p["reactions_given"],
                            p["total_engagement_known"], p["is_page_itself"]])

        with open(os.path.join(self.out, "posts.csv"), "w", newline="",
                  encoding="utf-8-sig") as f:
            w = csv.writer(f)
            w.writerow(["date_utc", "id", "media_type", "reaction_count",
                        "comments_count", "share_count", "view_count", "url",
                        "text_start"])
            for r in posts:
                w.writerow([r["date_utc"], r["id"], r.get("media_type"),
                            r.get("reaction_count"), r.get("comments_count"),
                            r.get("share_count"), r.get("view_count"),
                            r.get("url"),
                            (r.get("text") or "")[:200].replace("\n", " ")])

        lines = [
            f"# تحليل صفحة {self.state.get('page_name') or self.page} — سنة {self.year}",
            "",
            f"- زمن التشغيل: {elapsed:.1f} ثانية، العمال: {self.workers}",
            f"- المنشورات المجمعة من الخط الزمني المجهول: {totals['posts']} "
            f"(من {summary['oldest_post']} إلى {summary['newest_post']})",
            f"- مجموع التفاعلات: {totals['reactions']} (متوسط {averages['reactions']})",
            f"- التعليقات المُبلَّغة: {totals['comments_reported']} "
            f"(متوسط {averages['comments_reported']})، "
            f"والمجمعة بالاسم: {totals['comments_collected']}",
            f"- المشاركات: {totals['shares']} (متوسط {averages['shares']})؛ "
            "أسماء المشاركين غير متاحة، فيسبوك لا يعرضها.",
            f"- المشاهدات المسجلة: {totals['views']}",
            f"- المعلقون المختلفون: {totals['people_commenters']}",
            f"- حالة المتفاعلين بالاسم: {summary['reactors_status']} "
            "(فيسبوك يطلب تسجيل الدخول لقائمة المتفاعلين في الوضع المجهول)",
            "- اكتمال: هذه كل المنشورات التي أتاحها الخط الزمني المجهول للسنة، "
            "وهو متفرق؛ ليست إثباتًا لكل منشور نشرته الصفحة.",
            "",
            "## أقوى المنشورات",
            "",
        ]
        for r in summary["top_posts"]:
            lines.append(
                f"- {r['date_utc'][:10]} | تفاعلات {r['reaction_count']} | "
                f"تعليقات {r['comments_count']} | مشاركات {r['share_count']} | "
                f"{r['text_start']} | {r['url']}")
        lines += ["", "## الأكثر تعليقًا (الأكثر تفاعلًا معروفًا)", ""]
        for i, p in enumerate(ranking[:30], 1):
            tag = " (الصفحة نفسها)" if p.get("is_page_itself") else ""
            lines.append(
                f"{i}. {p['name']}{tag} — تعليقات {p['comments']} "
                f"(منها ردود {p['replies']}) على {p['posts_commented_count']} منشورًا")
        with open(os.path.join(self.out, "report-ar.md"), "w", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
        return summary


def main():
    ap = argparse.ArgumentParser(description="Anonymous Facebook Page year analyzer")
    ap.add_argument("--page", required=True, help="username or numeric page id")
    ap.add_argument("--year", type=int, required=True)
    ap.add_argument("--workers", type=int, default=6)
    ap.add_argument("--sleep", type=float, default=0.5,
                    help="pause between paginated requests per worker")
    ap.add_argument("--out", default=None)
    ap.add_argument("--no-replies", action="store_true")
    args = ap.parse_args()

    out = args.out or os.path.join(HERE, "output", f"{args.page}-{args.year}")
    if not os.path.isabs(out):
        out = os.path.join(HERE, out)
    os.makedirs(out, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[logging.FileHandler(os.path.join(out, "analyze.log"),
                                      encoding="utf-8"),
                  logging.StreamHandler()])
    started = time.time()
    az = Analyzer(args.page, args.year, args.workers, out, args.sleep,
                  include_replies=not args.no_replies)
    az.resolve_page()
    # Warm the doc-id cache sequentially so parallel workers never need
    # to discover operations concurrently.
    warm = make_ctx(az.cache_seed)
    for cls in (ProfileCometTimelineFeedRefetchQueryGraphQL,
                CommentsListComponentsPaginationQueryGraphQL,
                CometUFIReactionsDialogTabContentRefetchQueryGraphQL,
                Depth1CommentsListPaginationQueryGraphQL):
        try:
            warm._resolve_doc_id(cls.OPERATION_NAME, cls.REFERENCE_PAGE_URL)
            log.info("doc_id cached: %s", cls.OPERATION_NAME)
        except Exception as e:
            log.warning("doc_id warmup failed for %s: %s", cls.OPERATION_NAME, e)
    az.collect_posts()
    posts = [r for r in az.read_jsonl(az.posts_file) if r.get("creation_time")]
    # Dedupe for phases.
    posts = list({str(r["id"]): r for r in posts}.values())
    log.info("posts collected: %s", len(posts))
    az.try_reactors(posts)
    az.collect_comments(posts)
    elapsed = time.time() - started
    az.state["elapsed_seconds_total"] = round(
        az.state.get("elapsed_seconds_total", 0) + elapsed, 1)
    az.save_state()
    summary = az.write_outputs(az.state["elapsed_seconds_total"])
    log.info("done in %.1fs totals=%s", elapsed, summary["totals"])
    print(json.dumps({"elapsed_seconds": round(elapsed, 1),
                      "totals": summary["totals"],
                      "reactors_status": summary["reactors_status"],
                      "out": out}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
