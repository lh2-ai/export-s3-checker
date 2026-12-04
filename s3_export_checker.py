#!/usr/bin/env python3
"""Check what the exporters put in an S3 path and write one CSV row per tool:
start date, end date (dd/mm/yy), number of files, total size, and the number
of records in the tool's own unit (calls, tickets, messages, repos...).

Give one S3 path (bucket or bucket/folder). Each tool's export is found inside
it by the layout its exporter writes, at any depth:
  frejun    lh2-ai/FreJun-data-exporter   .../raw/calls/<YYYY-MM>/page-NNNN.json      unit: calls
  hubspot   lh2-ai/hubspot-export         .../<RUN_ID>/_state/<step>.json              unit: CRM records
  jira      lh2-ai/jira-exporter          .../<host>/issues/<PROJECT>/<KEY>.json       unit: tickets
  slack     lh2-ai/slack-exporter         .../channels.json + users.json               unit: messages
  razorpay  lh2-ai/razorpay-exporter      .../<key id>/<entity>/<YYYY-MM>.jsonl        unit: records
  github    data847/migration-downloader  .../<run>/manifest.json + archives           unit: repos

Usage:
  python s3_export_checker.py s3://bucket/client-folder
  S3_URI=s3://bucket/client-folder python s3_export_checker.py     # or S3_URI in .env
"""
import csv
import gzip
import io
import json
import logging
import os
import re
import sys
import tarfile
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.config import Config

TOOLS = ("frejun", "hubspot", "jira", "slack", "razorpay", "github")
UNITS = {"frejun": "calls", "hubspot": "CRM records", "jira": "tickets",
         "slack": "messages", "razorpay": "records", "github": "repos", "other": "", "total": ""}
DOWNLOAD_THREADS = 16
LIST_THREADS = 32               # parallel S3 list requests
LIST_PROGRESS_EVERY = 100_000   # log listing progress every this many objects...
LIST_PROGRESS_SECONDS = 60      # ...or at least this often
CSV_COLUMNS = ["tool", "s3_uri", "start_date", "end_date", "files", "total_size",
               "total_bytes", "records", "record_unit", "dates_from", "notes", "checked_at"]

log = logging.getLogger("s3-check")


# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------
def load_dotenv(path):
    """Read KEY=VALUE lines into os.environ (real environment variables win)."""
    p = Path(path)
    if not p.is_file():
        return
    for line in p.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k, v = k.strip(), v.strip()
        if len(v) >= 2 and v[0] == v[-1] and v[0] in "'\"":
            v = v[1:-1]
        os.environ.setdefault(k, v)


def locations(argv):
    """S3 paths to check: the command-line arguments, else S3_URI (comma-separated)."""
    if argv:
        return [a.strip() for a in argv if a.strip()]
    return [u.strip() for u in os.environ.get("S3_URI", "").split(",") if u.strip()]


# ---------------------------------------------------------------------------
# S3
# ---------------------------------------------------------------------------
_ACCESS_POINT_ARN = re.compile(
    r"^(arn:aws[a-z-]*:s3:([a-z0-9-]+):\d{12}:accesspoint[/:][A-Za-z0-9.-]+)(?:/(.*))?$")


def parse_s3_uri(uri):
    """s3://bucket[/prefix] or s3://<access point ARN>[/prefix] -> (bucket, prefix, region)."""
    u = uri.strip()
    if u.lower().startswith("s3://"):
        u = u[5:]
    m = _ACCESS_POINT_ARN.match(u)
    if m:
        return m.group(1), (m.group(3) or "").strip("/"), m.group(2)
    if u.startswith("arn:"):
        raise ValueError(f"not an S3 access point ARN: {uri}")
    bucket, _, prefix = u.partition("/")
    if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", bucket):
        raise ValueError(f"not a valid bucket name: {bucket!r}")
    return bucket, prefix.strip("/"), None


class Obj:
    __slots__ = ("key", "rel", "size", "modified")

    def __init__(self, key, rel, size, modified):
        self.key, self.rel, self.size, self.modified = key, rel, size, modified


class Location:
    """One S3 folder. Object paths are kept relative to it (Obj.rel)."""

    def __init__(self, uri):
        self.uri = uri
        self.bucket, self.prefix, region = parse_s3_uri(uri)
        cfg = Config(retries={"max_attempts": 8, "mode": "adaptive"},
                     max_pool_connections=max(DOWNLOAD_THREADS, LIST_THREADS) + 4)
        endpoint = os.environ.get("S3_ENDPOINT_URL") or None
        kwargs = {"config": cfg, "endpoint_url": endpoint}
        region = region or os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
        if region:
            kwargs["region_name"] = region
        self.s3 = boto3.client("s3", **kwargs)

    def list(self):
        """Every object under the path, sorted by key.

        Listing a big bucket one page (1,000 keys) at a time can take hours, so
        it is split into parts listed in parallel. While fewer parts are waiting
        than there are threads, a folder is listed one level deep
        (Delimiter="/") and its sub-folders become new parts. When a folder has
        more sub-folders than that, neighbouring sub-folders are grouped and each
        group is listed as one key range, so small folders don't cost one
        request each."""
        pfx = f"{self.prefix}/" if self.prefix else ""
        progress = ListProgress()
        out, running = [], set()
        with ThreadPoolExecutor(LIST_THREADS) as pool:
            def submit(prefix, first=None, stop=None):
                split = first is None and len(running) < LIST_THREADS
                running.add(pool.submit(self._list_part, prefix, pfx, progress, split, first, stop))

            submit(pfx)
            while running:
                done, _ = wait(running, return_when=FIRST_COMPLETED)
                for fut in done:
                    running.discard(fut)
                    parent, objs, subs = fut.result()
                    out.extend(objs)
                    groups = max(LIST_THREADS * 2 - len(running), LIST_THREADS)
                    if len(subs) <= groups:
                        for sub in subs:
                            submit(sub)
                        continue
                    size = -(-len(subs) // groups)
                    for i in range(0, len(subs), size):
                        nxt = subs[i + size] if i + size < len(subs) else None
                        submit(parent, subs[i], nxt)
        out.sort(key=lambda o: o.key)
        progress.done(len(out))
        return out

    def _list_part(self, prefix, root, progress, split, first=None, stop=None):
        """List one part of the path. Returns (prefix, objects, sub-folders).

        split: list only the objects directly in prefix and return its
        sub-folders. first/stop: list only the sub-folders of prefix from
        first up to (not including) stop, in full."""
        kwargs = {"Bucket": self.bucket, "Prefix": prefix}
        if split:
            kwargs["Delimiter"] = "/"
        if first:
            kwargs["StartAfter"] = first[:-1]       # sorts just before first
        objs, subs = [], []
        for page in self.s3.get_paginator("list_objects_v2").paginate(**kwargs):
            kept = 0
            for o in page.get("Contents", []):
                key = o["Key"]
                if stop and key >= stop:
                    progress.add(kept)
                    return prefix, objs, subs
                if first and (key < first or "/" not in key[len(prefix):]):
                    continue        # a file directly in prefix: its parent listing has it
                if key.endswith("/") and o["Size"] == 0:
                    continue        # folder placeholder made by the console
                objs.append(Obj(key, key[len(root):], o["Size"], o["LastModified"]))
                kept += 1
            subs.extend(p["Prefix"] for p in page.get("CommonPrefixes", []))
            progress.add(kept)
        return prefix, objs, subs

    def read(self, key):
        return self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()

    def stream(self, key):
        return self.s3.get_object(Bucket=self.bucket, Key=key)["Body"]


class ListProgress:
    """Logs how many objects have been listed, so a long listing shows it is moving."""

    def __init__(self):
        self.count, self.next = 0, LIST_PROGRESS_EVERY
        self.start = self.last = time.monotonic()
        self.lock = threading.Lock()

    def add(self, n):
        with self.lock:
            self.count += n
            now = time.monotonic()
            if self.count < self.next and now - self.last < LIST_PROGRESS_SECONDS:
                return
            self.next = (self.count // LIST_PROGRESS_EVERY + 1) * LIST_PROGRESS_EVERY
            self.last = now
            count, secs = self.count, now - self.start
        log.info("  listed %s objects so far (%s per second, %s)", f"{count:,}",
                 f"{count / max(secs, 0.001):,.0f}", elapsed(secs))

    def done(self, kept):
        log.info("  listing done: %s objects in %s", f"{kept:,}",
                 elapsed(time.monotonic() - self.start))


def elapsed(secs):
    m, s = divmod(int(secs), 60)
    h, m = divmod(m, 60)
    return f"{h}h {m:02d}m" if h else f"{m}m {s:02d}s"


def parallel(fn, items):
    """fn(item) for every item on DOWNLOAD_THREADS threads; results in order."""
    items = list(items)
    if not items:
        return []
    with ThreadPoolExecutor(DOWNLOAD_THREADS) as pool:
        return list(pool.map(fn, items))


def scope(objs, folder, *markers):
    """If the URI points above the tool's own folder (e.g. the bucket root when
    the data is in <bucket>/frejun/), keep only that folder."""
    if any(o.rel.startswith(markers) for o in objs):
        return objs, ""
    inside = [o for o in objs if o.rel.startswith(folder + "/")]
    if inside:
        for o in inside:
            o.rel = o.rel[len(folder) + 1:]
        return inside, folder + "/"
    return objs, ""


# ---------------------------------------------------------------------------
# Dates
# ---------------------------------------------------------------------------
def to_dt(v):
    """Parse an ISO-8601 string, a dd-mm-yyyy string, or epoch seconds/ms.
    Timestamps with an offset are converted to UTC; ones without keep their
    own clock. Returns a naive datetime, or None."""
    if v is None or v == "" or isinstance(v, bool):
        return None
    if isinstance(v, (int, float)) or (isinstance(v, str) and re.fullmatch(r"\d{9,13}(\.\d+)?", v)):
        x = float(v)
        if x > 1e11:            # milliseconds
            x /= 1000
        if x <= 0:
            return None
        return datetime.fromtimestamp(x, timezone.utc).replace(tzinfo=None)
    if not isinstance(v, str):
        return None
    s = v.strip()
    if s.startswith("1970-01-01"):
        return None
    s = re.sub(r"Z$", "+00:00", s)
    s = re.sub(r"([+-]\d{2})(\d{2})$", r"\1:\2", s)            # +0000 -> +00:00
    s = re.sub(r"(\.\d{6})\d+", r"\1", s)                       # >6 fraction digits
    try:
        d = datetime.fromisoformat(s.replace(" ", "T", 1) if re.match(r"\d{4}-\d{2}-\d{2} ", s) else s)
    except ValueError:
        try:
            d = datetime.strptime(v.strip()[:10], "%d-%m-%Y")
        except ValueError:
            return None
    if d.tzinfo:
        d = d.astimezone(timezone.utc).replace(tzinfo=None)
    return d


class Range:
    def __init__(self):
        self.lo = self.hi = None
        self.lock = threading.Lock()

    def add(self, *values):
        for v in values:
            d = v if isinstance(v, datetime) else to_dt(v)
            if d is None:
                continue
            with self.lock:
                if self.lo is None or d < self.lo:
                    self.lo = d
                if self.hi is None or d > self.hi:
                    self.hi = d

    def add_start(self, v):
        d = to_dt(v)
        if d:
            with self.lock:
                if self.lo is None or d < self.lo:
                    self.lo = d

    def add_end(self, v):
        d = to_dt(v)
        if d:
            with self.lock:
                if self.hi is None or d > self.hi:
                    self.hi = d


def ddmmyy(d):
    return d.strftime("%d/%m/%y") if d else ""


def human(n):
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.2f} {unit}"
        n /= 1024


def files_and_bytes(objs):
    return len(objs), sum(o.size for o in objs)


class Result:
    def __init__(self, tool, uri):
        self.tool, self.uri = tool, uri
        self.range = Range()
        self.files = self.bytes = 0
        self.records = None
        self.dates_from = ""
        self.notes = []
        self.error = False

    def row(self, checked_at):
        return {"tool": self.tool, "s3_uri": self.uri,
                "start_date": ddmmyy(self.range.lo), "end_date": ddmmyy(self.range.hi),
                "files": self.files, "total_size": human(self.bytes), "total_bytes": self.bytes,
                "records": "" if self.records is None else self.records,
                "record_unit": UNITS[self.tool], "dates_from": self.dates_from,
                "notes": "; ".join(self.notes), "checked_at": checked_at}


def jload(raw):
    return json.loads(raw.decode("utf-8-sig") if isinstance(raw, bytes) else raw)


# ---------------------------------------------------------------------------
# FreJun: <uri>/frejun/raw/calls/<YYYY-MM>/page-NNNN.json
# ---------------------------------------------------------------------------
def check_frejun(loc, objs, r):
    objs, sub = scope(objs, "frejun", "raw/", "recordings/", "manifests/", "state/")
    r.files, r.bytes = files_and_bytes(objs)
    pages = [o for o in objs if re.fullmatch(r"raw/calls/\d{4}-\d{2}/page-\d+\.json", o.rel)]
    calls = {}
    lock = threading.Lock()

    def one(o):
        data = jload(loc.read(o.key)).get("data") or {}
        found = {}
        for c in data.get("results") or []:
            cid = c.get("call_id") or c.get("id") or json.dumps(c, sort_keys=True)
            found[cid] = c.get("call_start_time")
        with lock:
            calls.update(found)

    parallel(one, pages)
    r.records = len(calls)
    r.range.add(*calls.values())
    r.dates_from = "call_start_time of each call (IST, as FreJun gives it)"
    recs = sum(1 for o in objs if o.rel.startswith("recordings/"))
    r.notes.append(f"{recs} recordings")
    if not pages:
        r.notes.append(f"no call pages under {sub}raw/calls/")


# ---------------------------------------------------------------------------
# HubSpot: <uri>/hubspot/<RUN_ID>/crm/objects/<type>/records/part-NNNNN.jsonl.gz
# Every RUN_ID is a full snapshot, so only the newest run is counted.
# ---------------------------------------------------------------------------
def check_hubspot(loc, objs, r):
    if any(o.rel.startswith(("_state/", "crm/objects/")) or o.rel == "_manifest.json" for o in objs):
        runs = {"": objs}
    else:
        objs, _ = scope(objs, "hubspot", "__none__")
        runs = {}
        for o in objs:
            run, _, rest = o.rel.partition("/")
            if rest:
                runs.setdefault(run, []).append(o)
        runs = {k: v for k, v in runs.items()
                if any(o.rel.endswith("/_manifest.json") or "/_state/" in o.rel or "/crm/" in o.rel for o in v)}
    if not runs:
        r.files, r.bytes = files_and_bytes(objs)
        r.notes.append("no HubSpot run folder (with _state/ or crm/) found")
        return
    latest = max(runs, key=lambda k: (max(o.modified for o in runs[k]), k))
    run_objs = runs[latest]
    r.files, r.bytes = files_and_bytes(run_objs)
    if latest:
        r.notes.append(f"run {latest}")
    if not any(o.rel == f"{latest}/_manifest.json" or o.rel == "_manifest.json" for o in run_objs):
        r.notes.append("run has no _manifest.json yet: still running or stopped early")
    older = [k for k in runs if k != latest]
    if older:
        f, b = files_and_bytes([o for k in older for o in runs[k]])
        r.notes.append(f"{len(older)} older run(s) not counted ({', '.join(sorted(older))}: {f} files, {human(b)})")

    base = f"{latest}/" if latest else ""
    parts = [o for o in run_objs
             if re.fullmatch(re.escape(base) + r"crm/objects/[^/]+/records/part-\d+\.jsonl(\.gz)?", o.rel)]
    count = [0]
    lock = threading.Lock()

    def one(o):
        n = 0
        raw = loc.stream(o.key)
        f = gzip.GzipFile(fileobj=raw) if o.rel.endswith(".gz") else raw
        for line in io.TextIOWrapper(f, encoding="utf-8"):
            if not line.strip():
                continue
            n += 1
            rec = json.loads(line)
            r.range.add(rec.get("createdAt") or (rec.get("properties") or {}).get("createdate")
                        or (rec.get("properties") or {}).get("hs_createdate"))
        with lock:
            count[0] += n

    parallel(one, parts)
    r.records = count[0]
    r.dates_from = "createdAt of every CRM record (contacts, companies, deals, tickets, activities...)"
    if not parts:
        r.notes.append("no crm/objects/*/records/ parts in this run")


# ---------------------------------------------------------------------------
# Jira: <uri>/<site host>/issues.csv (one row per ticket), issues/<P>/<KEY>.json
# ---------------------------------------------------------------------------
def check_jira(loc, objs, r):
    r.files, r.bytes = files_and_bytes(objs)
    csvs = [o for o in objs if o.rel == "issues.csv" or o.rel.endswith("/issues.csv")]
    sites = []
    total = 0
    for o in csvs:
        root = o.rel[:-len("issues.csv")]
        if not any(x.rel.startswith(root + "issues/") for x in objs):
            continue            # an attachment called issues.csv, not the index
        sites.append(root.rstrip("/") or "(root)")
        text = loc.read(o.key).decode("utf-8-sig", errors="replace")
        for row in csv.DictReader(io.StringIO(text)):
            total += 1
            r.range.add(row.get("created"))
    if sites:
        r.records = total
        r.dates_from = "created date of every ticket (issues.csv)"
    else:
        # no index: open every ticket file
        files = [o for o in objs if re.search(r"(^|/)issues/[^/]+/[^/]+\.json$", o.rel)]

        def one(o):
            fields = (jload(loc.read(o.key)).get("issue") or {}).get("fields") or {}
            r.range.add(fields.get("created"))

        parallel(one, files)
        r.records = len(files)
        r.dates_from = "created date of every ticket (ticket files; issues.csv not found)"
        sites = sorted({re.sub(r"/?issues/[^/]+/[^/]+\.json$", "", o.rel) or "(root)" for o in files})
    if not sites:
        r.notes.append("no Jira tickets found")
    elif sites != ["(root)"]:
        r.notes.append(f"sites: {', '.join(sites)}")


# ---------------------------------------------------------------------------
# Slack: <uri>/<channel>/<YYYY-MM-DD>.json, one file per channel per day
# ---------------------------------------------------------------------------
SLACK_NOT_CHANNELS = {"__uploads", "__emoji", "personal", "_index", "_work"}


def check_slack(loc, objs, r):
    r.files, r.bytes = files_and_bytes(objs)
    days = []
    for o in objs:
        parts = o.rel.split("/")
        if (len(parts) >= 2 and re.fullmatch(r"\d{4}-\d{2}-\d{2}\.json", parts[-1])
                and not SLACK_NOT_CHANNELS & set(parts[:-1])):
            days.append(o)
    for o in days:
        r.range.add(o.rel.rsplit("/", 1)[1][:10])
    r.dates_from = "day files <channel>/YYYY-MM-DD.json (UTC days)"
    roots = {o.rel.rsplit("/", 2)[0] if o.rel.count("/") >= 2 else "" for o in days}
    summaries = [o for o in objs
                 if (o.rel.rsplit("/", 1)[0] if "/" in o.rel else "") in roots
                 and o.rel.split("/")[-1] == "summary.json"]
    msgs = 0
    used = False
    for o in summaries:
        try:
            s = jload(loc.read(o.key))
        except ValueError:
            continue
        if isinstance(s, dict) and isinstance(s.get("messages"), int):
            msgs += s["messages"]
            used = True
    if used and len(summaries) == len(roots):
        r.records = msgs
        r.notes.append("message count from summary.json")
    else:
        counts = parallel(lambda o: len(jload(loc.read(o.key)) or []), days)
        r.records = sum(counts)
        r.notes.append("messages counted from the day files")
    chans = {o.rel.rsplit("/", 1)[0] for o in days}
    r.notes.append(f"{len(chans)} conversations")
    if not days:
        r.notes.append("no <channel>/YYYY-MM-DD.json files found")


# ---------------------------------------------------------------------------
# Razorpay: <uri>/<key id>/<entity>/<YYYY-MM>.jsonl or all.jsonl
# ---------------------------------------------------------------------------
def check_razorpay(loc, objs, r):
    r.files, r.bytes = files_and_bytes(objs)
    groups = {}
    for o in objs:
        m = re.fullmatch(r"(?:(.*)/)?([a-z_]+)/(\d{4}-\d{2}|all)\.jsonl", o.rel)
        if m and m.group(2) != "settlement_recon":
            groups.setdefault((m.group(1) or "", m.group(2)), []).append((m.group(3), o))
    accounts = sorted({root for root, _ in groups})

    # dates: oldest month's file and newest month's file of every entity (+ all.jsonl)
    todo = []           # (obj, "lo" | "hi" | "both")
    for files in groups.values():
        months = sorted((m, o) for m, o in files if m != "all")
        if months:
            todo.append((months[0][1], "lo"))
            todo.append((months[-1][1], "hi"))
        todo += [(o, "both") for m, o in files if m == "all"]

    def lines(o):
        for line in io.TextIOWrapper(loc.stream(o.key), encoding="utf-8"):
            if line.strip():
                yield json.loads(line)

    def dates(job):
        o, which = job
        for rec in lines(o):
            v = rec.get("created_at")
            if which in ("lo", "both"):
                r.range.add_start(v)
            if which in ("hi", "both"):
                r.range.add_end(v)

    parallel(dates, todo)
    r.dates_from = "created_at of the records in each entity's oldest and newest month"

    # records: summary.json of every account, else count lines
    total, have = 0, 0
    for root in accounts:
        key = f"{root}/summary.json" if root else "summary.json"
        o = next((x for x in objs if x.rel == key), None)
        if not o:
            continue
        s = jload(loc.read(o.key))
        if isinstance(s.get("records"), dict):
            total += sum(v for v in s["records"].values() if isinstance(v, int))
            have += 1
    if accounts and have == len(accounts):
        r.records = total
        r.notes.append("record count from summary.json")
    else:
        every = [o for files in groups.values() for _, o in files]
        r.records = sum(parallel(lambda o: sum(1 for _ in lines(o)), every))
        r.notes.append("records counted from the .jsonl files")
    if not accounts:
        r.notes.append("no <entity>/YYYY-MM.jsonl files found")
    elif accounts != [""]:
        r.notes.append(f"accounts: {', '.join(a or '(root)' for a in accounts)}")


# ---------------------------------------------------------------------------
# GitHub (migration-downloader): <uri>/migration-downloader/<run>/manifest.json,
# <archive>.tar.gz, extras/<target>/repo-metadata.json
# ---------------------------------------------------------------------------
REPO_FILES = re.compile(r"(^|/)(repositories_\d+\.json|project\.json)$")
CREATED = ("created_at", "created_on", "createdAt")
LATEST = ("pushed_at", "last_activity_at", "updated_on", "updated_at", "updatedAt")


def safe_name(s):
    return re.sub(r"[^A-Za-z0-9._-]", "-", s)


def repo_dates(r, info):
    for item in info if isinstance(info, list) else [info]:
        if not isinstance(item, dict):
            continue
        created = next((item[k] for k in CREATED if item.get(k)), None)
        latest = next((item[k] for k in LATEST if item.get(k)), None)
        r.range.add_start(created)
        r.range.add_end(latest or created)
        if created or latest:
            return True
    return False


def check_github(loc, objs, r):
    objs, _ = scope(objs, "migration-downloader", "__none__")
    r.files, r.bytes = files_and_bytes(objs)
    by_rel = {o.rel: o for o in objs}
    manifests = [o for o in objs if o.rel == "manifest.json" or re.fullmatch(r"[^/]+/manifest\.json", o.rel)]
    repos = {}          # target -> (run dir, archive rel path or None)
    for m in manifests:
        run = m.rel[:-len("manifest.json")]
        try:
            man = jload(loc.read(m.key))
        except ValueError:
            continue
        for a in man.get("archives") or []:
            if a.get("ok") and a.get("path") and a.get("target"):
                repos.setdefault(a["target"], (run, run + Path(a["path"]).name))
    if not manifests:
        for o in objs:
            if o.rel.endswith(".tar.gz") and "/extras/" not in o.rel:
                repos.setdefault(o.rel[:-7].split("/")[-1], ("", o.rel))
    r.records = len(repos)

    def one(item):
        target, (run, archive) = item
        meta = by_rel.get(f"{run}extras/{safe_name(target)}/repo-metadata.json")
        if meta:
            try:
                if repo_dates(r, jload(loc.read(meta.key))):
                    return "metadata"
            except ValueError:
                pass
        a = by_rel.get(archive) if archive else None
        if not a:
            return "none"
        with tarfile.open(fileobj=loc.stream(a.key), mode="r|gz") as tar:
            for member in tar:
                if member.isfile() and REPO_FILES.search(member.name):
                    if repo_dates(r, json.load(tar.extractfile(member))):
                        return "archive"
        return "none"

    how = parallel(one, repos.items())
    r.dates_from = "repo created date (start) and last push (end)"
    if how.count("archive"):
        r.notes.append(f"{how.count('archive')} repos dated from inside the archive")
    if how.count("none"):
        r.notes.append(f"{how.count('none')} repos with no date found")
    r.notes.append(f"{len(manifests)} run(s)")
    if not repos:
        r.notes.append("no repo archives found")


CHECKS = {"frejun": check_frejun, "hubspot": check_hubspot, "jira": check_jira,
          "slack": check_slack, "razorpay": check_razorpay, "github": check_github}


# ---------------------------------------------------------------------------
# Finding each tool's export inside the S3 path
# ---------------------------------------------------------------------------
RAZORPAY_ENTITIES = (
    "payments|orders|refunds|settlements|instant_settlements|transfers|disputes|customers|invoices|"
    "payment_links|items|plans|subscriptions|addons|virtual_accounts|qr_codes|x_contacts|"
    "x_fund_accounts|x_payout_links|x_payouts|x_transactions|settlement_recon")
DETECT = [
    # (tool, regex on the object path; group 1 = the export's root folder)
    ("frejun", re.compile(r"^(.*?)raw/calls/\d{4}-\d{2}/(?:page-\d+|_DONE)\.json$")),
    ("jira", re.compile(r"^(.*?)issues/[A-Z][A-Z0-9_]*/[A-Z][A-Z0-9_]*-\d+\.json$")),
    ("razorpay", re.compile(rf"^((?:.*/)?)(?:{RAZORPAY_ENTITIES})/(?:\d{{4}}-\d{{2}}|all)\.jsonl$")),
]


def detect(objs):
    """{tool: {root: [claimed folder prefixes]}} for every export found.
    Paths are relative to the S3 path given; "" is the S3 path itself."""
    keys = {o.rel for o in objs}
    dirs = set()
    for k in keys:
        i = k.rfind("/")
        while i >= 0 and k[:i + 1] not in dirs:
            dirs.add(k[:i + 1])
            i = k.rfind("/", 0, i)
    found = {t: {} for t in TOOLS}

    def claim(tool, root, *prefixes):
        found[tool].setdefault(root, set()).update(prefixes or (root,))

    for k in keys:
        for tool, rx in DETECT:
            m = rx.match(k)
            if m:
                claim(tool, m.group(1))
        # hubspot: <folder>/<RUN_ID>/_state/<step>.json (written from the first step;
        # _manifest.json only appears when a run ends)
        m = re.match(r"^(.*/)?([^/]+/)_state/[^/]+\.json$", k) or re.match(r"^()()_state/[^/]+\.json$", k)
        if m:
            claim("hubspot", m.group(1) or "", (m.group(1) or "") + m.group(2))
        # slack: channels.json and users.json at the export's top
        if k == "channels.json" or k.endswith("/channels.json"):
            root = k[:-len("channels.json")]
            if root + "users.json" in keys:
                claim("slack", root)
        # migration-downloader: <folder>/<run>/manifest.json next to archives or check-report.json
        m = re.match(r"^(.*/)?([^/]+/)manifest\.json$", k) or re.match(r"^()()manifest\.json$", k)
        if m:
            run = (m.group(1) or "") + m.group(2)
            if run + "check-report.json" in keys or any(
                    x.startswith(run) and x.endswith(".tar.gz") and "/" not in x[len(run):] for x in keys):
                root = m.group(1) or ""
                if root.endswith("migration-downloader/") or not m.group(2):
                    claim("github", root)
                else:
                    claim("github", root, run, root + ".jobs/", root + ".profiler-uploads/")
    return {t: {r: sorted(p) for r, p in roots.items()} for t, roots in found.items() if roots}


def assign(objs, found):
    """Give every object to the tool whose claimed folder is the longest match."""
    claims = sorted(((p, t, r) for t, roots in found.items() for r, ps in roots.items() for p in ps),
                    key=lambda c: -len(c[0]))
    owned, other = {}, []
    for o in objs:
        for p, t, r in claims:
            if o.rel.startswith(p):
                owned.setdefault((t, r), []).append(Obj(o.key, o.rel[len(r):], o.size, o.modified))
                break
        else:
            other.append(o)
    return owned, other


def join_uri(uri, rel):
    return uri.rstrip("/") + "/" + rel if rel else uri


def check_tool(loc, uri, tool, roots, owned):
    total = Result(tool, " | ".join(join_uri(uri, r) for r in roots))
    total.records = None
    for root in roots:
        part = Result(tool, join_uri(uri, root))
        CHECKS[tool](loc, owned.get((tool, root), []), part)
        total.files += part.files
        total.bytes += part.bytes
        if part.records is not None:
            total.records = (total.records or 0) + part.records
        total.range.add(part.range.lo, part.range.hi)
        total.dates_from = part.dates_from
        label = root.rstrip("/").rsplit("/", 1)[-1] if root and len(roots) > 1 else ""
        total.notes += [f"{label}: {n}" if label else n for n in part.notes]
    return total


# ---------------------------------------------------------------------------
def main(argv):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S")
    for noisy in ("botocore", "boto3", "urllib3"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    load_dotenv(".env")
    uris = locations(argv)
    if not uris:
        log.error("no S3 path: set S3_URI=s3://bucket/folder in .env, or pass it as an argument")
        return 2
    now = datetime.now(timezone.utc)
    checked_at = now.strftime("%Y-%m-%d %H:%M UTC")
    out_dir = Path(os.environ.get("OUTPUT_DIR") or ("/out" if Path("/out").is_dir() else "reports"))
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / f"s3-export-check-{now:%Y%m%d-%H%M%S}.csv"

    rows, failed = [], 0

    def add(r):
        row = r.row(checked_at)
        rows.append(row)
        log.info("[%s] %s to %s | %s files | %s | %s %s", r.tool, row["start_date"] or "-",
                 row["end_date"] or "-", f"{row['files']:,}", row["total_size"],
                 f"{row['records']:,}" if row["records"] != "" else "-", row["record_unit"])

    for uri in uris:
        log.info("listing %s", uri)
        try:
            loc = Location(uri)
            objs = loc.list()
        except Exception as e:
            failed += 1
            r = Result("total", uri)
            r.notes.append(f"ERROR {type(e).__name__}: {e}")
            log.error("could not list %s: %s: %s", uri, type(e).__name__, e)
            add(r)
            continue
        found = detect(objs)
        owned, other = assign(objs, found)
        log.info("%d objects; found: %s", len(objs),
                 ", ".join(f"{t} ({len(r)})" for t, r in found.items()) or "nothing")
        for tool in TOOLS:
            if tool not in found:
                r = Result(tool, uri)
                r.notes.append("no export found in this path")
                add(r)
                continue
            try:
                r = check_tool(loc, uri, tool, sorted(found[tool]), owned)
            except Exception as e:      # one bad export must not stop the others
                failed += 1
                r = Result(tool, " | ".join(join_uri(uri, x) for x in sorted(found[tool])))
                r.notes.append(f"ERROR {type(e).__name__}: {e}")
                log.error("[%s] failed: %s: %s", tool, type(e).__name__, e)
            add(r)
        if other:
            r = Result("other", uri)
            r.files, r.bytes = files_and_bytes(other)
            tops = sorted({o.rel.split("/", 1)[0] + ("/" if "/" in o.rel else "") for o in other})
            r.notes.append("files not from any known exporter: " + ", ".join(tops[:15])
                           + (" ..." if len(tops) > 15 else ""))
            add(r)
        r = Result("total", uri)
        r.files, r.bytes = files_and_bytes(objs)
        r.notes.append("everything under this path")
        add(r)

    with out.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=CSV_COLUMNS)
        w.writeheader()
        w.writerows(rows)
    log.info("report written: %s", out)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
