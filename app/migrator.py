"""Core migration engine: Immich -> Google Photos, run in a background thread."""

import collections
import json
import os
import sqlite3
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
from google.auth.transport.requests import Request

SCOPES = ["https://www.googleapis.com/auth/photoslibrary.appendonly"]
GP = "https://photoslibrary.googleapis.com/v1"
BATCH = 50
MAX_PHOTO = 200 * 1024**2
MAX_VIDEO = 20 * 1024**3


class QuotaExhausted(Exception):
    pass


class Stopped(Exception):
    pass


class InvalidMediaItem(Exception):
    """Google won't add this item to an album (usually: it already existed in the library, not app-created)."""


class DestinationFatal(Exception):
    """The destination rejects every file (bad login, API disabled, storage full...). Stop the run."""


DEST_NAMES = {"google": "Google Photos", "nextcloud": "Nextcloud", "synology": "Synology Photos"}
FILE_DESTS = ("nextcloud", "synology")       # destinations that store real files (dated folders, skip-existing)


class PartialAdd(Exception):
    """Some photos were added to an album; the rest aren't ready yet (e.g. still indexing) and are retried later."""

    def __init__(self, done_ids, msg):
        super().__init__(msg)
        self.done = set(done_ids)


class GoogleAuthError(DestinationFatal):
    """Google rejected the request for every file (API disabled, revoked sign-in...)."""


def google_auth_message(status, text):
    t = text.lower()
    if "not activated" in t or "service_disabled" in t or "has not been used" in t or "is disabled" in t:
        return ("Photos Library API is not enabled in the Google Cloud project that owns your OAuth client. "
                "Enable it (APIs & Services -> Library), wait a few minutes, then press Start again.")
    if status == 401:
        return "Google rejected the sign-in. Disconnect and reconnect the Google account for this migration."
    return f"Google denied access ({status}). Check the OAuth client and the account's permissions. Details: {text[:200]}"


# ----------------------------------------------------------------------------- state DB
def _taken(a):
    v = (a.get("exifInfo") or {}).get("dateTimeOriginal") or a.get("localDateTime") or a.get("fileCreatedAt")
    return str(v)[:19] if v else None


class State:
    EVENT_CAP = 200_000

    def __init__(self, path):
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.lock = threading.Lock()
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS assets(
                immich_id TEXT PRIMARY KEY, checksum TEXT, filename TEXT,
                gp_id TEXT, status TEXT, error TEXT, updated REAL);
            CREATE INDEX IF NOT EXISTS ix_checksum ON assets(checksum);
            CREATE TABLE IF NOT EXISTS albums(
                immich_id TEXT PRIMARY KEY, title TEXT, gp_id TEXT);
            CREATE TABLE IF NOT EXISTS album_items(
                album_immich_id TEXT, immich_asset_id TEXT, added INTEGER DEFAULT 0,
                PRIMARY KEY(album_immich_id, immich_asset_id));
            CREATE TABLE IF NOT EXISTS runs(
                id INTEGER PRIMARY KEY AUTOINCREMENT, started REAL, finished REAL, scope TEXT, dest TEXT,
                dry INTEGER, outcome TEXT, message TEXT, total INTEGER DEFAULT 0, queued INTEGER DEFAULT 0,
                uploaded INTEGER DEFAULT 0, existing INTEGER DEFAULT 0, dups INTEGER DEFAULT 0,
                skipped INTEGER DEFAULT 0, errors INTEGER DEFAULT 0, bytes INTEGER DEFAULT 0, albums INTEGER DEFAULT 0);
            CREATE TABLE IF NOT EXISTS events(
                id INTEGER PRIMARY KEY AUTOINCREMENT, t REAL, run_id INTEGER, level TEXT, cat TEXT,
                msg TEXT, file TEXT);
            CREATE INDEX IF NOT EXISTS ix_events_run ON events(run_id);
            CREATE TABLE IF NOT EXISTS live_links(
                motion_id TEXT PRIMARY KEY, still_id TEXT, linked INTEGER DEFAULT 0, error TEXT);
        """)
        try:
            self.db.execute("ALTER TABLE runs ADD COLUMN kind TEXT")
        except sqlite3.OperationalError:
            pass
        try:
            self.db.execute("ALTER TABLE runs ADD COLUMN trigger TEXT")
        except sqlite3.OperationalError:
            pass
        for col, typ in (("type", "TEXT"), ("size", "INTEGER"), ("taken", "TEXT"), ("run_id", "INTEGER")):
            try:
                self.db.execute(f"ALTER TABLE assets ADD COLUMN {col} {typ}")
            except sqlite3.OperationalError:
                pass
        self.db.execute("CREATE INDEX IF NOT EXISTS ix_status ON assets(status)")
        self.db.commit()
        self._event_n = 0

    def q(self, sql, *args):
        with self.lock:
            cur = self.db.execute(sql, args)
            self.db.commit()
            return cur.fetchall()

    def qd(self, sql, *args):
        with self.lock:
            cur = self.db.execute(sql, args)
            cols = [c[0] for c in cur.description]
            return [dict(zip(cols, r)) for r in cur.fetchall()]

    # --- assets
    def asset_status(self, iid):
        r = self.q("SELECT status FROM assets WHERE immich_id=?", iid)
        return r[0][0] if r else None

    def done_checksum(self, checksum):
        r = self.q("SELECT gp_id FROM assets WHERE checksum=? AND status IN ('done','existing')", checksum)
        return r[0][0] if r else None

    def mark(self, a, status, gp_id=None, error=None, size=None, run_id=None):
        size = size or (a.get("exifInfo") or {}).get("fileSizeInByte")
        self.q("""INSERT INTO assets(immich_id, checksum, filename, gp_id, status, error, updated, type, size, taken, run_id)
                  VALUES(?,?,?,?,?,?,?,?,?,?,?)
                  ON CONFLICT(immich_id) DO UPDATE SET
                    gp_id=COALESCE(excluded.gp_id, gp_id), status=excluded.status,
                    error=excluded.error, updated=excluded.updated,
                    type=COALESCE(excluded.type, type), size=COALESCE(excluded.size, size),
                    taken=COALESCE(excluded.taken, taken), run_id=COALESCE(excluded.run_id, run_id)""",
               a["id"], a.get("checksum"), a.get("originalFileName"), gp_id, status, error, time.time(),
               a.get("type"), size, _taken(a), run_id)

    def stats(self):
        return dict(self.q("SELECT status, COUNT(*) FROM assets GROUP BY status"))

    def error_ids(self, limit=2000):
        return [r[0] for r in self.q("SELECT immich_id FROM assets WHERE status='error' LIMIT ?", limit)]

    def errors(self, limit=200):
        return [{"id": i, "file": f, "error": e, "status": st} for i, f, e, st in self.q(
            "SELECT immich_id, filename, error, status FROM assets WHERE status IN ('error','skipped','missing') "
            "ORDER BY updated DESC LIMIT ?", limit)]

    # --- events
    def event(self, run_id, level, cat, msg, file=None):
        self.q("INSERT INTO events(t, run_id, level, cat, msg, file) VALUES(?,?,?,?,?,?)",
               time.time(), run_id, level, cat, msg, file)
        self._event_n += 1
        if self._event_n % 2000 == 0:
            self.q("DELETE FROM events WHERE id < (SELECT MAX(id) FROM events) - ?", self.EVENT_CAP)

    def events(self, after=0, before=None, levels=None, q=None, run_id=None, limit=300):
        sql, args = "SELECT id, t, run_id, level, cat, msg, file FROM events WHERE id > ?", [after]
        if before:
            sql += " AND id < ?"
            args.append(before)
        if levels:
            sql += " AND level IN (%s)" % ",".join("?" * len(levels))
            args += levels
        if run_id:
            sql += " AND run_id = ?"
            args.append(run_id)
        if q:
            sql += " AND (msg LIKE ? OR file LIKE ?)"
            args += [f"%{q}%", f"%{q}%"]
        sql += " ORDER BY id DESC LIMIT ?"
        args.append(limit)
        return list(reversed(self.qd(sql, *args)))

    # --- runs
    def run_start(self, scope, dest, dry, kind="full", trigger="manual"):
        with self.lock:
            cur = self.db.execute("INSERT INTO runs(started, scope, dest, dry, outcome, kind, trigger) VALUES(?,?,?,?,?,?,?)",
                                  (time.time(), scope, dest, int(bool(dry)), "running", kind, trigger))
            self.db.commit()
            return cur.lastrowid

    def run_update(self, run_id, **kw):
        if not run_id or not kw:
            return
        cols = ", ".join(f"{k}=?" for k in kw)
        self.q(f"UPDATE runs SET {cols} WHERE id=?", *kw.values(), run_id)

    def runs(self, limit=50):
        return self.qd("SELECT * FROM runs ORDER BY id DESC LIMIT ?", limit)

    def close_stale_runs(self):
        self.q("UPDATE runs SET outcome='interrupted', finished=COALESCE(finished, started) WHERE outcome='running'")

    # --- report
    def report(self):
        by_status = self.qd("SELECT status, COUNT(*) n, COALESCE(SUM(size),0) bytes FROM assets GROUP BY status")
        by_type = self.qd("""SELECT COALESCE(type,'UNKNOWN') type, status, COUNT(*) n, COALESCE(SUM(size),0) bytes
                             FROM assets GROUP BY 1, 2""")
        by_year = self.qd("""SELECT COALESCE(substr(taken,1,4),'?') year, status, COUNT(*) n
                             FROM assets GROUP BY 1, 2 ORDER BY 1""")
        err_rows = self.qd("""SELECT status, COALESCE(error,'') error, COUNT(*) n, GROUP_CONCAT(filename, '|') files
                              FROM assets WHERE status IN ('error','skipped','missing') GROUP BY status, substr(error,1,140)
                              ORDER BY n DESC LIMIT 30""")
        for e in err_rows:
            e["samples"] = (e.pop("files") or "").split("|")[:5]
        largest = self.qd("""SELECT filename, type, size, gp_id dest FROM assets WHERE status='done' AND size IS NOT NULL
                             ORDER BY size DESC LIMIT 10""")
        albums = self.q("SELECT COUNT(*) FROM albums")[0][0]
        album_items = dict(self.q("SELECT added, COUNT(*) FROM album_items GROUP BY added"))
        return {"by_status": by_status, "by_type": by_type, "by_year": by_year, "errors": err_rows,
                "largest": largest, "albums_created": albums,
                "album_items": {"added": album_items.get(1, 0), "pending": album_items.get(0, 0),
                                "rejected": album_items.get(2, 0)},
                "runs": self.runs()}

    def export_rows(self):
        with self.lock:
            cur = self.db.execute("""SELECT filename, type, size, taken, status, gp_id, error, immich_id, updated
                                     FROM assets ORDER BY taken""")
            return cur.fetchall()

    def reset(self):
        for t in ("assets", "albums", "album_items", "events", "runs", "live_links"):
            self.q(f"DELETE FROM {t}")


# ----------------------------------------------------------------------------- Immich
class Immich:
    def __init__(self, url, key, verify=True):
        self.base = url.rstrip("/") + "/api"
        self.s = requests.Session()
        self.s.headers.update({"x-api-key": key, "Accept": "application/json"})
        self.s.verify = verify

    def get(self, path, **params):
        r = self.s.get(self.base + path, params=params, timeout=60)
        r.raise_for_status()
        return r.json()

    def post(self, path, body):
        r = self.s.post(self.base + path, json=body, timeout=120)
        r.raise_for_status()
        return r.json()

    def me(self):
        return self.get("/users/me")

    # --- generic source interface (all sources implement these) ---
    kind = "immich"

    def test(self):
        me = self.me()
        return {"user": me.get("name") or me.get("email")}

    def library(self, include_archived, since=None, log=lambda *a, **k: None):
        return read_library(self, include_archived, log, since=since)

    def stats(self):
        return self.get("/assets/statistics")

    def asset(self, iid):
        return self.get(f"/assets/{iid}")

    def search(self, extra=None):
        page = 1
        while page:
            body = {"page": page, "size": 1000, "withDeleted": False}
            body.update(extra or {})
            res = self.post("/search/metadata", body)["assets"]
            yield from res["items"]
            page = int(res["nextPage"]) if res.get("nextPage") else None

    def albums(self):
        return self.get("/albums")

    def album_assets(self, album_id):
        data = self.get(f"/albums/{album_id}", withoutAssets="false")
        expected = data.get("assetCount")
        if data.get("assets"):
            return data["assets"]
        if not expected:
            return []
        found = []
        for a in self.search({"albumIds": [album_id]}):
            found.append(a)
            # if Immich ignores the album filter it returns the whole library - stop early
            if len(found) > expected * 1.05 + 10:
                raise RuntimeError(f"Album '{data.get('albumName')}' lookup returned more photos than the album "
                                   f"has ({expected}); this Immich version doesn't support album filtering")
        return found

    def download(self, asset_id, dest, stop):
        with self.s.get(f"{self.base}/assets/{asset_id}/original", stream=True, timeout=600) as r:
            r.raise_for_status()
            with open(dest, "wb") as f:
                for chunk in r.iter_content(1024 * 1024):
                    if stop.is_set():
                        raise Stopped()
                    f.write(chunk)


def live_motion_parts(assets, lookup=None):
    """Entries for the hidden video half of Live Photos. File-based sources know the real video file (lookup);
    for Immich a synthetic entry named after the still (IMG_1234.HEIC -> IMG_1234.MOV) is used."""
    out = []
    for a in assets:
        vid = a.get("livePhotoVideoId")
        if not vid:
            continue
        real = lookup(vid) if lookup else None
        if real:
            m = dict(real)
            m["_live_of"] = a["id"]
            m["visibility"] = "hidden"
            out.append(m)
            continue
        stem = os.path.splitext(a.get("originalFileName") or a["id"])[0]
        exif = a.get("exifInfo") or {}
        out.append({"id": vid, "originalFileName": f"{stem}.MOV", "type": "VIDEO", "originalMimeType": "video/quicktime",
                    "localDateTime": a.get("localDateTime"), "fileCreatedAt": a.get("fileCreatedAt"),
                    "exifInfo": {"dateTimeOriginal": exif.get("dateTimeOriginal")}, "checksum": None,
                    "_live_of": a["id"]})
    return out


def wanted(a, include_archived):
    if a.get("isTrashed"):
        return False
    vis = a.get("visibility")
    if vis in ("hidden", "locked") or a.get("isVisible") is False:
        return False
    if (vis == "archive" or a.get("isArchived")) and not include_archived:
        return False
    return True


SCOPE_NAMES = {"all": "Everything (library + albums)", "library": "Library only (photos not in any album)",
               "albums": "Albums only"}


def read_library(immich, include_archived, log=lambda *a, **k: None, since=None):
    assets, seen = [], set()
    base = {"withExif": True}
    if since:
        base["updatedAfter"] = since       # incremental: only items added or changed since the last sync
    queries = [dict(base)]
    if include_archived:
        queries.append({**base, "visibility": "archive"})
    for qx in queries:
        try:
            for a in immich.search(qx):
                if a["id"] not in seen:
                    seen.add(a["id"])
                    assets.append(a)
        except requests.HTTPError as e:
            if qx is queries[0]:
                raise
            log(f"Archived query not supported by this Immich version: {e}", "warn")
    return assets


def count_library(immich):
    """Counts for the UI: library totals, archived, album coverage, per-album sizes."""
    lib = [a for a in immich.library(True) if wanted(a, True)]
    active = [a for a in lib if wanted(a, False)]
    archived = len(lib) - len(active)
    albums, in_album = [], set()
    for al in immich.albums():
        try:
            ids = {a["id"] for a in immich.album_assets(al["id"]) if wanted(a, True)}
        except RuntimeError:
            ids = set()
        in_album |= ids
        albums.append({"id": al["id"], "name": al.get("albumName") or "Untitled", "count": len(ids)})
    active_ids = {a["id"] for a in active}
    lib_ids = {a["id"] for a in lib}
    server = {}
    try:   # Immich's own numbers, to cross-check what we read
        st = immich.stats()
        if st:
            server = {"server_images": st.get("images"), "server_videos": st.get("videos"), "server_total": st.get("total")}
    except Exception:
        pass
    return {**server,
        "library": len(active),
        "photos": sum(1 for a in active if a.get("type") != "VIDEO"),
        "videos": sum(1 for a in active if a.get("type") == "VIDEO"),
        "archived": archived,
        "in_albums": len(in_album),
        "not_in_albums": len(active_ids - in_album),
        "not_in_albums_incl_archived": len(lib_ids - in_album),
        "live": sum(1 for a in active if a.get("livePhotoVideoId")),
        "live_incl_archived": sum(1 for a in lib if a.get("livePhotoVideoId")),
        "albums": sorted(albums, key=lambda a: a["name"].lower()),
    }


# ----------------------------------------------------------------------------- Google
class GPhotos:
    def __init__(self, creds, on_refresh=None):
        self.creds = creds
        self.on_refresh = on_refresh
        self.lock = threading.Lock()

    def _headers(self, extra=None):
        with self.lock:
            if not self.creds.valid:
                self.creds.refresh(Request())
                if self.on_refresh:
                    self.on_refresh(self.creds)
            h = {"Authorization": f"Bearer {self.creds.token}"}
        h.update(extra or {})
        return h

    def _req(self, method, url, extra_headers=None, timeout=600, **kw):
        delay = 5
        for attempt in range(8):
            if "data" in kw and hasattr(kw["data"], "seek"):
                kw["data"].seek(0)
            r = requests.request(method, url, headers=self._headers(extra_headers), timeout=timeout, **kw)
            if r.status_code == 429 or "RESOURCE_EXHAUSTED" in r.text[:2000]:
                if attempt >= 3:
                    raise QuotaExhausted(r.text[:300])
            elif r.status_code < 500:
                if r.status_code in (401, 403):
                    raise GoogleAuthError(google_auth_message(r.status_code, r.text))
                if r.status_code == 400 and "invalid media item id" in r.text.lower():
                    raise InvalidMediaItem(r.text[:300])
                if r.status_code >= 400:
                    raise RuntimeError(f"Google {r.status_code}: {r.text[:300]}")
                return r
            time.sleep(delay)
            delay = min(delay * 2, 300)
        raise RuntimeError(f"Google: gave up after retries ({url})")

    kind = "google"
    max_sizes = (MAX_PHOTO, MAX_VIDEO)

    def upload(self, path, a):
        filename, mime = a["originalFileName"], a.get("originalMimeType")
        with open(path, "rb") as f:
            return self._req("POST", f"{GP}/uploads", data=f, extra_headers={
                "Content-Type": "application/octet-stream",
                "X-Goog-Upload-Content-Type": mime or "application/octet-stream",
                "X-Goog-Upload-Protocol": "raw",
                "X-Goog-Upload-File-Name": filename.encode("ascii", "replace").decode(),
            }).text

    def batch_create(self, items):
        body = {"newMediaItems": [
            {"description": d or "", "simpleMediaItem": {"uploadToken": t, "fileName": n}}
            for t, n, d in items]}
        return self._req("POST", f"{GP}/mediaItems:batchCreate", json=body, timeout=300) \
            .json().get("newMediaItemResults", [])

    def create_album(self, title):
        return self._req("POST", f"{GP}/albums", json={"album": {"title": title[:500]}}, timeout=60).json()["id"]

    def add_to_album(self, album_id, media_ids):
        self._req("POST", f"{GP}/albums/{album_id}:batchAddMediaItems",
                  json={"mediaItemIds": media_ids}, timeout=120)


# ----------------------------------------------------------------------------- engine
def _fmt_size(b):
    b = float(b or 0)
    for u in ("B", "KB", "MB", "GB"):
        if b < 1024:
            return f"{b:.0f} {u}" if u == "B" else f"{b:.1f} {u}"
        b /= 1024
    return f"{b:.1f} TB"


PHASES = ["scanning", "uploading", "albums", "finished"]


class Migrator:
    def __init__(self, data_dir):
        self.state = State(os.path.join(data_dir, "state.db"))
        self.state.close_stale_runs()
        self.stop_event = threading.Event()
        self.thread = None
        self.lock = threading.Lock()
        self.logs = collections.deque(maxlen=300)
        self.rate = collections.deque(maxlen=5000)       # (t, bytes) per completed upload
        self.run_id = None
        self._reset_status("idle")

    # --- status
    def _reset_status(self, phase):
        self.status = {"phase": phase, "stage": "", "total": 0, "queued": 0,
                       "done_run": 0, "existing_run": 0, "dup_run": 0, "skipped_run": 0, "errors_run": 0,
                       "bytes": 0, "workers": {}, "started": None, "finished": None, "message": "",
                       "dry_run": False, "albums_total": 0, "albums_done": 0, "last_error": None,
                       "scope": None, "dest": None, "library": None, "plan": None,
                       "kind": None, "trigger": None, "since": None}
        self.rate.clear()

    def set(self, **kw):
        with self.lock:
            self.status.update(kw)

    def inc(self, key, n=1):
        with self.lock:
            self.status[key] += n

    def stage(self, text):
        self.set(stage=text)

    def log(self, msg, level="info", cat="run", file=None):
        e = {"t": time.time(), "level": level, "cat": cat, "msg": msg, "file": file}
        self.logs.append(e)
        if level == "error":
            self.set(last_error={"t": e["t"], "msg": msg, "file": file})
        try:
            self.state.event(self.run_id, level, cat, msg, file)
        except Exception:
            pass

    def snapshot(self):
        with self.lock:
            s = dict(self.status)
            now = time.time()
            s["workers"] = [{"id": k, **v, "elapsed": now - v["t"]} for k, v in self.status["workers"].items()]
        recent = [(t, b) for t, b in list(self.rate) if now - t <= 60]
        if len(recent) >= 2:
            span = max(now - recent[0][0], 1)
            s["rate_bps"] = sum(b for _, b in recent) / span
            s["rate_ipm"] = len(recent) / span * 60
        elif s["started"] and s["done_run"]:
            span = max(now - s["started"], 1)
            s["rate_bps"], s["rate_ipm"] = s["bytes"] / span, s["done_run"] / span * 60
        else:
            s["rate_bps"] = s["rate_ipm"] = 0
        remaining = max(0, s["queued"] - s["done_run"] - s["existing_run"] - s["errors_run"])
        s["remaining"] = remaining
        s["eta"] = remaining / (s["rate_ipm"] / 60) if s["rate_ipm"] and s["phase"] == "uploading" else None
        s["running"] = self.running
        s["stats"] = self.state.stats()
        s["logs"] = [e for e in list(self.logs) if e["level"] != "debug"][-40:]   # per-file lines live in the Activity log
        s["run_id"] = self.run_id
        s["phases"] = PHASES
        return s

    @property
    def running(self):
        return bool(self.thread and self.thread.is_alive())

    # --- control
    def start(self, immich, gp, opts):
        if self.running:
            raise RuntimeError("A migration is already running")
        self.stop_event.clear()
        self._limits = None if opts.get("dest") in FILE_DESTS else (MAX_PHOTO, MAX_VIDEO)
        self._live_gp = None
        self._organize = bool(opts.get("organize_only")) and opts.get("dest") in FILE_DESTS
        self._src_name = opts.get("source_name") or "Immich"
        self._reset_status("scanning")
        scope = opts.get("scope") or ("albums" if opts.get("albums_only") else "all")
        kind = ("live" if opts.get("live_repair") else "dry" if opts.get("dry_run")
                else "incremental" if opts.get("since") else "full")
        trigger = opts.get("trigger", "manual")
        self.run_id = self.state.run_start(scope, opts.get("dest", "google"), opts.get("dry_run"), kind, trigger)
        self.set(started=time.time(), dry_run=bool(opts.get("dry_run")), scope=scope, dest=opts.get("dest", "google"),
                 kind=kind, trigger=trigger, since=opts.get("since"))
        self.thread = threading.Thread(target=self._run, args=(immich, gp, opts), daemon=True)
        self.thread.start()

    def stop(self):
        self.stop_event.set()
        self.stage("Stopping - finishing files in progress")
        self.log("Stop requested - finishing files already in progress", "warn")

    # --- run
    def _run(self, immich, gp, opts):
        dest_name = DEST_NAMES.get(opts.get("dest"), "Google Photos")
        label = {"dry": "Dry run", "incremental": "Incremental sync", "full": "Migration",
                 "live": "Live Photo fix"}[self.status["kind"]]
        if self.status["trigger"] == "schedule":
            label = "Scheduled " + label[0].lower() + label[1:]
        self.log(f"{label} started → {dest_name}"
                 f"{' (' + gp.label() + ')' if gp is not None and hasattr(gp, 'label') else ''}")
        try:
            if self.status["kind"] == "live":
                self._repair_live(gp)
            else:
                self._scan_and_migrate(immich, gp, opts)
            if self.stop_event.is_set():
                self.set(phase="stopped", message="Stopped. Press Start to resume where it left off.")
            else:
                self.set(phase="finished", message=self.status.get("_live_msg") or (
                    "Dry run complete - nothing was uploaded." if opts.get("dry_run") else "Migration complete."))
        except QuotaExhausted:
            self.set(phase="quota", message="Google daily upload limit reached. Progress is saved - press Start again tomorrow.")
            self.log("Google daily quota reached", "warn")
        except Stopped:
            self.set(phase="stopped", message="Stopped. Press Start to resume where it left off.")
        except DestinationFatal as e:
            self.set(phase="error", message=str(e))
            self.log(f"Stopped: {e}", "error")
        except Exception as e:  # noqa
            self.set(phase="error", message=str(e)[:500])
            self.log(f"Fatal: {e}", "error")
        finally:
            s = self.status
            self.set(finished=time.time(), workers={}, stage="")
            dur = s["finished"] - (s["started"] or s["finished"])
            self.log(f"Run ended ({s['phase']}) after {int(dur // 60)}m {int(dur % 60)}s - uploaded {s['done_run']}, "
                     f"already there {s['existing_run']}, duplicates {s['dup_run']}, skipped {s['skipped_run']}, "
                     f"errors {s['errors_run']}, {_fmt_size(s['bytes'])} sent",
                     "error" if s["phase"] == "error" else "info")
            hook = getattr(self, "on_finish", None)
            if hook:
                try:
                    hook(dict(s))
                except Exception:
                    pass
            self.state.run_update(self.run_id, finished=s["finished"], outcome=s["phase"], message=s["message"],
                                  total=s["total"], queued=s["queued"], uploaded=s["done_run"],
                                  existing=s["existing_run"], dups=s["dup_run"], skipped=s["skipped_run"],
                                  errors=s["errors_run"], bytes=s["bytes"], albums=s["albums_done"])

    def _scan_and_migrate(self, immich, gp, opts):
        include_archived = bool(opts.get("include_archived"))
        scope = self.status["scope"]
        recreate_albums = scope != "library" and opts.get("recreate_albums", True)
        selected = set(opts.get("album_ids") or [])
        dry = bool(opts.get("dry_run"))
        self.log(f"Scope: {SCOPE_NAMES.get(scope, scope)}"
                 f"{' + archived' if include_archived else ''}{' · albums on' if recreate_albums else ' · albums off'}",
                 cat="scan")

        self.stage(f"Reading albums from {self._src_name}")
        all_albums = immich.albums()
        albums = [a for a in all_albums if a["id"] in selected] if selected and scope != "library" else all_albums
        album_assets = {}
        for n, al in enumerate(albums, 1):
            if self.stop_event.is_set():
                raise Stopped()
            self.stage(f"Reading albums from {self._src_name} ({n}/{len(albums)})")
            try:
                items = immich.album_assets(al["id"])
            except RuntimeError as e:
                self.log(str(e), "warn", "scan")
                continue
            for a in items:
                album_assets[a["id"]] = a
                if scope != "library":
                    self.state.q("INSERT OR IGNORE INTO album_items(album_immich_id, immich_asset_id) VALUES(?,?)",
                                 al["id"], a["id"])
        self.log(f"Found {len(albums)} albums with {len(album_assets)} photos/videos", cat="scan")

        library = {}
        if scope == "albums":
            assets = list(album_assets.values())
        else:
            since = opts.get("since")
            if since:
                self.stage(f"Looking for new photos in {self._src_name}")
                self.log(f"Incremental: looking for photos added or changed since {since[:16].replace('T', ' ')} UTC", cat="scan")
            else:
                self.stage(f"Reading library from {self._src_name}")
            assets = immich.library(include_archived, since=since, log=lambda m, lvl="info": self.log(m, lvl, "scan"))
            if since:
                retry = [i for i in self.state.error_ids() if i not in {a["id"] for a in assets}]
                for iid in retry:
                    try:
                        a = immich.asset(iid)
                        if a:
                            assets.append(a)
                    except Exception:
                        pass
                if retry:
                    self.log(f"Retrying {len(retry)} file(s) that failed in earlier runs", cat="scan")
            lib_count = len([a for a in assets if wanted(a, include_archived)])
            if since:
                self.log(f"Found {lib_count} new or changed item(s)", cat="scan")
            try:
                st = immich.stats() or {}
                library = {"immich_images": st.get("images"), "immich_videos": st.get("videos"),
                           "immich_total": st.get("total")}
                read_all = len([a for a in assets if wanted(a, True)])
                if since:
                    pass   # incremental reads only new items - nothing to compare
                elif include_archived and st.get("total") and read_all < st["total"] * 0.99:
                    self.log(f"{self._src_name} reports {st['total']} items but only {read_all} were read - some may be missed",
                             "warn", "scan")
                elif not since and st.get("total") is not None:
                    self.log(f"{self._src_name} reports {st.get('images')} photos and {st.get('videos')} videos", cat="scan")
            except Exception:
                pass
            in_alb = len([a for a in assets if a["id"] in album_assets])
            library.update(read=lib_count, in_albums=in_alb, not_in_albums=lib_count - in_alb)
            self.log(f"Read {lib_count} items from the library ({in_alb} in albums, {lib_count - in_alb} not in any album)",
                     cat="scan")
            if scope == "library":
                assets = [a for a in assets if a["id"] not in album_assets]
            elif recreate_albums:
                have = {a["id"] for a in assets}
                extra = [a for i, a in album_assets.items() if i not in have]
                if since:   # incremental: only album photos that still need handling
                    extra = [a for a in extra if self.state.asset_status(a["id"]) not in ("done", "dup", "skipped", "existing")]
                if extra:
                    self.log(f"Including {len(extra)} photos shared into your albums by other users", cat="scan")
                assets += extra
        assets = [a for a in assets if wanted(a, include_archived)]
        if opts.get("live_photos") and self.status["dest"] in FILE_DESTS:
            have = {a["id"] for a in assets}
            lookup = immich.asset if getattr(immich, "kind", "immich") != "immich" else None
            motion = [m for m in live_motion_parts(assets, lookup) if m["id"] not in have]
            if motion:
                self.log(f"Including the video part of {len(motion)} Live Photos (saved next to each photo"
                         + (" and linked so Nextcloud shows them as Live Photos)" if self.status["dest"] == "nextcloud" else ")"),
                         cat="scan")
                after = collections.defaultdict(list)       # queue each video right after its photo,
                for m in motion:                             # so pairs finish (and get tagged) as the run goes
                    after[m["_live_of"]].append(m)
                assets = [x for a in assets for x in [a] + after.pop(a["id"], [])] + [m for ms in after.values() for m in ms]
            for m in motion:
                self.state.q("INSERT OR IGNORE INTO live_links(motion_id, still_id) VALUES(?,?)", m["id"], m["_live_of"])
        elif opts.get("google_live") and self.status["dest"] == "google":
            stills = [a for a in assets if a.get("livePhotoVideoId")]
            limit = int(opts.get("test_limit") or 0)
            if limit:
                stills = [a for a in stills if self.state.asset_status(a["id"]) not in ("done", "dup", "skipped", "existing")][:limit]
                assets = list(stills)
                self.log(f"Live Photo TEST: only {len(stills)} Live Photo(s) will be uploaded in this run", "warn", "live")
            motion_by = {m["_live_of"]: m for m in live_motion_parts(stills)}
            for a in stills:
                a["_pair_motion"] = motion_by.get(a["id"])
            self.log(f"Experimental: the photo and video of {len(stills)} Live Photo(s) are sent to Google together in "
                     f"the same request - check Google Photos for the LIVE badge", "warn", "live")
        elif opts.get("live_photos"):
            self.log("Live Photo videos aren't uploaded to Google Photos - it can't pair them", cat="scan")
        uniq, seen_ids = [], set()
        for a in assets:                       # one entry per asset, so the progress bar matches the outcome counts
            if a["id"] not in seen_ids:
                seen_ids.add(a["id"])
                uniq.append(a)
        if len(uniq) != len(assets):
            self.log(f"{len(assets) - len(uniq)} items were listed twice (e.g. two photos sharing one Live Photo "
                     f"video) - each is copied once", cat="scan")
            assets = uniq
        photos = sum(1 for a in assets if a.get("type") != "VIDEO")
        self.set(total=len(assets), library=library)
        self.log(f"{len(assets)} items in scope ({photos} photos, {len(assets) - photos} videos)", cat="scan")
        if not recreate_albums:
            albums = []
        if self._organize and albums and not dry:
            ids = [al["id"] for al in albums]
            self.state.q("UPDATE album_items SET added=0 WHERE added=1 AND album_immich_id IN (%s)" % ",".join("?" * len(ids)), *ids)
            self.log(f"Build albums: every photo in the {len(ids)} selected albums will be (re)added - photos "
                     f"already in an album are left as they are", cat="album")

        interrupted = None
        self._live_gp = gp if (not dry and gp is not None and hasattr(gp, "link_live") and opts.get("live_photos")) else None
        try:
            self._migrate_assets(immich, gp, assets, dry)
        except (Stopped, QuotaExhausted) as e:
            interrupted = e
        if not dry and gp is not None and hasattr(gp, "link_live") and opts.get("live_photos"):
            self._link_live_photos(gp)
        if recreate_albums and not (dry and interrupted):
            if interrupted:
                self.log("Adding photos uploaded so far to their albums", cat="album")
            try:
                self._migrate_albums(gp, albums, dry, honor_stop=not interrupted)
            except (QuotaExhausted, Stopped):
                if not interrupted:
                    raise
        if interrupted:
            raise interrupted

    def _migrate_assets(self, immich, gp, assets, dry):
        self.stage("Comparing with previous runs")
        todo, later_dups, queued_sums = [], [], set()
        already = dups = skipped = 0
        planned_bytes = 0
        for a in assets:
            st = self.state.asset_status(a["id"])
            if st in ("done", "dup", "skipped", "existing"):
                already += 1
                continue
            dup_of = a.get("checksum") and self.state.done_checksum(a["checksum"])
            if dup_of:
                self.state.mark(a, "dup", gp_id=dup_of, run_id=self.run_id)
                self.inc("dup_run")
                dups += 1
                continue
            if a.get("checksum") in queued_sums:
                later_dups.append(a)
                continue
            if a.get("checksum"):
                queued_sums.add(a["checksum"])
            size = (a.get("exifInfo") or {}).get("fileSizeInByte") or 0
            limits = self._limits
            limit = (limits[1] if a.get("type") == "VIDEO" else limits[0]) if limits else None
            if limit and size > limit:
                err = f"Too large for Google Photos ({_fmt_size(size)})"
                self.state.mark(a, "skipped", error=err, run_id=self.run_id)
                self.inc("skipped_run")
                self.log(f"Skipped {a.get('originalFileName')}: {err}", "warn", "upload", a.get("originalFileName"))
                skipped += 1
                continue
            planned_bytes += size
            todo.append(a)

        plan = {"in_scope": len(assets), "todo": len(todo), "done_before": already, "dups": dups + len(later_dups),
                "skipped": skipped, "bytes": planned_bytes, "existing": 0, "existing_bytes": 0, "unchecked": 0,
                "checked_dest": False, "dest": self.status["dest"]}
        self.set(queued=len(todo), plan=plan, phase="dry-run" if dry else "uploading")

        if self._organize:
            return self._organize_existing(gp, todo, plan, dry)

        if dry:
            existing_fn = getattr(gp, "existing", None) if gp is not None else None
            if existing_fn and todo:
                ex = ex_bytes = unchecked = 0
                for i, a in enumerate(todo, 1):
                    if self.stop_event.is_set():
                        raise Stopped()
                    if i == 1 or i % 100 == 0:
                        self.stage(f"Checking {DEST_NAMES[self.status['dest']]} for files already there ({i:,}/{len(todo):,})")
                    size = (a.get("exifInfo") or {}).get("fileSizeInByte")
                    if not size:
                        unchecked += 1
                        continue
                    try:
                        found = existing_fn(a)
                    except DestinationFatal:
                        raise
                    except Exception as e:  # noqa
                        self.log(f"Couldn't check {a.get('originalFileName')}: {e}", "warn", "scan")
                        unchecked += 1
                        continue
                    if found:
                        ex += 1
                        ex_bytes += size
                        self.log(f"Already on {DEST_NAMES[self.status['dest']]}: {found}", "debug", "scan", a.get("originalFileName"))
                plan.update(existing=ex, existing_bytes=ex_bytes, unchecked=unchecked, checked_dest=True,
                            todo=len(todo) - ex, bytes=planned_bytes - ex_bytes)
                self.set(plan=plan)
                self.log(f"Dry run: {ex:,} already on {DEST_NAMES[self.status['dest']]} ({_fmt_size(ex_bytes)}) - "
                         f"{len(todo) - ex:,} would be uploaded ({_fmt_size(planned_bytes - ex_bytes)})"
                         + (f"; {unchecked:,} couldn't be checked in advance (no size in Immich)" if unchecked else ""),
                         cat="scan")
            elif self.status["dest"] == "google":
                self.log("Google Photos doesn't let apps see photos they didn't upload, so existing photos "
                         "can't be checked in a dry run", "info", "scan")
        self.log(f"Plan: {plan['todo']:,} to upload ({_fmt_size(plan['bytes'])}), {already:,} done in earlier runs, "
                 + (f"{plan['existing']:,} already on {DEST_NAMES[self.status['dest']]}, " if plan["checked_dest"] else "")
                 + f"{plan['dups']:,} duplicates, {skipped:,} too large", cat="scan")
        if dry or not todo:
            self.stage("")
            return
        self.stage("Uploading")

        lim = getattr(gp, "limiter", None)
        if lim is not None:
            lim.limit = lim.max = max(1, min(int(self._opt_workers), 16))
            lim.on_change = lambda msg, lvl: self.log(msg, lvl, "upload")
        tmpdir = tempfile.mkdtemp(prefix="immich_mig_")
        pending = []
        dest_word = DEST_NAMES.get(self.status["dest"], "Google Photos")

        def flush():
            cut = BATCH
            if len(pending) > cut and pending[cut - 1][1].get("_pair_motion"):
                cut -= 1                       # keep a Live Photo's photo + video in the same request
            batch, pending[:] = pending[:cut], pending[cut:]
            if not batch:
                return
            uploads = [(t, a, sz) for t, a, sz in batch if not getattr(t, "existing", False)]
            for t, a, sz in batch:
                if getattr(t, "existing", False):
                    self.state.mark(a, "existing", gp_id=str(t), size=sz, run_id=self.run_id)
                    self.inc("existing_run")
                    self._live_now(a)
                    self.log(f"Already in {dest_word}: {a['originalFileName']}", "debug", "upload", a["originalFileName"])
            if not uploads:
                return
            results = gp.batch_create([(t, a["originalFileName"], a.get("_desc")) for t, a, _ in uploads])
            by_token = {r.get("uploadToken"): r for r in results}
            for t, a, _ in uploads:
                pm = a.get("_pair_motion")
                if not pm:
                    continue
                mt = next((t2 for t2, a2, _ in uploads if a2 is pm), None)
                rs, rm = by_token.get(t, {}), by_token.get(mt, {})
                desc = lambda r: (f"media item …{r['mediaItem']['id'][-8:]} ({r['mediaItem'].get('mimeType', '?')})"
                                  if r.get("mediaItem") else f"not created: {json.dumps(r.get('status', {}))[:120]}")
                same = rs.get("mediaItem") and rm.get("mediaItem") and rs["mediaItem"]["id"] == rm["mediaItem"]["id"]
                self.log(f"Live Photo {a['originalFileName']}: photo → {desc(rs)}; video {pm['originalFileName']} → {desc(rm)}"
                         + (" - Google merged them into one item" if same else ""), "info", "live", a["originalFileName"])
            for token, a, sz in uploads:
                r = by_token.get(token, {})
                if r.get("mediaItem"):
                    gid = r["mediaItem"]["id"]
                    self.state.mark(a, "done", gp_id=gid, size=sz, run_id=self.run_id)
                    self.inc("done_run")
                    self._live_now(a)
                    where = f" → {gid}" if self.status["dest"] in FILE_DESTS else ""
                    self.log(f"Uploaded {a['originalFileName']} ({_fmt_size(sz)}){where}", "debug", "upload",
                             a["originalFileName"])
                else:
                    err = json.dumps(r.get("status", {}))[:300]
                    self.state.mark(a, "error", error=err, run_id=self.run_id)
                    self.inc("errors_run")
                    self.log(f"Create failed for {a['originalFileName']}: {err}", "error", "upload", a["originalFileName"])

        def wset(**kw):
            with self.lock:
                w = self.status["workers"].get(threading.get_ident())
                if w:
                    w.update(kw)

        def work(a):
            if self.stop_event.is_set():
                raise Stopped()
            name = a["originalFileName"]
            key = threading.get_ident()
            with self.lock:
                self.status["workers"][key] = {"file": name, "stage": "Checking", "type": a.get("type"),
                                               "size": (a.get("exifInfo") or {}).get("fileSizeInByte"), "t": time.time()}
            path = os.path.join(tmpdir, a["id"])
            try:
                existing = getattr(gp, "existing", None)
                found = existing(a) if existing else None
                if found:
                    return ExistingToken(found), (a.get("exifInfo") or {}).get("fileSizeInByte")
                wset(stage=f"Downloading from {self._src_name}")
                immich.download(a["id"], path, self.stop_event)
                size = os.path.getsize(path)
                wset(stage=f"Uploading to {dest_word}", size=size)
                token = gp.upload(path, a)
                if not getattr(token, "existing", False):
                    self.inc("bytes", size)
                    self.rate.append((time.time(), size))
                a["_desc"] = ((a.get("exifInfo") or {}).get("description") or "")[:1000]
                pm = a.get("_pair_motion")
                if pm and not getattr(token, "existing", False):
                    mpath = path + ".motion"
                    try:
                        wset(stage="Downloading Live Photo video", file=f"{name} + {pm['originalFileName']}")
                        immich.download(pm["id"], mpath, self.stop_event)
                        msize = os.path.getsize(mpath)
                        wset(stage=f"Uploading Live Photo video to {dest_word}")
                        mtoken = gp.upload(mpath, pm)
                        self.inc("bytes", msize)
                        self.rate.append((time.time(), msize))
                    finally:
                        if os.path.exists(mpath):
                            os.remove(mpath)
                    return [(token, a, size), (mtoken, pm, msize)]
                return token, size
            finally:
                with self.lock:
                    self.status["workers"].pop(key, None)
                if os.path.exists(path):
                    os.remove(path)

        quota_hit, auth_err = False, None
        workers = max(1, min(int(self._opt_workers), 16))
        with ThreadPoolExecutor(max_workers=workers) as ex:
            it = iter(todo)
            futures = {}
            for a in it:
                futures[ex.submit(work, a)] = a
                if len(futures) >= workers * 2:
                    break
            while futures:
                fut = next(as_completed(futures))
                a = futures.pop(fut)
                try:
                    res = fut.result()
                    if isinstance(res, list):
                        pending.extend(res)
                    else:
                        token, size = res
                        pending.append((token, a, size))
                except Stopped:
                    pass
                except QuotaExhausted:
                    quota_hit = True
                    self.stop_event.set()
                except DestinationFatal as e:
                    auth_err = auth_err or e
                    self.stop_event.set()
                except Exception as e:  # noqa
                    self.state.mark(a, "error", error=str(e)[:300], run_id=self.run_id)
                    self.inc("errors_run")
                    self.log(f"Upload failed for {a['originalFileName']}: {e}", "error", "upload", a["originalFileName"])
                if len(pending) >= BATCH:
                    try:
                        flush()
                    except QuotaExhausted:
                        quota_hit = True
                        self.stop_event.set()
                    except DestinationFatal as e:
                        auth_err = auth_err or e
                        self.stop_event.set()
                        pending.clear()
                if not self.stop_event.is_set():
                    nxt = next(it, None)
                    if nxt is not None:
                        futures[ex.submit(work, nxt)] = nxt
        while pending and not auth_err:
            try:
                flush()
            except QuotaExhausted:
                quota_hit = True
                break
            except DestinationFatal as e:
                auth_err = e
                break
        try:
            os.rmdir(tmpdir)
        except OSError:
            pass
        for a in later_dups:
            gid = self.state.done_checksum(a["checksum"])
            if gid:
                self.state.mark(a, "dup", gp_id=gid, run_id=self.run_id)
                self.inc("dup_run")
        if auth_err:
            raise auth_err
        if quota_hit:
            raise QuotaExhausted("daily quota")

    _opt_workers = 4
    _organize = False
    _src_name = "Immich"

    def _organize_existing(self, gp, todo, plan, dry):
        """Albums from files already on the destination: match, record, never upload."""
        if gp is None or not hasattr(gp, "build_index"):
            raise DestinationFatal("Organizing existing files needs a connected Nextcloud or Synology destination")
        dn = DEST_NAMES[self.status["dest"]]
        self.stage(f"Indexing files on {dn}")
        idx = gp.build_index(lambda f, c: self.stage(f"Indexing files on {dn} ({f:,} folders, {c:,} files)"))
        self.log(f"Indexed {idx.count:,} files in {idx.folders:,} folders under /{gp.folder}", cat="scan")
        self.stage(f"Matching album photos to files on {dn}")
        matched = missing = by_size = 0
        for a in todo:
            path, how = idx.match(a)
            name = a.get("originalFileName")
            if path:
                matched += 1
                by_size += how == "size"
                if not dry:
                    self.state.mark(a, "existing", gp_id=path, run_id=self.run_id)
                    self.inc("existing_run")
                self.log(f"Found {name} at {path}" + (" (matched by size)" if how == "size" else ""), "debug", "scan", name)
            else:
                missing += 1
                if not dry:
                    self.state.mark(a, "missing", error=f"Not found on {dn} - no file with the same name and size",
                                    run_id=self.run_id)
                self.log(f"Not found on {dn}: {name}", "debug", "scan", name)
        plan.update(existing=matched, missing=missing, todo=0, bytes=0, checked_dest=True, organize=True)
        self.set(plan=plan)
        self.log(f"Matched {matched:,} album photos to existing files"
                 + (f" ({by_size:,} by size because the name differs)" if by_size else "")
                 + (f"; {missing:,} not found on {dn} - they won't be uploaded" if missing else ""),
                 "warn" if missing else "info", "scan")
        self.stage("")
    _limits = (MAX_PHOTO, MAX_VIDEO)

    def _add_safely(self, gp, album_id, chunk):
        """Add (immich_id, gp_id) pairs; on 'invalid media item id' bisect to isolate the bad ones."""
        try:
            gp.add_to_album(album_id, [g for _, g in chunk])
            return chunk, []
        except PartialAdd as e:
            self.log(str(e), "warn", "album")
            return [(i, g) for i, g in chunk if g in e.done], []     # the rest stay pending for the next run
        except InvalidMediaItem:
            if len(chunk) == 1:
                return [], chunk
            mid = len(chunk) // 2
            ok1, bad1 = self._add_safely(gp, album_id, chunk[:mid])
            ok2, bad2 = self._add_safely(gp, album_id, chunk[mid:])
            return ok1 + ok2, bad1 + bad2

    def _repair_live(self, gp):
        """Scan Nextcloud for photo + video pairs with the same name and tag them as Live Photos,
        the same nc:metadata-files-live-photo link the Nextcloud iOS app sets. Works for files copied
        by any earlier run, by older versions of this app, or by something else entirely."""
        if not hasattr(gp, "scan_live_pairs"):
            raise DestinationFatal("Fixing Live Photos only works when the destination is Nextcloud")
        self.set(phase="scanning")
        self.stage("Looking for Live Photos in Nextcloud")
        self.log(f"Looking for photo + video pairs with the same name in {gp.label()}", cat="live")
        pairs, st = gp.scan_live_pairs(
            progress=lambda f, n: self.stage(f"Looking for Live Photos - {f:,} folders, {n:,} found"),
            stop=self.stop_event)
        if self.stop_event.is_set():
            raise Stopped()
        self.log(f"Checked {st['folders']:,} folders: {len(pairs):,} Live Photo pairs", cat="live")
        self.set(phase="uploading", live_total=len(pairs))
        fixed = ok = failed = 0
        for n, (still, motion) in enumerate(pairs, 1):
            if self.stop_event.is_set():
                raise Stopped()
            if n == 1 or n % 25 == 0:
                self.stage(f"Tagging Live Photos ({n:,}/{len(pairs):,})")
            name = still["rel"].rsplit("/", 1)[-1] + " + " + motion["rel"].rsplit("/", 1)[-1]
            try:
                if gp.link_pair(still, motion):
                    fixed += 1
                    self.inc("done_run")
                    self.log(f"Tagged Live Photo {name}", "debug", "live")
                else:
                    ok += 1
                    self.inc("existing_run")
            except Exception as e:  # noqa
                failed += 1
                self.inc("errors_run")
                self.log(f"Couldn't tag {name}: {e}", "error", "live")
                if failed >= 5 and not fixed:
                    raise DestinationFatal(f"Nextcloud won't store the Live Photo tag: {e}")
        msg = f"Live Photos: {fixed:,} newly linked, {ok:,} were already linked" + (f", {failed:,} failed" if failed else "")
        self.log(msg + ".", "warn" if failed else "info", "live")
        if st["mp4"]:
            self.log(f"{st['mp4']:,} of these use an .MP4 video. They're linked, but Nextcloud only hides the video "
                     f"half when it's a .MOV, so the clip still shows as its own file in Files.", "warn", "live")
        if st["ambiguous"]:
            self.log(f"Skipped {st['ambiguous']:,} names with more than one photo or video (e.g. two IMG_1234.HEIC "
                     f"copies) - not sure which belong together.", "warn", "live")
        self.set(_live_msg=msg + ". Refresh Nextcloud Photos to see them.")

    def _live_now(self, a):
        """Tag a Live Photo as soon as both its photo and video are on Nextcloud (the end-of-run sweep retries misses)."""
        gp = getattr(self, "_live_gp", None)
        if gp is None or not getattr(gp, "live_supported", True):
            return
        rows = self.state.q("""SELECT l.motion_id, s.gp_id, m.gp_id FROM live_links l
                               JOIN assets s ON s.immich_id = l.still_id AND s.status IN ('done','existing','dup')
                               JOIN assets m ON m.immich_id = l.motion_id AND m.status IN ('done','existing','dup')
                               WHERE l.linked = 0 AND (l.still_id = ? OR l.motion_id = ?)""", a["id"], a["id"])
        for mid, still, motion in rows:
            try:
                gp.link_live(still, motion)
                self.state.q("UPDATE live_links SET linked=1, error=NULL WHERE motion_id=?", mid)
                self.log(f"Tagged Live Photo {still.rsplit('/', 1)[-1]} + {motion.rsplit('/', 1)[-1]}", "debug", "live")
            except Exception as e:  # noqa
                self.state.q("UPDATE live_links SET error=? WHERE motion_id=?", str(e)[:200], mid)

    def _link_live_photos(self, gp):
        rows = self.state.q("""SELECT l.motion_id, s.gp_id, m.gp_id FROM live_links l
                               JOIN assets s ON s.immich_id = l.still_id AND s.status IN ('done','existing','dup')
                               JOIN assets m ON m.immich_id = l.motion_id AND m.status IN ('done','existing','dup')
                               WHERE l.linked = 0""")
        if not rows:
            return
        ok = failed = 0
        for n, (mid, still, motion) in enumerate(rows, 1):
            if n == 1 or n % 50 == 0:
                self.stage(f"Linking Live Photos ({n:,}/{len(rows):,})")
            try:
                gp.link_live(still, motion)
                self.state.q("UPDATE live_links SET linked=1, error=NULL WHERE motion_id=?", mid)
                ok += 1
                self.log(f"Linked Live Photo {still.rsplit('/', 1)[-1]} + {motion.rsplit('/', 1)[-1]}", "debug", "live")
            except DestinationFatal:
                raise
            except Exception as e:  # noqa
                failed += 1
                self.state.q("UPDATE live_links SET error=? WHERE motion_id=?", str(e)[:200], mid)
                if not getattr(gp, "live_supported", True):
                    self.log(f"Live Photo linking stopped: {e}. The photo and video are still saved side by side.",
                             "warn", "live")
                    break
        self.log(f"Linked {ok:,} Live Photos in Nextcloud" + (f" ({failed:,} failed - retried next run)" if failed else ""),
                 "warn" if failed else "info", "live")
        self.stage("")

    def _migrate_albums(self, gp, albums, dry, honor_stop=True):
        self.set(phase="albums", albums_total=len(albums), albums_done=0)
        for n, al in enumerate(albums, 1):
            if honor_stop and self.stop_event.is_set():
                raise Stopped()
            title = al.get("albumName") or "Untitled"
            self.stage(f"Albums: {title} ({n}/{len(albums)})")
            row = self.state.q("SELECT gp_id FROM albums WHERE immich_id=?", al["id"])
            gp_album = row[0][0] if row and row[0][0] else None
            if dry:
                self.log(f"Would create album '{title}'" if not gp_album else f"Album '{title}' already exists",
                         cat="album")
                self.inc("albums_done")
                continue
            rows = self.state.q("""SELECT ai.immich_asset_id, a.gp_id FROM album_items ai
                                   JOIN assets a ON a.immich_id = ai.immich_asset_id
                                   WHERE ai.album_immich_id=? AND ai.added=0 AND a.gp_id IS NOT NULL""",
                                al["id"])
            seen, ids = set(), []
            for iid, gid in rows:
                if gid not in seen:
                    seen.add(gid)
                    ids.append((iid, gid))
            if not ids:
                self.inc("albums_done")
                continue
            if not gp_album or self._organize:
                try:
                    gp_album = gp.create_album(title)
                except (QuotaExhausted, DestinationFatal, Stopped):
                    raise
                except Exception as e:  # noqa
                    self.log(f"Couldn't create album '{title}': {e}", "error", "album")
                    self.inc("albums_done")
                    continue
                self.state.q("INSERT OR REPLACE INTO albums(immich_id, title, gp_id) VALUES(?,?,?)",
                             al["id"], title, gp_album)
                self.log(f"Album '{title}' ready", cat="album")
            added, rejected = 0, []
            try:
                for i in range(0, len(ids), BATCH):
                    ok, bad = self._add_safely(gp, gp_album, ids[i:i + BATCH])
                    for iid, _ in ok:
                        self.state.q("UPDATE album_items SET added=1 WHERE album_immich_id=? AND immich_asset_id=?",
                                     al["id"], iid)
                    for iid, _ in bad:
                        self.state.q("UPDATE album_items SET added=2 WHERE album_immich_id=? AND immich_asset_id=?",
                                     al["id"], iid)
                    added += len(ok)
                    rejected += bad
            except (QuotaExhausted, DestinationFatal, Stopped):
                raise
            except Exception as e:  # noqa
                self.log(f"Album '{title}': {e}", "error", "album")
            self.log(f"Album '{title}': added {added} items", cat="album")
            if rejected:
                names = [r[0] for r in self.state.q(
                    "SELECT filename FROM assets WHERE immich_id IN (%s) LIMIT 5" % ",".join("?" * min(len(rejected), 5)),
                    *[iid for iid, _ in rejected[:5]])]
                self.log(f"Album '{title}': {len(rejected)} item(s) couldn't be added - they were already in your "
                         f"Google Photos before this tool uploaded them, and Google only lets apps add their own "
                         f"uploads to albums. They're in your library, just not in this album. "
                         f"e.g. {', '.join(names)}", "warn", "album")
            self.inc("albums_done")
        self.stage("")


class ExistingToken(str):
    """A destination path for a file that was already there (no upload needed)."""
    existing = True
