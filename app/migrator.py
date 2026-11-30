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


class GoogleAuthError(Exception):
    """Google rejected the request for every file (API disabled, revoked sign-in...). Stop the run."""


def google_auth_message(status, text):
    t = text.lower()
    if "not activated" in t or "service_disabled" in t or "has not been used" in t or "is disabled" in t:
        return ("Photos Library API is not enabled in the Google Cloud project that owns your OAuth client. "
                "Enable it (APIs & Services -> Library), wait a few minutes, then press Start again.")
    if status == 401:
        return "Google rejected the sign-in. Disconnect and reconnect the Google account for this migration."
    return f"Google denied access ({status}). Check the OAuth client and the account's permissions. Details: {text[:200]}"


# ----------------------------------------------------------------------------- state DB
class State:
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
        """)
        self.db.commit()

    def q(self, sql, *args):
        with self.lock:
            cur = self.db.execute(sql, args)
            self.db.commit()
            return cur.fetchall()

    def asset_status(self, iid):
        r = self.q("SELECT status FROM assets WHERE immich_id=?", iid)
        return r[0][0] if r else None

    def done_checksum(self, checksum):
        r = self.q("SELECT gp_id FROM assets WHERE checksum=? AND status='done'", checksum)
        return r[0][0] if r else None

    def mark(self, a, status, gp_id=None, error=None):
        self.q("""INSERT INTO assets(immich_id, checksum, filename, gp_id, status, error, updated)
                  VALUES(?,?,?,?,?,?,?)
                  ON CONFLICT(immich_id) DO UPDATE SET
                    gp_id=COALESCE(excluded.gp_id, gp_id), status=excluded.status,
                    error=excluded.error, updated=excluded.updated""",
               a["id"], a.get("checksum"), a.get("originalFileName"), gp_id, status, error, time.time())

    def stats(self):
        return dict(self.q("SELECT status, COUNT(*) FROM assets GROUP BY status"))

    def errors(self, limit=200):
        return [{"id": i, "file": f, "error": e} for i, f, e in self.q(
            "SELECT immich_id, filename, error FROM assets WHERE status IN ('error','skipped') "
            "ORDER BY updated DESC LIMIT ?", limit)]

    def reset(self):
        self.q("DELETE FROM assets")
        self.q("DELETE FROM albums")
        self.q("DELETE FROM album_items")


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


def read_library(immich, include_archived, log=lambda *a, **k: None):
    assets, seen = [], set()
    queries = [{"withExif": True}]
    if include_archived:
        queries.append({"withExif": True, "visibility": "archive"})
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
    lib = [a for a in read_library(immich, True) if wanted(a, True)]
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
        st = immich.get("/assets/statistics")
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

    def upload(self, path, filename, mime):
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
class Migrator:
    def __init__(self, data_dir):
        self.state = State(os.path.join(data_dir, "state.db"))
        self.stop_event = threading.Event()
        self.thread = None
        self.lock = threading.Lock()
        self.logs = collections.deque(maxlen=300)
        self._reset_status("idle")

    # --- status
    def _reset_status(self, phase):
        self.status = {"phase": phase, "total": 0, "queued": 0, "done_run": 0, "errors_run": 0,
                       "bytes": 0, "current": [], "started": None, "finished": None,
                       "message": "", "dry_run": False, "albums_total": 0, "albums_done": 0}

    def set(self, **kw):
        with self.lock:
            self.status.update(kw)

    def inc(self, key, n=1):
        with self.lock:
            self.status[key] += n

    def log(self, msg, level="info"):
        self.logs.append({"t": time.time(), "level": level, "msg": msg})

    def snapshot(self):
        with self.lock:
            s = dict(self.status)
            s["current"] = list(s["current"])
        s["running"] = self.running
        s["stats"] = self.state.stats()
        s["logs"] = list(self.logs)[-100:]
        return s

    @property
    def running(self):
        return bool(self.thread and self.thread.is_alive())

    # --- control
    def start(self, immich, gp, opts):
        if self.running:
            raise RuntimeError("A migration is already running")
        self.stop_event.clear()
        self._reset_status("scanning")
        self.set(started=time.time(), dry_run=bool(opts.get("dry_run")))
        self.thread = threading.Thread(target=self._run, args=(immich, gp, opts), daemon=True)
        self.thread.start()

    def stop(self):
        self.stop_event.set()
        self.log("Stop requested - finishing in-flight items...")

    # --- run
    def _run(self, immich, gp, opts):
        try:
            self._scan_and_migrate(immich, gp, opts)
            if self.stop_event.is_set():
                self.set(phase="stopped", message="Stopped. Start again to resume.")
            else:
                self.set(phase="finished", message="Migration complete.")
                self.log("Finished.")
        except QuotaExhausted:
            self.set(phase="quota", message="Google daily quota reached. Progress saved - resume tomorrow.")
            self.log("Google daily quota reached.", "warn")
        except Stopped:
            self.set(phase="stopped", message="Stopped. Start again to resume.")
        except GoogleAuthError as e:
            self.set(phase="error", message=str(e))
            self.log(f"Stopped: {e}", "error")
        except Exception as e:  # noqa
            self.set(phase="error", message=str(e)[:500])
            self.log(f"Fatal: {e}", "error")
        finally:
            self.set(finished=time.time(), current=[])

    def _scan_and_migrate(self, immich, gp, opts):
        include_archived = bool(opts.get("include_archived"))
        # scope: "all" (library + albums), "library" (photos not in any album), "albums" (selected albums)
        scope = opts.get("scope") or ("albums" if opts.get("albums_only") else "all")
        recreate_albums = scope != "library" and opts.get("recreate_albums", True)
        selected = set(opts.get("album_ids") or [])
        dry = bool(opts.get("dry_run"))
        self.log(f"Scope: {SCOPE_NAMES.get(scope, scope)}")

        self.log("Reading Immich albums...")
        all_albums = immich.albums()
        albums = [a for a in all_albums if a["id"] in selected] if selected and scope != "library" else all_albums
        album_assets = {}
        for al in albums:
            if self.stop_event.is_set():
                raise Stopped()
            try:
                items = immich.album_assets(al["id"])
            except RuntimeError as e:
                self.log(str(e), "warn")
                continue
            for a in items:
                album_assets[a["id"]] = a
                if scope != "library":
                    self.state.q("INSERT OR IGNORE INTO album_items(album_immich_id, immich_asset_id) VALUES(?,?)",
                                 al["id"], a["id"])
        self.log(f"{len(albums)} albums, {len(album_assets)} album assets")

        if scope == "albums":
            assets = list(album_assets.values())
        else:
            self.log("Reading Immich library (this can take a minute)...")
            assets = read_library(immich, include_archived, self.log)
            lib_count = len([a for a in assets if wanted(a, include_archived)])
            try:   # sanity check against Immich's own totals
                st = immich.get("/assets/statistics")
                expected = st.get("total") or 0
                read_all = len([a for a in assets if wanted(a, True)])
                if include_archived and expected and read_all < expected * 0.99:
                    self.log(f"Warning: Immich reports {expected} items but only {read_all} were read. "
                             f"Some photos may be missed - please report this.", "warn")
                else:
                    self.log(f"Immich reports {st.get('images')} photos and {st.get('videos')} videos")
            except Exception:
                pass
            in_alb = len([a for a in assets if a["id"] in album_assets])
            self.log(f"Immich library: {lib_count} items ({in_alb} in albums, {lib_count - in_alb} not in any album)")
            if scope == "library":
                assets = [a for a in assets if a["id"] not in album_assets]
            elif recreate_albums:   # include photos shared into your albums by other users
                have = {a["id"] for a in assets}
                assets += [a for i, a in album_assets.items() if i not in have]
        assets = [a for a in assets if wanted(a, include_archived)]
        self.set(total=len(assets))
        self.log(f"{len(assets)} assets in scope")
        if not recreate_albums:
            albums = []

        interrupted = None
        try:
            self._migrate_assets(immich, gp, assets, dry)
        except (Stopped, QuotaExhausted) as e:
            interrupted = e
        if recreate_albums and not (dry and interrupted):
            if interrupted:
                self.log("Adding photos uploaded so far to their albums...")
            try:
                self._migrate_albums(gp, albums, dry, honor_stop=not interrupted)
            except (QuotaExhausted, Stopped):
                if not interrupted:
                    raise
        if interrupted:
            raise interrupted

    def _migrate_assets(self, immich, gp, assets, dry):
        todo, later_dups, queued_sums = [], [], set()
        for a in assets:
            st = self.state.asset_status(a["id"])
            if st in ("done", "dup", "skipped"):
                continue
            dup_of = a.get("checksum") and self.state.done_checksum(a["checksum"])
            if dup_of:
                self.state.mark(a, "dup", gp_id=dup_of)
                continue
            if a.get("checksum") in queued_sums:
                later_dups.append(a)
                continue
            if a.get("checksum"):
                queued_sums.add(a["checksum"])
            size = (a.get("exifInfo") or {}).get("fileSizeInByte") or 0
            limit = MAX_VIDEO if a.get("type") == "VIDEO" else MAX_PHOTO
            if size > limit:
                self.state.mark(a, "skipped", error=f"Too large for Google Photos ({size / 1024**2:.0f} MB)")
                continue
            todo.append(a)

        self.set(queued=len(todo), phase="dry-run" if dry else "uploading")
        self.log(f"{len(todo)} assets to upload")
        if dry or not todo:
            return

        tmpdir = tempfile.mkdtemp(prefix="immich2gp_")
        pending = []

        def flush():
            batch, pending[:] = pending[:BATCH], pending[BATCH:]
            if not batch:
                return
            results = gp.batch_create([(t, a["originalFileName"], a.get("_desc")) for t, a in batch])
            by_token = {r.get("uploadToken"): r for r in results}
            for token, a in batch:
                r = by_token.get(token, {})
                if r.get("mediaItem"):
                    self.state.mark(a, "done", gp_id=r["mediaItem"]["id"])
                    self.inc("done_run")
                else:
                    err = json.dumps(r.get("status", {}))[:300]
                    self.state.mark(a, "error", error=err)
                    self.inc("errors_run")
                    self.log(f"Create failed {a['originalFileName']}: {err}", "error")

        def work(a):
            if self.stop_event.is_set():
                raise Stopped()
            name = a["originalFileName"]
            with self.lock:
                self.status["current"].append(name)
            path = os.path.join(tmpdir, a["id"])
            try:
                immich.download(a["id"], path, self.stop_event)
                size = os.path.getsize(path)
                token = gp.upload(path, name, a.get("originalMimeType"))
                self.inc("bytes", size)
                a["_desc"] = ((a.get("exifInfo") or {}).get("description") or "")[:1000]
                return token
            finally:
                with self.lock:
                    if name in self.status["current"]:
                        self.status["current"].remove(name)
                if os.path.exists(path):
                    os.remove(path)

        quota_hit, auth_err = False, None
        workers = max(1, min(int(self._opt_workers), 16))
        with ThreadPoolExecutor(max_workers=workers) as ex:
            # feed the pool gradually so Stop takes effect quickly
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
                    pending.append((fut.result(), a))
                except Stopped:
                    pass
                except QuotaExhausted:
                    quota_hit = True
                    self.stop_event.set()
                except GoogleAuthError as e:
                    auth_err = auth_err or e   # file stays pending; retried on next start
                    self.stop_event.set()
                except Exception as e:  # noqa
                    self.state.mark(a, "error", error=str(e)[:300])
                    self.inc("errors_run")
                    self.log(f"Upload failed {a['originalFileName']}: {e}", "error")
                if len(pending) >= BATCH:
                    try:
                        flush()
                    except QuotaExhausted:
                        quota_hit = True
                        self.stop_event.set()
                    except GoogleAuthError as e:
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
            except GoogleAuthError as e:
                auth_err = e
                break
        try:
            os.rmdir(tmpdir)
        except OSError:
            pass
        for a in later_dups:   # same checksum as an item uploaded in this run
            gid = self.state.done_checksum(a["checksum"])
            if gid:
                self.state.mark(a, "dup", gp_id=gid)
        if auth_err:
            raise auth_err
        if quota_hit:
            raise QuotaExhausted("daily quota")

    _opt_workers = 4

    def _add_safely(self, gp, album_id, chunk):
        """Add (immich_id, gp_id) pairs; on 'invalid media item id' bisect to isolate the bad ones."""
        try:
            gp.add_to_album(album_id, [g for _, g in chunk])
            return chunk, []
        except InvalidMediaItem:
            if len(chunk) == 1:
                return [], chunk
            mid = len(chunk) // 2
            ok1, bad1 = self._add_safely(gp, album_id, chunk[:mid])
            ok2, bad2 = self._add_safely(gp, album_id, chunk[mid:])
            return ok1 + ok2, bad1 + bad2

    def _migrate_albums(self, gp, albums, dry, honor_stop=True):
        self.set(phase="albums", albums_total=len(albums), albums_done=0)
        for al in albums:
            if honor_stop and self.stop_event.is_set():
                raise Stopped()
            title = al.get("albumName") or "Untitled"
            row = self.state.q("SELECT gp_id FROM albums WHERE immich_id=?", al["id"])
            gp_album = row[0][0] if row and row[0][0] else None
            if dry:
                self.log(f"Would create album '{title}'" if not gp_album else f"Album '{title}' exists")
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
            if not ids:                      # nothing uploaded for this album yet - don't create it empty
                self.inc("albums_done")
                continue
            if not gp_album:
                gp_album = gp.create_album(title)
                self.state.q("INSERT OR REPLACE INTO albums(immich_id, title, gp_id) VALUES(?,?,?)",
                             al["id"], title, gp_album)
                self.log(f"Created album '{title}'")
            added, rejected = 0, []
            try:
                for i in range(0, len(ids), BATCH):
                    ok, bad = self._add_safely(gp, gp_album, ids[i:i + BATCH])
                    for iid, _ in ok:
                        self.state.q("UPDATE album_items SET added=1 WHERE album_immich_id=? AND immich_asset_id=?",
                                     al["id"], iid)
                    for iid, _ in bad:   # 2 = Google refused; don't retry every run
                        self.state.q("UPDATE album_items SET added=2 WHERE album_immich_id=? AND immich_asset_id=?",
                                     al["id"], iid)
                    added += len(ok)
                    rejected += bad
            except (QuotaExhausted, GoogleAuthError, Stopped):
                raise
            except Exception as e:  # noqa - one bad album shouldn't kill the run
                self.log(f"Album '{title}': {e}", "error")
            self.log(f"Album '{title}': added {added} items")
            if rejected:
                names = [r[0] for r in self.state.q(
                    "SELECT filename FROM assets WHERE immich_id IN (%s) LIMIT 5" % ",".join("?" * min(len(rejected), 5)),
                    *[iid for iid, _ in rejected[:5]])]
                self.log(f"Album '{title}': {len(rejected)} item(s) couldn't be added - they already existed in your "
                         f"Google Photos before this tool uploaded them, and Google only lets apps add their own "
                         f"uploads to albums. They are in your library, just not in this album. "
                         f"e.g. {', '.join(names)}", "warn")
            self.inc("albums_done")
