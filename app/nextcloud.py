"""Nextcloud destination: WebDAV uploads into dated folders + optional Nextcloud Photos albums."""

import collections
import os
import re
import threading
import time
import uuid
import xml.etree.ElementTree as ET
from datetime import datetime
from urllib.parse import quote, unquote, urlparse

import requests

from migrator import DestinationFatal, ExistingToken

DAV = "{DAV:}"
OC = "{http://owncloud.org/ns}"
NC = "{http://nextcloud.org/ns}"
LIVE_STILL_EXT = (".heic", ".heif", ".jpg", ".jpeg", ".png", ".dng")
LIVE_VIDEO_EXT = (".mov", ".mp4")
CHUNK = 50 * 1024**2          # chunk size for large uploads (Nextcloud chunking v2: 5 MB - 5 GB)
CHUNK_THRESHOLD = 100 * 1024**2
LAYOUTS = {"year/month": "Year / Month", "year": "Year", "flat": "Single folder"}


def _clean(name):
    """Make a safe single path segment."""
    name = re.sub(r'[\\/:*?"<>|\x00-\x1f]', "_", (name or "").strip()).strip(". ")
    return name or "untitled"


def _when(a):
    """Best capture date for an Immich asset."""
    for v in ((a.get("exifInfo") or {}).get("dateTimeOriginal"), a.get("localDateTime"),
              a.get("fileCreatedAt"), a.get("createdAt")):
        if v:
            try:
                return datetime.fromisoformat(str(v).replace("Z", "+00:00"))
            except ValueError:
                continue
    return None


class AdaptiveLimit:
    """Caps simultaneous uploads; shrinks when Nextcloud times out, grows back after a run of successes."""

    def __init__(self, limit=16, floor=2):
        self.limit, self.max, self.floor = limit, limit, floor
        self.active, self.ok_streak = 0, 0
        self.cv = threading.Condition()
        self.on_change = None

    def __enter__(self):
        with self.cv:
            while self.active >= self.limit:
                self.cv.wait()
            self.active += 1

    def __exit__(self, *exc):
        with self.cv:
            self.active -= 1
            self.cv.notify_all()

    def timeout_hit(self):
        with self.cv:
            new = max(self.floor, self.limit // 2)
            changed, self.limit, self.ok_streak = new != self.limit, new, 0
        if changed and self.on_change:
            self.on_change(f"Nextcloud is timing out - slowing down to {new} uploads at a time", "warn")

    def success(self):
        with self.cv:
            self.ok_streak += 1
            if self.limit < self.max and self.ok_streak >= 40:
                self.limit, self.ok_streak = self.limit + 1, 0
                self.cv.notify_all()
                grew = self.limit
            else:
                grew = None
        if grew and self.on_change:
            self.on_change(f"Nextcloud is keeping up again - {grew} uploads at a time", "info")


class Nextcloud:
    kind = "nextcloud"
    max_sizes = None

    def __init__(self, url, user, password, folder="Photos", layout="year/month", verify=True):
        self.base = url.rstrip("/")
        self.user = user
        self.folder = "/".join(_clean(p) for p in (folder or "").split("/") if p.strip())
        self.layout = layout if layout in LAYOUTS else "year/month"
        self.s = requests.Session()
        self.s.auth = (user, password)
        self.s.verify = verify
        self.s.headers["User-Agent"] = "immich-migrator"
        self.files_root = f"{self.base}/remote.php/dav/files/{quote(user, safe='')}"
        self.photos_root = f"{self.base}/remote.php/dav/photos/{quote(user, safe='')}/albums"
        self._listings = {}                       # dir -> {name: size}
        self._fileids = {}                        # rel path -> numeric file id
        self.live_supported = True
        self.limiter = AdaptiveLimit()
        self._known_dirs = set()
        self._lock = threading.Lock()
        self._dir_locks = collections.defaultdict(threading.RLock)

    # ----------------------------------------------------------------- http
    def _req(self, method, url, ok=(200, 201, 204, 207), timeout=600, **kw):
        delay = 5 if method in ("PUT", "MOVE") else 3
        for attempt in range(8):
            data = kw.get("data")
            if hasattr(data, "seek"):
                data.seek(0)
            try:
                r = self.s.request(method, url, timeout=timeout, **kw)
            except (requests.ConnectionError, requests.Timeout) as e:
                if method in ("PUT", "MOVE"):
                    self.limiter.timeout_hit()
                if attempt == 7:
                    raise RuntimeError(f"Nextcloud unreachable: {e}")
                time.sleep(delay)
                delay = min(delay * 2, 60)
                continue
            if r.status_code in ok:
                return r
            if r.status_code == 401:
                raise DestinationFatal("Nextcloud rejected the login. Check the username and app password.")
            if r.status_code == 507:
                raise DestinationFatal("Nextcloud storage is full (507 Insufficient Storage).")
            if r.status_code in (408, 423, 429) or r.status_code >= 500:
                if r.status_code in (408, 504) and method in ("PUT", "MOVE"):
                    self.limiter.timeout_hit()     # server couldn't receive the body in time
                time.sleep(delay)
                delay = min(delay * 2, 120)
                continue
            return r
        return r

    def _url(self, rel):
        return self.files_root + "/" + "/".join(quote(p, safe="") for p in rel.split("/") if p)

    # ----------------------------------------------------------------- info
    def test(self):
        r = self.s.get(f"{self.base}/ocs/v2.php/cloud/user", params={"format": "json"},
                       headers={"OCS-APIRequest": "true"}, timeout=30)
        if r.status_code == 401:
            raise DestinationFatal("Login failed - check the username and app password")
        r.raise_for_status()
        d = r.json()["ocs"]["data"]
        q = d.get("quota") or {}
        return {"user": d.get("displayname") or d.get("id"), "id": d.get("id"),
                "free": q.get("free") if isinstance(q.get("free"), (int, float)) and q.get("free") >= 0 else None,
                "used": q.get("used")}

    def label(self):
        return f"{self.user} @ {urlparse(self.base).hostname}"

    # ----------------------------------------------------------------- folders
    def _listing(self, rel):
        with self._dir_locks[rel]:
            if rel in self._listings:
                return self._listings[rel]
            body = ('<?xml version="1.0"?><d:propfind xmlns:d="DAV:"><d:prop>'
                    '<d:getcontentlength/><d:resourcetype/></d:prop></d:propfind>')
            r = self._req("PROPFIND", self._url(rel), ok=(207, 404), data=body,
                          headers={"Depth": "1", "Content-Type": "application/xml"}, timeout=120)
            names = {}
            if r.status_code == 207:
                me = urlparse(self._url(rel)).path.rstrip("/")
                for resp in ET.fromstring(r.content).iter(f"{DAV}response"):
                    href = unquote(urlparse(resp.findtext(f"{DAV}href") or "").path).rstrip("/")
                    if href == unquote(me):
                        continue
                    is_dir = resp.find(f".//{DAV}resourcetype/{DAV}collection") is not None
                    size = resp.findtext(f".//{DAV}getcontentlength")
                    names[href.rsplit("/", 1)[-1]] = -1 if is_dir else int(size or 0)
                self._known_dirs.add(rel)
            self._listings[rel] = names
            return names

    def _ensure_dir(self, rel):
        parts, cur = [p for p in rel.split("/") if p], ""
        for p in parts:
            cur = f"{cur}/{p}" if cur else p
            if cur in self._known_dirs:
                continue
            with self._dir_locks["mkcol:" + cur]:
                if cur in self._known_dirs:
                    continue
                r = self._req("MKCOL", self._url(cur), ok=(201, 405), timeout=60)
                if r.status_code not in (201, 405):
                    raise RuntimeError(f"Couldn't create folder {cur} ({r.status_code})")
                self._known_dirs.add(cur)

    def target_dir(self, a):
        d = _when(a)
        sub = ""
        if self.layout != "flat":
            sub = "Unknown date" if not d else (f"{d.year}" if self.layout == "year" else f"{d.year}/{d.month:02d}")
        return "/".join(p for p in (self.folder, sub) if p)

    # ----------------------------------------------------------------- upload
    def _pick_name(self, a, size, listing):
        """Return (name, already_there). Same name + same size counts as already uploaded."""
        name = _clean(a.get("originalFileName") or a["id"])
        stem, ext = os.path.splitext(name)
        for cand in (name, f"{stem}_{a['id'][:8]}{ext}", f"{stem}_{a['id']}{ext}"):
            if cand not in listing:
                return cand, False
            if size and listing[cand] == size:
                return cand, True             # same name + same size: already uploaded
        return f"{stem}_{uuid.uuid4().hex[:8]}{ext}", False

    def existing(self, a):
        """Called before downloading: skip files that are already in Nextcloud."""
        size = (a.get("exifInfo") or {}).get("fileSizeInByte")
        if not size:
            return None
        d = self.target_dir(a)
        with self._dir_locks[d]:
            name, there = self._pick_name(a, size, self._listing(d))
        return f"{d}/{name}" if there else None

    def upload(self, path, a):
        size = os.path.getsize(path)
        d = self.target_dir(a)
        self._ensure_dir(d)
        with self._dir_locks[d]:              # pick + reserve the name atomically so parallel uploads can't collide
            listing = self._listing(d)
            name, there = self._pick_name(a, size, listing)
            rel = f"{d}/{name}"
            if there:
                return ExistingToken(rel)
            listing[name] = -2                # reserved (in flight)
        try:
            with self.limiter:
                self._put(path, size, rel, a)
            self.limiter.success()
        except Exception:
            with self._dir_locks[d]:
                listing.pop(name, None)
            raise
        with self._dir_locks[d]:
            listing[name] = size
        return rel

    def _put(self, path, size, rel, a):
        when = _when(a)
        headers = {"Content-Type": a.get("originalMimeType") or "application/octet-stream"}
        if when:
            headers["X-OC-Mtime"] = str(int(when.timestamp()))
        if size > CHUNK_THRESHOLD:
            self._chunked(path, size, rel, headers)
        else:
            with open(path, "rb") as f:
                r = self._req("PUT", self._url(rel), data=f, headers=headers)
            if r.status_code not in (200, 201, 204):
                raise RuntimeError(f"Upload failed ({r.status_code}): {r.text[:200]}")
            self._remember_id(rel, r)

    def _chunked(self, path, size, rel, headers):
        dest = self._url(rel)
        up = f"{self.base}/remote.php/dav/uploads/{quote(self.user, safe='')}/immich-{uuid.uuid4().hex}"
        h = {"Destination": dest}
        r = self._req("MKCOL", up, ok=(201,), headers=h, timeout=60)
        if r.status_code != 201:
            raise RuntimeError(f"Chunked upload not available ({r.status_code})")
        try:
            with open(path, "rb") as f:
                i = 1
                while True:
                    chunk = f.read(CHUNK)
                    if not chunk:
                        break
                    r = self._req("PUT", f"{up}/{i:05d}", ok=(201, 204), data=chunk,
                                  headers={**h, "OC-Total-Length": str(size)})
                    if r.status_code not in (201, 204):
                        raise RuntimeError(f"Chunk {i} failed ({r.status_code})")
                    i += 1
            mh = {**h, "OC-Total-Length": str(size)}
            if "X-OC-Mtime" in headers:
                mh["X-OC-Mtime"] = headers["X-OC-Mtime"]
            r = self._req("MOVE", f"{up}/.file", ok=(201, 204), headers=mh, timeout=1800)
            if r.status_code not in (201, 204):
                raise RuntimeError(f"Assembling upload failed ({r.status_code})")
            self._remember_id(rel, r)
        except Exception:
            try:
                self.s.request("DELETE", up, timeout=60)
            except Exception:
                pass
            raise

    # ----------------------------------------------------------------- index of existing files (organize mode)
    def build_index(self, progress=None):
        """Walk every folder under the configured folder and index files by (name, size) and size."""
        idx = FileIndex()
        queue, n = [self.folder], 0
        while queue:
            d = queue.pop()
            n += 1
            if progress and (n == 1 or n % 25 == 0):
                progress(n, idx.count)
            for name, size in self._listing(d).items():
                rel = f"{d}/{name}" if d else name
                if size == -1:
                    queue.append(rel)
                else:
                    idx.add(name, size, rel)
        idx.folders = n
        return idx

    # ----------------------------------------------------------------- live photos (Nextcloud 28+)
    @staticmethod
    def _numeric_id(v):
        m = re.match(r"0*(\d+)", str(v or ""))
        return int(m.group(1)) if m else None

    def _remember_id(self, rel, r):
        fid = self._numeric_id(r.headers.get("OC-FileId"))
        if fid:
            self._fileids[rel] = fid

    def fileid(self, rel):
        if rel in self._fileids:
            return self._fileids[rel]
        body = ('<?xml version="1.0"?><d:propfind xmlns:d="DAV:" xmlns:oc="http://owncloud.org/ns">'
                '<d:prop><oc:fileid/></d:prop></d:propfind>')
        r = self._req("PROPFIND", self._url(rel), ok=(207, 404), data=body,
                      headers={"Depth": "0", "Content-Type": "application/xml"}, timeout=60)
        if r.status_code != 207:
            return None
        fid = self._numeric_id(ET.fromstring(r.content).findtext(".//{http://owncloud.org/ns}fileid"))
        if fid:
            self._fileids[rel] = fid
        return fid

    def _set_live(self, rel, other_id):
        body = ('<?xml version="1.0"?><d:propertyupdate xmlns:d="DAV:" xmlns:nc="http://nextcloud.org/ns">'
                f'<d:set><d:prop><nc:metadata-files-live-photo>{other_id}</nc:metadata-files-live-photo>'
                '</d:prop></d:set></d:propertyupdate>')
        r = self._req("PROPPATCH", self._url(rel), ok=(207,), data=body,
                      headers={"Content-Type": "application/xml"}, timeout=60)
        if r.status_code != 207:
            return False
        status = " ".join(x.text or "" for x in ET.fromstring(r.content).iter(f"{DAV}status"))
        return " 200" in status

    def _live_value(self, rel):
        """Read back nc:metadata-files-live-photo (None if not set)."""
        body = ('<?xml version="1.0"?><d:propfind xmlns:d="DAV:" xmlns:nc="http://nextcloud.org/ns">'
                '<d:prop><nc:metadata-files-live-photo/></d:prop></d:propfind>')
        r = self._req("PROPFIND", self._url(rel), ok=(207, 404), data=body,
                      headers={"Depth": "0", "Content-Type": "application/xml"}, timeout=60)
        if r.status_code != 207:
            return None
        for ps in ET.fromstring(r.content).iter(f"{DAV}propstat"):
            if " 200" in (ps.findtext(f"{DAV}status") or ""):
                v = ps.findtext(f".//{NC}metadata-files-live-photo")
                return (v or "").strip() or None
        return None

    def scan_live_pairs(self, progress=None, stop=None):
        """Walk the destination like the Nextcloud iOS app sees it: a photo and a video with the same name
        in the same folder (IMG_1234.HEIC + IMG_1234.MOV) are one Live Photo. Returns pairs plus counts."""
        body = ('<?xml version="1.0"?><d:propfind xmlns:d="DAV:" xmlns:oc="http://owncloud.org/ns" '
                'xmlns:nc="http://nextcloud.org/ns"><d:prop><d:resourcetype/><d:getcontenttype/><oc:fileid/>'
                '<nc:metadata-files-live-photo/></d:prop></d:propfind>')
        pairs, stats = [], {"folders": 0, "ambiguous": 0, "mp4": 0}
        queue = [self.folder]
        while queue:
            if stop and stop.is_set():
                break
            d = queue.pop()
            stats["folders"] += 1
            if progress and (stats["folders"] == 1 or stats["folders"] % 25 == 0):
                progress(stats["folders"], len(pairs))
            r = self._req("PROPFIND", self._url(d), ok=(207, 404), data=body,
                          headers={"Depth": "1", "Content-Type": "application/xml"}, timeout=180)
            if r.status_code != 207:
                continue
            me = unquote(urlparse(self._url(d)).path).rstrip("/")
            groups = collections.defaultdict(lambda: {"img": [], "vid": []})
            for resp in ET.fromstring(r.content).iter(f"{DAV}response"):
                href = unquote(urlparse(resp.findtext(f"{DAV}href") or "").path).rstrip("/")
                if href == me:
                    continue
                name = href.rsplit("/", 1)[-1]
                rel = f"{d}/{name}" if d else name
                if resp.find(f".//{DAV}resourcetype/{DAV}collection") is not None:
                    queue.append(rel)
                    continue
                stem, ext = os.path.splitext(name)
                ext = ext.lower()
                f = {"rel": rel, "id": self._numeric_id(resp.findtext(f".//{OC}fileid")),
                     "type": (resp.findtext(f".//{DAV}getcontenttype") or "").lower(),
                     "link": (resp.findtext(f".//{NC}metadata-files-live-photo") or "").strip() or None}
                if f["id"]:
                    self._fileids[rel] = f["id"]
                if ext in LIVE_STILL_EXT:
                    groups[stem.lower()]["img"].append(f)
                elif ext in LIVE_VIDEO_EXT:
                    groups[stem.lower()]["vid"].append(f)
            for g in groups.values():
                if not g["img"] or not g["vid"]:
                    continue
                if len(g["img"]) != 1 or len(g["vid"]) != 1:
                    stats["ambiguous"] += 1
                    continue
                still, motion = g["img"][0], g["vid"][0]
                if motion["type"] != "video/quicktime":
                    stats["mp4"] += 1
                pairs.append((still, motion))
        return pairs, stats

    def link_pair(self, still, motion):
        """Link one scanned pair (both directions) and confirm Nextcloud stored it. Returns True if changed."""
        want_s, want_m = str(motion["id"]), str(still["id"])
        if still["link"] == want_s and motion["link"] == want_m:
            return False
        if still["link"] != want_s and not self._set_live(still["rel"], want_s):
            raise RuntimeError("Nextcloud refused the Live Photo tag")
        if motion["link"] != want_m and not self._set_live(motion["rel"], want_m):
            raise RuntimeError("Nextcloud refused the Live Photo tag")
        if self._live_value(still["rel"]) != want_s or self._live_value(motion["rel"]) != want_m:
            raise RuntimeError("Nextcloud accepted the tag but didn't keep it - is it Nextcloud 28 or newer?")
        return True

    def link_live(self, still_rel, motion_rel):
        """Link a Live Photo's still and video so Nextcloud Files/Photos treat them as one Live Photo
        (the same metadata-files-live-photo link the Nextcloud mobile apps set)."""
        a, b = self.fileid(still_rel), self.fileid(motion_rel)
        if not a or not b:
            raise RuntimeError("couldn't look up file ids")
        if not (self._set_live(still_rel, b) and self._set_live(motion_rel, a)):
            self.live_supported = False
            raise RuntimeError("Nextcloud didn't accept the Live Photo link (needs Nextcloud 28 or newer)")
        if self._live_value(still_rel) != str(b) or self._live_value(motion_rel) != str(a):
            raise RuntimeError("Nextcloud accepted the Live Photo tag but didn't keep it")
        return True

    def batch_create(self, items):
        # uploads are final already; the "token" is the remote path
        return [{"uploadToken": t, "mediaItem": {"id": t}} for t, _, _ in items]

    # ----------------------------------------------------------------- albums (Nextcloud Photos)
    def create_album(self, title):
        name = _clean(title)
        r = self._req("MKCOL", f"{self.photos_root}/{quote(name, safe='')}", ok=(201, 405), timeout=60)
        if r.status_code == 404:
            raise RuntimeError("Nextcloud Photos app isn't available, so albums can't be created")
        if r.status_code not in (201, 405):
            raise RuntimeError(f"Couldn't create album ({r.status_code})")
        return name

    def add_to_album(self, album, paths):
        failed = []
        for rel in paths:
            dest = f"{self.photos_root}/{quote(album, safe='')}/{quote(rel.rsplit('/', 1)[-1], safe='')}"
            r = self._req("COPY", self._url(rel), ok=(201, 204, 409, 412), headers={"Destination": dest}, timeout=120)
            if r.status_code not in (201, 204, 409, 412):
                failed.append(f"{rel} ({r.status_code})")
        if failed:
            raise RuntimeError(f"{len(failed)} file(s) couldn't be added to album '{album}', e.g. {', '.join(failed[:3])}")


class FileIndex:
    """Lookup of files already on Nextcloud: exact name+size first, then a unique size with the same extension."""

    def __init__(self):
        self.by_name_size, self.by_size, self.by_name = {}, collections.defaultdict(list), collections.defaultdict(list)
        self.count = self.folders = 0

    def add(self, name, size, rel):
        self.count += 1
        self.by_name_size.setdefault((name.lower(), size), rel)
        self.by_size[size].append(rel)
        self.by_name[name.lower()].append(rel)

    def match(self, a):
        name = (a.get("originalFileName") or "").lower()
        size = (a.get("exifInfo") or {}).get("fileSizeInByte")
        if size and (name, size) in self.by_name_size:
            return self.by_name_size[(name, size)], "name+size"
        if size:
            ext = os.path.splitext(name)[1]
            same = [p for p in self.by_size.get(size, []) if os.path.splitext(p)[1].lower() == ext]
            if len(same) == 1:
                return same[0], "size"
        if not size and len(self.by_name.get(name, [])) == 1:
            return self.by_name[name][0], "name"
        return None, None
