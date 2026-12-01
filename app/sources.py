"""Migration sources other than Immich: a mounted folder (incl. Google Takeout), Nextcloud and Synology Photos.

Every source produces Immich-shaped asset dicts so the engine treats them the same:
  id, originalFileName, type (IMAGE/VIDEO), checksum, originalMimeType, localDateTime, fileCreatedAt, updatedAt,
  visibility ("timeline" / "hidden" for the video half of a Live Photo), livePhotoVideoId,
  exifInfo {fileSizeInByte, dateTimeOriginal, description}
and implements: test(), label(), library(include_archived, since, log), stats(), asset(id), albums(),
album_assets(album_id), download(id, path, stop).
"""

import hashlib
import json
import mimetypes
import os
import re
import shutil
import threading
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from urllib.parse import quote, unquote, urlparse

import requests

from migrator import DestinationFatal, Stopped

PHOTO_EXT = {".jpg", ".jpeg", ".heic", ".heif", ".png", ".gif", ".webp", ".tif", ".tiff", ".bmp", ".avif",
             ".dng", ".cr2", ".cr3", ".nef", ".arw", ".orf", ".rw2", ".raf", ".srw", ".pef"}
VIDEO_EXT = {".mov", ".mp4", ".m4v", ".3gp", ".avi", ".mkv", ".mts", ".m2ts", ".wmv", ".mpg", ".mpeg", ".webm"}
LIVE_STILL_EXT = {".heic", ".heif", ".jpg", ".jpeg"}
LIVE_VIDEO_EXT = {".mov", ".mp4"}
SKIP_DIRS = {"@eaDir", "#recycle", "#snapshot", ".@__thumb", "@Recycle", ".thumbnails", ".trash", "$RECYCLE.BIN"}
YEAR_BUCKET = re.compile(r"^(Photos from \d{4}|Fotos von \d{4}|Photos de \d{4}|Foto del \d{4}|Fotos de \d{4})$", re.I)
NAME_DATE = [re.compile(p) for p in (
    r"(?P<y>20\d{2}|19\d{2})[-_.]?(?P<m>[01]\d)[-_.]?(?P<d>[0-3]\d)[ _T-]?(?P<H>[0-2]\d)[-_.:]?(?P<M>[0-5]\d)[-_.:]?(?P<S>[0-5]\d)",
    r"(?P<y>20\d{2}|19\d{2})[-_.](?P<m>[01]\d)[-_.](?P<d>[0-3]\d)")]


def iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def media_type(name):
    ext = os.path.splitext(name)[1].lower()
    return "IMAGE" if ext in PHOTO_EXT else "VIDEO" if ext in VIDEO_EXT else None


def date_from_name(name):
    for rx in NAME_DATE:
        m = rx.search(name)
        if m:
            g = m.groupdict()
            try:
                d = datetime(int(g["y"]), int(g["m"]), int(g["d"]), int(g.get("H") or 12), int(g.get("M") or 0),
                             int(g.get("S") or 0), tzinfo=timezone.utc)
                if 1990 <= d.year <= datetime.now().year + 1:
                    return d.timestamp()
            except ValueError:
                pass
    return None


def make_asset(aid, name, size, taken_ts, mtime_ts, mime=None, description=None, hidden=False):
    t = media_type(name)
    taken = taken_ts or date_from_name(name) or mtime_ts
    return {"id": aid, "originalFileName": name, "type": t, "checksum": f"{name.lower()}|{size}",
            "originalMimeType": mime or mimetypes.guess_type(name)[0] or "application/octet-stream",
            "localDateTime": iso(taken) if taken else None, "fileCreatedAt": iso(taken) if taken else None,
            "updatedAt": iso(mtime_ts or taken or 0), "visibility": "hidden" if hidden else "timeline",
            "exifInfo": {"fileSizeInByte": size, "dateTimeOriginal": iso(taken) if taken else None,
                         "description": description or ""}}


def pair_live_photos(assets_by_dir):
    """Same folder + same name stem: a photo (HEIC/JPG) and a short video (MOV/MP4) form a Live Photo."""
    for items in assets_by_dir.values():
        stems = {}
        for a in items:
            stem, ext = os.path.splitext(a["originalFileName"])
            stems.setdefault(stem.lower(), {})[ext.lower()] = a
        for group in stems.values():
            still = next((group[e] for e in (".heic", ".heif", ".jpg", ".jpeg") if e in group), None)
            video = next((group[e] for e in (".mov", ".mp4") if e in group), None)
            if still and video and not still.get("livePhotoVideoId"):
                still["livePhotoVideoId"] = video["id"]
                video["visibility"] = "hidden"


def counts_from(assets):
    imgs = sum(1 for a in assets if a["type"] == "IMAGE" and a["visibility"] != "hidden")
    vids = sum(1 for a in assets if a["type"] == "VIDEO" and a["visibility"] != "hidden")
    return {"images": imgs, "videos": vids, "total": imgs + vids}


class FileTreeSource:
    """Shared logic: a cached scan of files -> assets, albums, Live Photo pairs, incremental filter."""
    kind = "files"
    name = "Files"

    def __init__(self):
        self._scan = None
        self._lock = threading.Lock()

    def _ensure(self, log=None):
        with self._lock:
            if self._scan is None:
                self._scan = self.scan(log or (lambda *a, **k: None))
            return self._scan

    def scan(self, log):            # -> {"assets": {id: asset}, "albums": [{"id","albumName","assetCount"}], "album_items": {id: [ids]}}
        raise NotImplementedError

    def library(self, include_archived, since=None, log=lambda *a, **k: None):
        sc = self._ensure(log)
        out = [a for a in sc["assets"].values() if a["visibility"] != "hidden" and a.get("_in_library", True)]
        if since:
            out = [a for a in out if (a.get("updatedAt") or "") > since]
        return out

    def stats(self):
        return counts_from([a for a in self._ensure()["assets"].values() if a.get("_in_library", True)])

    def asset(self, iid):
        return self._ensure()["assets"].get(iid)

    def albums(self):
        return self._ensure()["albums"]

    def album_assets(self, album_id):
        sc = self._ensure()
        return [sc["assets"][i] for i in sc["album_items"].get(album_id, []) if i in sc["assets"]]


# ============================================================================ folder / Google Takeout
class FolderSource(FileTreeSource):
    kind = "folder"
    name = "Folder"

    def __init__(self, path="/import", folders_as_albums=False):
        super().__init__()
        self.root = os.path.abspath(path or "/import")
        self.folders_as_albums = folders_as_albums
        self._paths = {}

    def label(self):
        return self.root

    def test(self):
        if not os.path.isdir(self.root):
            raise DestinationFatal(f"{self.root} doesn't exist inside the container. Mount your folder there "
                                   f"(stack volume, e.g. /mnt/takeout:/import:ro).")
        n = 0
        for _, _, files in os.walk(self.root):
            n += sum(1 for f in files if media_type(f))
            if n > 50_000:
                break
        if not n:
            raise DestinationFatal(f"No photos or videos found under {self.root}")
        sc = self.scan(lambda *a, **k: None)
        self._scan = sc
        st = counts_from([a for a in sc["assets"].values() if a.get("_in_library", True)])
        return {"user": self.root, "takeout": sc["takeout"], "files": st["total"], "albums": len(sc["albums"])}

    @staticmethod
    def _sidecars(dirpath, files):
        """Google Takeout JSON sidecars in one folder: title -> metadata, plus per-file json name map."""
        by_title, by_file = {}, {}
        for f in files:
            if not f.lower().endswith(".json") or f == "metadata.json":
                continue
            try:
                with open(os.path.join(dirpath, f), encoding="utf-8") as fh:
                    d = json.load(fh)
            except (OSError, ValueError):
                continue
            if not isinstance(d, dict) or "photoTakenTime" not in d and "title" not in d:
                continue
            if d.get("title"):
                by_title.setdefault(d["title"], d)
            base = re.sub(r"(\.supplemental-metadata|\.supplemental-metad.*|\.suppl.*)?(\(\d+\))?\.json$", "", f, flags=re.I)
            by_file[base] = d
        return by_title, by_file

    @staticmethod
    def _sidecar_for(name, by_title, by_file):
        if name in by_file:
            return by_file[name]
        if name in by_title:
            return by_title[name]
        stem, ext = os.path.splitext(name)
        m = re.match(r"^(.*?)(-edited|-bearbeitet|-modifié|-editado)?(\(\d+\))?$", stem, re.I)
        base = (m.group(1) if m else stem) + ext
        for key in (base, base[:46], base[:47], base[:51]):
            if key in by_file:
                return by_file[key]
            if key in by_title:
                return by_title[key]
        for key, d in by_file.items():               # truncated names (Takeout cuts long names)
            if len(key) >= 30 and base.startswith(key):
                return d
        return None

    def scan(self, log):
        assets, by_dir, albums, album_items = {}, {}, [], {}
        takeout = False
        for dirpath, dirs, files in os.walk(self.root):
            dirs[:] = sorted(d for d in dirs if d not in SKIP_DIRS and not d.startswith("."))
            media = [f for f in files if media_type(f)]
            if not media:
                continue
            by_title, by_file = self._sidecars(dirpath, files)
            takeout = takeout or bool(by_title or by_file)
            rel_dir = os.path.relpath(dirpath, self.root)
            album_title = None
            meta = os.path.join(dirpath, "metadata.json")
            if os.path.exists(meta):
                try:
                    with open(meta, encoding="utf-8") as fh:
                        album_title = (json.load(fh) or {}).get("title") or os.path.basename(dirpath)
                    takeout = True
                except (OSError, ValueError):
                    album_title = os.path.basename(dirpath)
            elif self.folders_as_albums and rel_dir != "." and not YEAR_BUCKET.match(os.path.basename(dirpath)):
                album_title = rel_dir.replace(os.sep, " / ")
            ids = []
            for f in sorted(media):
                p = os.path.join(dirpath, f)
                try:
                    st = os.stat(p)
                except OSError:
                    continue
                side = self._sidecar_for(f, by_title, by_file)
                taken = None
                desc = None
                if side:
                    try:
                        taken = int((side.get("photoTakenTime") or {}).get("timestamp") or 0) or None
                    except (TypeError, ValueError):
                        taken = None
                    desc = side.get("description") or None
                title = (side or {}).get("title") or ""
                stem = os.path.splitext(f)[0]
                truncated = len(stem) >= 40 and title.startswith(stem) and media_type(title)
                name = title if truncated else f          # keep real names (e.g. -edited copies); fix only cut-off names
                aid = "f:" + hashlib.sha1(os.path.relpath(p, self.root).encode()).hexdigest()[:24]
                a = make_asset(aid, name, st.st_size, taken, st.st_mtime, description=desc)
                if album_title and YEAR_BUCKET.match(os.path.basename(dirpath)) is None and os.path.exists(meta):
                    a["_in_library"] = True       # Takeout album copies are also library items (dupes collapse by checksum)
                assets[aid] = a
                self._paths[aid] = p
                by_dir.setdefault(dirpath, []).append(a)
                ids.append(aid)
            if album_title:
                albums.append({"id": "fa:" + hashlib.sha1(rel_dir.encode()).hexdigest()[:16], "albumName": album_title,
                               "assetCount": len(ids)})
                album_items[albums[-1]["id"]] = ids
        pair_live_photos(by_dir)
        # album membership should include the hidden video half too (it travels with its photo)
        if takeout:
            log(f"Google Takeout detected: dates from JSON sidecars, {len(albums)} album folders", "info")
        return {"assets": assets, "albums": albums, "album_items": album_items, "takeout": takeout}

    def download(self, iid, path, stop):
        src = self._paths.get(iid)
        if not src:
            raise RuntimeError("File no longer in the folder")
        with open(src, "rb") as fi, open(path, "wb") as fo:
            while True:
                if stop.is_set():
                    raise Stopped()
                chunk = fi.read(4 * 1024 * 1024)
                if not chunk:
                    break
                fo.write(chunk)


# ============================================================================ Nextcloud
class NextcloudSource(FileTreeSource):
    kind = "nextcloud"
    name = "Nextcloud"
    NS = {"d": "DAV:", "oc": "http://owncloud.org/ns", "nc": "http://nextcloud.org/ns"}

    def __init__(self, url, user, password, folder="Photos", verify=True):
        super().__init__()
        self.base = url.rstrip("/")
        self.user = user
        self.folder = "/".join(p for p in (folder or "").split("/") if p.strip())
        self.s = requests.Session()
        self.s.auth = (user, password)
        self.s.verify = verify
        self.files_root = f"{self.base}/remote.php/dav/files/{quote(user, safe='')}"
        self._hrefs = {}

    def label(self):
        return f"{self.user} @ {urlparse(self.base).hostname}"

    def _propfind(self, url, depth, props):
        body = ('<?xml version="1.0"?><d:propfind xmlns:d="DAV:" xmlns:oc="http://owncloud.org/ns" '
                'xmlns:nc="http://nextcloud.org/ns"><d:prop>' + props + '</d:prop></d:propfind>')
        for attempt in range(5):
            try:
                r = self.s.request("PROPFIND", url, data=body, headers={"Depth": str(depth), "Content-Type": "application/xml"},
                                   timeout=300)
            except requests.RequestException:
                time.sleep(3 * (attempt + 1))
                continue
            if r.status_code == 401:
                raise DestinationFatal("Nextcloud rejected the login. Check the username and app password.")
            if r.status_code == 404:
                return []
            if r.status_code == 207:
                return ET.fromstring(r.content).findall("d:response", self.NS)
            time.sleep(3 * (attempt + 1))
        raise RuntimeError(f"Nextcloud PROPFIND failed for {url}")

    def test(self):
        r = self.s.get(f"{self.base}/ocs/v2.php/cloud/user", params={"format": "json"}, headers={"OCS-APIRequest": "true"}, timeout=30)
        if r.status_code == 401:
            raise DestinationFatal("Login failed - check the username and app password")
        r.raise_for_status()
        if not self._propfind(self.files_root + "/" + quote(self.folder), 0, "<d:resourcetype/>") and self.folder:
            raise DestinationFatal(f"Folder '{self.folder}' wasn't found in this Nextcloud account")
        return {"user": r.json()["ocs"]["data"].get("displayname") or self.user}

    def scan(self, log):
        props = ("<d:getcontentlength/><d:getlastmodified/><d:getcontenttype/><d:resourcetype/><oc:fileid/>"
                 "<nc:metadata-photos-original_date_time/><nc:metadata-files-live-photo/>")
        assets, by_dir, fid_to_id, live_links = {}, {}, {}, {}
        queue, n = [self.folder], 0
        root_path = urlparse(self.files_root).path
        while queue:
            rel = queue.pop()
            n += 1
            if n % 25 == 0:
                log(f"Reading Nextcloud folders ({n})", "debug")
            url = self.files_root + ("/" + "/".join(quote(p, safe="") for p in rel.split("/") if p) if rel else "")
            for resp in self._propfind(url, 1, props):
                href = unquote(urlparse(resp.findtext("d:href", namespaces=self.NS) or "").path).rstrip("/")
                path = href[len(unquote(root_path)):].strip("/")
                if path == rel.strip("/"):
                    continue
                name = path.rsplit("/", 1)[-1]
                if resp.find(".//d:resourcetype/d:collection", self.NS) is not None:
                    if name not in SKIP_DIRS and not name.startswith("."):
                        queue.append(path)
                    continue
                if not media_type(name):
                    continue
                size = int(resp.findtext(".//d:getcontentlength", default="0", namespaces=self.NS) or 0)
                lm = resp.findtext(".//d:getlastmodified", namespaces=self.NS)
                try:
                    mtime = datetime.strptime(lm, "%a, %d %b %Y %H:%M:%S %Z").replace(tzinfo=timezone.utc).timestamp() if lm else None
                except ValueError:
                    mtime = None
                taken = None
                odt = resp.findtext(".//nc:metadata-photos-original_date_time", namespaces=self.NS)
                if odt and odt.strip().isdigit():
                    taken = int(odt.strip())
                fid = resp.findtext(".//oc:fileid", namespaces=self.NS)
                aid = "nc:" + (fid or hashlib.sha1(path.encode()).hexdigest()[:20])
                a = make_asset(aid, name, size, taken, mtime, mime=resp.findtext(".//d:getcontenttype", namespaces=self.NS))
                assets[aid] = a
                self._hrefs[aid] = path
                by_dir.setdefault(path.rsplit("/", 1)[0], []).append(a)
                if fid:
                    fid_to_id[fid] = aid
                peer = resp.findtext(".//nc:metadata-files-live-photo", namespaces=self.NS)
                if peer and peer.strip().isdigit():
                    live_links[aid] = peer.strip()
        for aid, peer in live_links.items():        # Nextcloud's own Live Photo links win over name matching
            a, b = assets.get(aid), assets.get(fid_to_id.get(peer, ""))
            if a and b and a["type"] == "IMAGE" and b["type"] == "VIDEO":
                a["livePhotoVideoId"] = b["id"]
                b["visibility"] = "hidden"
        pair_live_photos(by_dir)
        albums, album_items = self._albums(fid_to_id)
        return {"assets": assets, "albums": albums, "album_items": album_items}

    def _albums(self, fid_to_id):
        root = f"{self.base}/remote.php/dav/photos/{quote(self.user, safe='')}/albums"
        albums, items = [], {}
        try:
            resps = self._propfind(root, 1, "<d:resourcetype/><nc:nbItems/>")
        except Exception:
            return [], {}
        root_path = unquote(urlparse(root).path).rstrip("/")
        for resp in resps:
            href = unquote(urlparse(resp.findtext("d:href", namespaces=self.NS) or "").path).rstrip("/")
            if href == root_path:
                continue
            name = href.rsplit("/", 1)[-1]
            ids = []
            for it in self._propfind(f"{root}/{quote(name, safe='')}", 1, "<oc:fileid/><d:getcontentlength/>"):
                fid = it.findtext(".//oc:fileid", namespaces=self.NS)
                if fid and fid in fid_to_id:
                    ids.append(fid_to_id[fid])
            aid = "nca:" + hashlib.sha1(name.encode()).hexdigest()[:16]
            albums.append({"id": aid, "albumName": name, "assetCount": len(ids)})
            items[aid] = ids
        return albums, items

    def download(self, iid, path, stop):
        rel = self._hrefs.get(iid)
        if rel is None:
            raise RuntimeError("File not found in the Nextcloud scan")
        url = self.files_root + "/" + "/".join(quote(p, safe="") for p in rel.split("/") if p)
        with self.s.get(url, stream=True, timeout=600) as r:
            r.raise_for_status()
            with open(path, "wb") as f:
                for chunk in r.iter_content(1024 * 1024):
                    if stop.is_set():
                        raise Stopped()
                    f.write(chunk)


# ============================================================================ Synology Photos
class SynologySource(FileTreeSource):
    kind = "synology"
    name = "Synology Photos"

    def __init__(self, syn):
        """syn: a connected synology.Synology client (reuses its login/2-step handling)."""
        super().__init__()
        self.syn = syn
        self._paths = {}

    def label(self):
        return self.syn.label()

    def test(self):
        info = self.syn.test()
        return {"user": info.get("user"), "albums": info.get("albums")}

    def scan(self, log):
        assets, by_dir, path_to_id = {}, {}, {}
        queue, n = [self.syn.folder], 0
        while queue:
            d = queue.pop()
            n += 1
            if n % 25 == 0:
                log(f"Reading Synology folders ({n})", "debug")
            for name, meta in self._listing(d).items():
                rel = f"{d}/{name}"
                if meta is None:
                    if name not in SKIP_DIRS and not name.startswith("."):
                        queue.append(rel)
                    continue
                if not media_type(name):
                    continue
                size, mtime, crtime = meta
                aid = "syn:" + hashlib.sha1(rel.encode()).hexdigest()[:24]
                a = make_asset(aid, name, size, None, crtime or mtime)
                assets[aid] = a
                self._paths[aid] = "/" + rel.strip("/")
                path_to_id["/" + rel.strip("/").lower()] = aid
                by_dir.setdefault(d, []).append(a)
        pair_live_photos(by_dir)
        folder_names = self._foto_folders(log)
        self._apply_taken_times(folder_names, path_to_id, assets, log)
        albums, album_items = self._albums(path_to_id, folder_names, log)
        return {"assets": assets, "albums": albums, "album_items": album_items}

    def _foto_folders(self, log):
        """Synology Photos personal-space folders: id -> '/2024/07' (empty if not inside /home/Photos)."""
        if not self.syn.albums_supported():
            return {}
        names = {0: "/"}
        try:
            def walk(fid):
                off = 0
                while True:
                    d = self.syn.call("SYNO.Foto.Browse.Folder", "list", id=fid, offset=off, limit=1000, additional="[]")
                    lst = (d.get("data") or {}).get("list", []) if d.get("success") else []
                    for f in lst:
                        names[f["id"]] = f["name"]
                        walk(f["id"])
                    if len(lst) < 1000:
                        break
                    off += 1000
            walk(0)
        except Exception as e:  # noqa
            log(f"Couldn't read Synology Photos folders: {e}", "warn")
            return {}
        return names

    def _apply_taken_times(self, folder_names, path_to_id, assets, log):
        """Use the capture time Synology Photos read from each file's metadata (more reliable than file times)."""
        n = 0
        for fid, fname in folder_names.items():
            off = 0
            while True:
                try:
                    d = self.syn.call("SYNO.Foto.Browse.Item", "list", folder_id=fid, offset=off, limit=1000,
                                      sort_by="filename", sort_direction="asc")
                except RuntimeError:
                    break
                lst = (d.get("data") or {}).get("list", []) if d.get("success") else []
                for it in lst:
                    fs = ("/home/Photos" + fname.rstrip("/") + "/" + it.get("filename", "")).lower()
                    aid = path_to_id.get(fs)
                    t = it.get("time")
                    if aid and isinstance(t, (int, float)) and t > 0:
                        a = assets[aid]
                        a["localDateTime"] = a["fileCreatedAt"] = a["exifInfo"]["dateTimeOriginal"] = iso(t)
                        n += 1
                if len(lst) < 1000:
                    break
                off += 1000
        if n:
            log(f"Capture dates from Synology Photos for {n:,} files", "info")

    def _listing(self, rel):
        out, offset = {}, 0
        while True:
            d = self.syn.call("SYNO.FileStation.List", "list", folder_path="/" + rel.strip("/"), offset=offset, limit=2000,
                              additional=json.dumps(["size", "time"]))
            if not d.get("success"):
                break
            files = d["data"].get("files", [])
            for f in files:
                if f.get("isdir"):
                    out[f["name"]] = None
                else:
                    ad = f.get("additional") or {}
                    t = ad.get("time") or {}
                    out[f["name"]] = (int(ad.get("size") or 0), t.get("mtime"), t.get("crtime"))
            offset += len(files)
            if not files or offset >= d["data"].get("total", 0):
                break
        return out

    def _albums(self, path_to_id, folder_names, log):
        """Synology Photos albums -> asset ids (items map to files via their Photos folder + filename)."""
        if not folder_names:
            return [], {}
        base = self.syn.base.rstrip("/")
        prefix = base[len("/home/Photos"):] if base.lower().startswith("/home/photos") else ""
        albums, items, off = [], {}, 0
        while True:
            d = self.syn.call("SYNO.Foto.Browse.Album", "list", offset=off, limit=500)
            lst = (d.get("data") or {}).get("list", []) if d.get("success") else []
            for al in lst:
                ids, ioff = [], 0
                while True:
                    try:
                        r = self.syn.call("SYNO.Foto.Browse.Item", "list", album_id=al["id"], offset=ioff, limit=1000)
                    except RuntimeError:
                        r = {}
                    if not r.get("success"):           # some DSM versions take the album as 'id'
                        try:
                            r = self.syn.call("SYNO.Foto.Browse.Item", "list", id=al["id"], offset=ioff, limit=1000)
                        except RuntimeError:
                            r = {}
                    its = (r.get("data") or {}).get("list", []) if r.get("success") else []
                    for it in its:
                        fname = folder_names.get(it.get("folder_id"))
                        if fname is None:
                            continue
                        photos_path = (fname.rstrip("/") + "/" + it["filename"])
                        if prefix and not photos_path.lower().startswith(prefix.lower() + "/"):
                            continue
                        fs_path = ("/home/Photos" + photos_path).lower()
                        if fs_path in path_to_id:
                            ids.append(path_to_id[fs_path])
                    if len(its) < 1000:
                        break
                    ioff += 1000
                aid = f"syna:{al['id']}"
                albums.append({"id": aid, "albumName": al.get("name") or "Untitled", "assetCount": len(ids)})
                items[aid] = ids
            if len(lst) < 500:
                break
            off += 500
        return albums, items

    def download(self, iid, path, stop):
        fs = self._paths.get(iid)
        if not fs:
            raise RuntimeError("File not found in the Synology scan")
        if not self.syn.sid:
            self.syn.login()
        info = self.syn.apis.get("SYNO.FileStation.Download", {"path": "entry.cgi", "maxVersion": 2})
        params = {"api": "SYNO.FileStation.Download", "version": min(2, info.get("maxVersion", 2)), "method": "download",
                  "path": json.dumps([fs]), "mode": "download", "_sid": self.syn.sid}
        with self.syn.s.get(f"{self.syn.base_url}/webapi/{info.get('path', 'entry.cgi')}", params=params, stream=True,
                            headers={"X-SYNO-TOKEN": self.syn.token} if self.syn.token else {}, timeout=600) as r:
            if r.status_code != 200 or r.headers.get("content-type", "").startswith("application/json"):
                raise RuntimeError(f"Synology download failed ({r.status_code}): {r.text[:120] if r.status_code != 200 else 'error'}")
            with open(path, "wb") as f:
                for chunk in r.iter_content(1024 * 1024):
                    if stop.is_set():
                        raise Stopped()
                    f.write(chunk)
