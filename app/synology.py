"""Synology Photos destination: File Station uploads into the Photos personal space + Synology Photos albums."""

import collections
import json
import os
import threading
import time
from urllib.parse import urlparse

import requests
from requests_toolbelt.multipart.encoder import MultipartEncoder

from migrator import DestinationFatal, ExistingToken, PartialAdd
from nextcloud import LAYOUTS, FileIndex, _clean, _when

SESSION_ERRORS = {106, 107, 119}      # timeout / duplicate login / sid not found -> log in again
AUTH_ERRORS = {400: "Wrong username or password", 401: "Account disabled", 402: "Permission denied",
               403: "Two-factor code required - enter the current code from your authenticator app",
               404: "Two-factor code is wrong or expired", 406: "Two-factor sign-in must be set up first in DSM",
               407: "Too many failed attempts - this IP is blocked for now", 408: "Password expired - change it in DSM",
               409: "Password expired", 410: "Password must be changed in DSM first"}


class Synology:
    kind = "synology"
    max_sizes = None

    def __init__(self, url, user, password, base="/home/Photos", layout="year/month", verify=True,
                 device_id=None, otp=None, on_device_id=None):
        self.base_url = url.rstrip("/")
        self.user, self.password = user, password
        self.base = "/" + "/".join(_clean(p) for p in (base or "/home/Photos").split("/") if p.strip())
        self.folder = self.base.strip("/")
        self.layout = layout if layout in LAYOUTS else "year/month"
        self.device_id, self.otp, self.on_device_id = device_id, otp, on_device_id
        self.s = requests.Session()
        self.s.verify = verify
        self.sid = self.token = None
        self.apis = {}
        self._auth_lock = threading.Lock()
        self._listings, self._known_dirs = {}, set()
        self._dir_locks = collections.defaultdict(threading.RLock)
        self._foto_folders, self._foto_items, self._album_ids = {}, {}, {}
        self._foto_lock = threading.Lock()

    # ----------------------------------------------------------------- session
    def login(self):
        with self._auth_lock:
            p = {"api": "SYNO.API.Auth", "version": 6, "method": "login", "account": self.user, "passwd": self.password,
                 "session": "webui", "format": "sid", "enable_syno_token": "yes", "enable_device_token": "yes",
                 "device_name": "immich-migrator"}
            if self.otp:
                p["otp_code"] = self.otp
            if self.device_id:
                p["device_id"] = self.device_id
            try:
                r = self.s.post(f"{self.base_url}/webapi/auth.cgi", data=p, timeout=60)
            except requests.RequestException as e:
                raise DestinationFatal(f"Can't reach the Synology NAS: {e}")
            d = r.json() if r.headers.get("content-type", "").startswith("application/json") or r.text.startswith("{") else {}
            if not d.get("success"):
                code = (d.get("error") or {}).get("code")
                raise DestinationFatal(f"Synology sign-in failed: {AUTH_ERRORS.get(code, f'error {code}')}")
            self.sid, self.token = d["data"]["sid"], d["data"].get("synotoken")
            did = d["data"].get("did") or d["data"].get("device_id")
            if did and did != self.device_id:
                self.device_id = did
                if self.on_device_id:
                    self.on_device_id(did)
            self.otp = None                      # one-time code is used once; the device token takes over
            if not self.apis:
                q = self.s.get(f"{self.base_url}/webapi/query.cgi",
                               params={"api": "SYNO.API.Info", "version": 1, "method": "query",
                                       "query": "SYNO.FileStation.,SYNO.Foto."}, timeout=60).json()
                self.apis = q.get("data", {})

    def call(self, api, method, http="get", version=None, retry=True, **params):
        if not self.sid:
            self.login()
        info = self.apis.get(api, {"path": "entry.cgi", "maxVersion": 1})
        q = {"api": api, "method": method, "version": version or info.get("maxVersion", 1), "_sid": self.sid, **params}
        headers = {"X-SYNO-TOKEN": self.token} if self.token else {}
        url = f"{self.base_url}/webapi/{info.get('path', 'entry.cgi')}"
        delay = 3
        r = None
        for attempt in range(6):
            try:
                r = (self.s.post(url, data=q, headers=headers, timeout=300) if http == "post"
                     else self.s.get(url, params=q, headers=headers, timeout=300))
            except requests.RequestException as e:
                if attempt == 5:
                    raise RuntimeError(f"Synology unreachable: {e}")
                time.sleep(delay)
                delay = min(delay * 2, 60)
                continue
            if r.status_code >= 500:
                time.sleep(delay)
                delay = min(delay * 2, 60)
                continue
            d = r.json()
            if not d.get("success") and (d.get("error") or {}).get("code") in SESSION_ERRORS and retry:
                self.sid = None
                self.login()
                q["_sid"] = self.sid
                headers = {"X-SYNO-TOKEN": self.token} if self.token else {}
                retry = False
                continue
            return d
        raise RuntimeError(f"Synology request failed after retries ({api}.{method}, HTTP {getattr(r, 'status_code', '?')})")

    # ----------------------------------------------------------------- info
    def test(self):
        self.login()
        d = self.call("SYNO.FileStation.List", "getinfo", path=json.dumps([self.base]), additional=json.dumps(["real_path"]))
        f = ((d.get("data") or {}).get("files") or [{}])[0]
        if not d.get("success") or f.get("code"):
            raise DestinationFatal(f"Folder {self.base} isn't reachable for {self.user}. For Synology Photos' personal space "
                                   f"use /home/Photos (needs the User Home service enabled in DSM).")
        me = self.call("SYNO.Foto.UserInfo", "me")
        name = ((me.get("data") or {}).get("name")) or self.user
        return {"user": name, "photos": bool(me.get("success")), "albums": self.albums_supported()}

    def albums_supported(self):
        return self.base.rstrip("/").lower() == "/home/photos" or self.base.lower().startswith("/home/photos/")

    def label(self):
        return f"{self.user} @ {urlparse(self.base_url).hostname}"

    # ----------------------------------------------------------------- folders
    def _listing(self, rel):
        path = "/" + rel.strip("/")
        with self._dir_locks[rel]:
            if rel in self._listings:
                return self._listings[rel]
            names, offset = {}, 0
            while True:
                d = self.call("SYNO.FileStation.List", "list", folder_path=path, offset=offset, limit=2000,
                              additional=json.dumps(["size"]))
                if not d.get("success"):
                    break                          # folder doesn't exist (yet)
                files = d["data"].get("files", [])
                for f in files:
                    names[f["name"]] = -1 if f.get("isdir") else int((f.get("additional") or {}).get("size") or 0)
                offset += len(files)
                if not files or offset >= d["data"].get("total", 0):
                    break
            self._listings[rel] = names
            return names

    def target_dir(self, a):
        d = _when(a)
        sub = ""
        if self.layout != "flat":
            sub = "Unknown date" if not d else (f"{d.year}" if self.layout == "year" else f"{d.year}/{d.month:02d}")
        return "/".join(p for p in (self.folder, sub) if p)


    @staticmethod
    def _pick(a, size, listing):
        name = _clean(a.get("originalFileName") or a["id"])
        stem, ext = os.path.splitext(name)
        for cand in (name, f"{stem}_{a['id'][:8]}{ext}", f"{stem}_{a['id']}{ext}"):
            if cand not in listing:
                return cand, False
            if size and listing[cand] == size:
                return cand, True
        return f"{stem}_{int(time.time() * 1000)}{ext}", False

    def existing(self, a):
        size = (a.get("exifInfo") or {}).get("fileSizeInByte")
        if not size:
            return None
        d = self.target_dir(a)
        with self._dir_locks[d]:
            name, there = self._pick(a, size, self._listing(d))
        return f"{d}/{name}" if there else None

    # ----------------------------------------------------------------- upload
    def upload(self, path, a):
        size = os.path.getsize(path)
        d = self.target_dir(a)
        with self._dir_locks[d]:
            listing = self._listing(d)
            name, there = self._pick(a, size, listing)
            rel = f"{d}/{name}"
            if there:
                return ExistingToken(rel)
            listing[name] = -2
        try:
            self._send(path, d, name, a)
        except Exception:
            with self._dir_locks[d]:
                listing.pop(name, None)
            raise
        with self._dir_locks[d]:
            listing[name] = size
        return rel

    def _send(self, path, d, name, a):
        if not self.sid:
            self.login()
        info = self.apis.get("SYNO.FileStation.Upload", {"path": "entry.cgi", "maxVersion": 2})
        when = _when(a)
        delay = 5
        for attempt in range(6):
            with open(path, "rb") as f:
                fields = {"path": "/" + d.strip("/"), "create_parents": "true", "overwrite": "false"}
                if when:
                    ms = str(int(when.timestamp() * 1000))
                    fields.update(mtime=ms, crtime=ms)
                fields["file"] = (name, f, a.get("originalMimeType") or "application/octet-stream")
                enc = MultipartEncoder(fields=fields)
                try:
                    r = self.s.post(f"{self.base_url}/webapi/{info.get('path', 'entry.cgi')}",
                                    params={"api": "SYNO.FileStation.Upload", "version": min(2, info.get("maxVersion", 2)),
                                            "method": "upload", "_sid": self.sid},
                                    data=enc, headers={"Content-Type": enc.content_type,
                                                       **({"X-SYNO-TOKEN": self.token} if self.token else {})},
                                    timeout=3600)
                except requests.RequestException as e:
                    if attempt == 5:
                        raise RuntimeError(f"Upload failed: {e}")
                    time.sleep(delay)
                    delay = min(delay * 2, 120)
                    continue
            if r.status_code in (408, 429) or r.status_code >= 500:
                time.sleep(delay)
                delay = min(delay * 2, 120)
                continue
            try:
                res = r.json()
            except ValueError:
                raise RuntimeError(f"Upload failed ({r.status_code})")
            if res.get("success"):
                return
            code = (res.get("error") or {}).get("code")
            if code in SESSION_ERRORS:
                self.sid = None
                self.login()
                continue
            if code == 414:
                return                                 # already exists (race) - fine
            if code in (416, 1805):
                raise DestinationFatal("The Synology volume is out of space")
            raise RuntimeError(f"Upload failed (Synology error {code})")
        raise RuntimeError("Upload failed after retries")

    def batch_create(self, items):
        return [{"uploadToken": t, "mediaItem": {"id": t}} for t, _, _ in items]

    # ----------------------------------------------------------------- organize mode
    def build_index(self, progress=None):
        idx = FileIndex()
        queue, n = [self.folder], 0
        while queue:
            d = queue.pop()
            n += 1
            if progress and (n == 1 or n % 25 == 0):
                progress(n, idx.count)
            for name, size in self._listing(d).items():
                if name.startswith("@eaDir") or name.startswith("#recycle"):
                    continue
                rel = f"{d}/{name}"
                if size == -1:
                    queue.append(rel)
                else:
                    idx.add(name, size, rel)
        idx.folders = n
        return idx

    # ----------------------------------------------------------------- albums (Synology Photos)
    def _foto_folder_id(self, foto_path):
        """Synology Photos folder id for a personal-space path like '/2024/07' (0 = root)."""
        if foto_path in ("", "/"):
            return 0
        if foto_path in self._foto_folders:
            return self._foto_folders[foto_path]
        parent_path = foto_path.rsplit("/", 1)[0] or "/"
        parent = self._foto_folder_id(parent_path)
        if parent is None:
            return None
        offset = 0
        while True:
            d = self.call("SYNO.Foto.Browse.Folder", "list", id=parent, offset=offset, limit=1000, additional="[]")
            lst = (d.get("data") or {}).get("list", []) if d.get("success") else []
            for f in lst:
                self._foto_folders[f["name"]] = f["id"]
            if len(lst) < 1000:
                break
            offset += 1000
        return self._foto_folders.get(foto_path)

    def _foto_item_ids(self, folder_id, refresh=False):
        if folder_id in self._foto_items and not refresh:
            return self._foto_items[folder_id]
        ids, offset = {}, 0
        while True:
            d = self.call("SYNO.Foto.Browse.Item", "list", folder_id=folder_id, offset=offset, limit=1000,
                          sort_by="filename", sort_direction="asc")
            lst = (d.get("data") or {}).get("list", []) if d.get("success") else []
            for it in lst:
                ids[it["filename"]] = it["id"]
            if len(lst) < 1000:
                break
            offset += 1000
        self._foto_items[folder_id] = ids
        return ids

    def _item_id(self, rel, refresh=False):
        rel = "/" + rel.strip("/")
        base = self.base.rstrip("/")
        if not rel.lower().startswith(base.lower() + "/"):
            return None
        within = rel[len(base):]                         # '/2024/07/IMG_1.HEIC' relative to Photos root
        home_photos = "/home/photos"
        prefix = base[len(home_photos):] if base.lower().startswith(home_photos) else ""
        foto_path = (prefix + within).rsplit("/", 1)[0] or "/"
        fname = within.rsplit("/", 1)[1]
        with self._foto_lock:
            fid = self._foto_folder_id(foto_path)
            if fid is None and refresh:
                self._foto_folders.pop(foto_path, None)
                fid = self._foto_folder_id(foto_path)
            if fid is None:
                return None
            return self._foto_item_ids(fid, refresh).get(fname)

    def create_album(self, title):
        if not self.albums_supported():
            raise RuntimeError("Albums need the folder to be inside /home/Photos (Synology Photos personal space)")
        return _clean(title)[:255]

    def _find_album(self, name):
        if name in self._album_ids:
            return self._album_ids[name]
        offset = 0
        while True:
            d = self.call("SYNO.Foto.Browse.Album", "list", offset=offset, limit=500)
            lst = (d.get("data") or {}).get("list", []) if d.get("success") else []
            for al in lst:
                if al.get("type", "normal") == "normal" or "type" not in al:
                    self._album_ids.setdefault(al.get("name"), al.get("id"))
            if len(lst) < 500:
                break
            offset += 500
        return self._album_ids.get(name)

    def add_to_album(self, album, paths, wait_for_index=True):
        ids, missing = {}, []
        for rel in paths:
            iid = self._item_id(rel)
            if iid:
                ids[rel] = iid
            else:
                missing.append(rel)
        if missing and wait_for_index:                 # freshly uploaded files may still be indexing
            for _ in range(6):
                time.sleep(10)
                with self._foto_lock:
                    self._foto_items.clear()
                still = []
                for rel in missing:
                    iid = self._item_id(rel, refresh=True)
                    if iid:
                        ids[rel] = iid
                    else:
                        still.append(rel)
                missing = still
                if not missing:
                    break
        if ids:
            aid = self._find_album(album)
            item = json.dumps(list(ids.values()))
            if aid is None:
                d = self.call("SYNO.Foto.Browse.NormalAlbum", "create", http="post", version=1,
                              name=json.dumps(album), item=item)
                if not d.get("success"):
                    raise RuntimeError(f"Couldn't create album '{album}' (Synology error {(d.get('error') or {}).get('code')})")
                self._album_ids[album] = d["data"]["album"]["id"]
            else:
                d = self.call("SYNO.Foto.Browse.NormalAlbum", "add_item", http="post", version=1, id=aid, item=item)
                if not d.get("success"):
                    raise RuntimeError(f"Couldn't add photos to album '{album}' (Synology error {(d.get('error') or {}).get('code')})")
        if missing:
            raise PartialAdd(set(ids), f"{len(missing)} photo(s) aren't indexed by Synology Photos yet - "
                                       f"they'll be added on the next run")
