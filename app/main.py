"""immich2gphotos web app - FastAPI backend (multiple migration jobs)."""

import asyncio
import base64
import datetime
import re
import hashlib
import json
import os
import secrets
import shutil
import threading
import uuid
from urllib.parse import parse_qs, quote, urlparse

from fastapi import FastAPI, HTTPException, Request, UploadFile
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse, RedirectResponse, Response
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import Flow

import time

from migrator import SCOPES, DestinationFatal, GPhotos, Immich, Migrator, count_library
from nextcloud import LAYOUTS, Nextcloud
from synology import Synology
from sources import FolderSource, NextcloudSource, SynologySource

SOURCE_NAMES = {"immich": "Immich", "nextcloud": "Nextcloud", "synology": "Synology Photos", "folder": "Folder / Takeout"}

DATA = os.environ.get("DATA_DIR", "/data")
# Optional env overrides - everything can be configured in the UI.
ENV_PUBLIC_URL = os.environ.get("PUBLIC_URL", "").rstrip("/")
ENV_PASSWORD = os.environ.get("APP_PASSWORD", "")
ENV_IMMICH_URL = os.environ.get("IMMICH_URL", "").rstrip("/")
ENV_IMMICH_KEY = os.environ.get("IMMICH_API_KEY", "")

SETTINGS = os.path.join(DATA, "settings.json")
CLIENT_SECRET = os.path.join(DATA, "client_secret.json")
JOBS_DIR = os.path.join(DATA, "jobs")
LOOPBACK_REDIRECT = "http://localhost:8080/oauth/callback"
OAUTH_SCOPES = SCOPES + ["openid", "https://www.googleapis.com/auth/userinfo.email"]

os.makedirs(JOBS_DIR, exist_ok=True)
os.environ["OAUTHLIB_INSECURE_TRANSPORT"] = "1"   # Google itself enforces https (except localhost)
os.environ["OAUTHLIB_RELAX_TOKEN_SCOPE"] = "1"

app = FastAPI(title="immich2gphotos")
HERE = os.path.dirname(os.path.abspath(__file__))
_flows, _flock = {}, threading.Lock()


# ----------------------------------------------------------------------------- json helpers
def read_json(path, default):
    try:
        with open(path) as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return default


def write_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=2)
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)


def load_settings():
    return read_json(SETTINGS, {})


def save_settings(s):
    write_json(SETTINGS, s)


# ----------------------------------------------------------------------------- jobs
class Job:
    def __init__(self, jid):
        self.id = jid
        self.dir = os.path.join(JOBS_DIR, jid)
        os.makedirs(self.dir, exist_ok=True)
        self.cfg_path = os.path.join(self.dir, "config.json")
        self.token_path = os.path.join(self.dir, "token.json")
        self.counts_path = os.path.join(self.dir, "counts.json")
        self.migrator = Migrator(self.dir)
        self.counts = read_json(self.counts_path, {"status": "none"})
        if self.counts.get("status") == "running":
            self.counts = {"status": "none"}

    def start_count(self):
        if self.counts.get("status") == "running":
            return
        immich = self.source()
        self.counts = {"status": "running", "started": time.time()}

        def run():
            try:
                c = count_library(immich)
                self.counts = {"status": "done", "at": time.time(), **c}
                write_json(self.counts_path, self.counts)
            except Exception as e:  # noqa
                self.counts = {"status": "error", "error": str(e)[:300]}
        threading.Thread(target=run, daemon=True).start()

    @property
    def cfg(self):
        return read_json(self.cfg_path, {})

    def save(self, cfg):
        write_json(self.cfg_path, cfg)

    def update(self, **kw):
        c = self.cfg
        c.update(kw)
        self.save(c)

    def creds(self):
        if not os.path.exists(self.token_path):
            return None
        try:
            return Credentials.from_authorized_user_file(self.token_path, OAUTH_SCOPES)
        except Exception:
            return None

    def save_creds(self, creds):
        with open(self.token_path, "w") as f:
            f.write(creds.to_json())
        os.chmod(self.token_path, 0o600)

    @property
    def dest(self):
        return self.cfg.get("dest", "google")

    def nextcloud(self):
        c = self.cfg
        if not (c.get("nc_url") and c.get("nc_user") and c.get("nc_pass")):
            raise HTTPException(400, "Nextcloud URL, username and app password are not set for this migration")
        return Nextcloud(c["nc_url"], c["nc_user"], c["nc_pass"], c.get("nc_folder", "Photos"),
                         c.get("nc_layout", "year/month"), verify=c.get("nc_verify_tls", True))

    def synology(self, otp=None):
        c = self.cfg
        if not (c.get("syn_url") and c.get("syn_user") and c.get("syn_pass")):
            raise HTTPException(400, "Synology URL, username and password are not set for this migration")
        return Synology(c["syn_url"], c["syn_user"], c["syn_pass"], c.get("syn_folder", "/home/Photos"),
                        c.get("syn_layout", "year/month"), verify=c.get("syn_verify_tls", True),
                        device_id=c.get("syn_did"), otp=otp, on_device_id=lambda did: self.update(syn_did=did))

    def destination(self):
        """A connected file/photo destination object for real runs (not Google)."""
        if self.dest == "nextcloud":
            return self.nextcloud()
        if self.dest == "synology":
            return self.synology()
        return None

    def dest_connected(self):
        if self.dest == "nextcloud":
            return bool(self.cfg.get("nc_ok"))
        if self.dest == "synology":
            return bool(self.cfg.get("syn_ok"))
        creds = self.creds()
        return bool(creds and creds.refresh_token)

    def dest_label(self):
        c = self.cfg
        if self.dest == "nextcloud":
            if not c.get("nc_url"):
                return "Nextcloud – not set up"
            return f"{c.get('nc_user')} @ {urlparse(c['nc_url']).hostname}"
        if self.dest == "synology":
            if not c.get("syn_url"):
                return "Synology Photos – not set up"
            return f"{c.get('syn_user')} @ {urlparse(c['syn_url']).hostname}"
        return c.get("google_email") or ("Google connected" if self.dest_connected() else "No Google account")

    def immich(self):
        c = self.cfg
        if not c.get("immich_url") or not c.get("immich_key"):
            raise HTTPException(400, "Immich URL and API key are not set for this migration")
        return Immich(c["immich_url"], c["immich_key"], verify=c.get("verify_tls", True))

    @property
    def src(self):
        return self.cfg.get("source", "immich")

    def source(self, otp=None):
        """The configured source (Immich, Nextcloud, Synology Photos or a mounted folder)."""
        c, t = self.cfg, self.src
        if t == "nextcloud":
            if not (c.get("src_nc_url") and c.get("src_nc_user") and c.get("src_nc_pass")):
                raise HTTPException(400, "Nextcloud source URL, username and app password are not set")
            return NextcloudSource(c["src_nc_url"], c["src_nc_user"], c["src_nc_pass"], c.get("src_nc_folder", "Photos"),
                                   verify=c.get("src_nc_verify_tls", True))
        if t == "synology":
            if not (c.get("src_syn_url") and c.get("src_syn_user") and c.get("src_syn_pass")):
                raise HTTPException(400, "Synology source address, username and password are not set")
            syn = Synology(c["src_syn_url"], c["src_syn_user"], c["src_syn_pass"], c.get("src_syn_folder", "/home/Photos"),
                           verify=c.get("src_syn_verify_tls", True), device_id=c.get("src_syn_did"), otp=otp,
                           on_device_id=lambda did: self.update(src_syn_did=did))
            return SynologySource(syn)
        if t == "folder":
            return FolderSource(c.get("src_folder_path") or "/import", bool(c.get("src_folder_albums")))
        return self.immich()

    def source_configured(self):
        c, t = self.cfg, self.src
        if t == "immich":
            return bool(c.get("immich_url") and c.get("immich_key"))
        return bool(c.get("src_ok"))

    def source_label(self):
        c, t = self.cfg, self.src
        if t == "nextcloud" and c.get("src_nc_url"):
            return f"{c.get('src_nc_user')} @ {urlparse(c['src_nc_url']).hostname}"
        if t == "synology" and c.get("src_syn_url"):
            return f"{c.get('src_syn_user')} @ {urlparse(c['src_syn_url']).hostname}"
        if t == "folder":
            return c.get("src_folder_path") or "/import"
        if t == "immich" and c.get("immich_url"):
            return urlparse(c["immich_url"]).netloc
        return f"{SOURCE_NAMES[t]} – not set up"

    def summary(self):
        c, m = self.cfg, self.migrator.snapshot()
        st = m["stats"]
        return {"id": self.id, "name": c.get("name", "Migration"), "created": c.get("created", 0),
                "immich_url": c.get("immich_url", ""), "google_email": c.get("google_email", ""),
                "dest": self.dest, "dest_label": self.dest_label(),
                "source": self.src, "source_label": self.source_label(),
                "schedule_on": bool((c.get("schedule") or {}).get("enabled")), "next_run": c.get("next_run"),
                "last_sync": c.get("last_sync"),
                "google_connected": self.dest_connected(),
                "phase": m["phase"], "running": m["running"],
                "total": m["total"] if m.get("kind") != "live" else sum(v for k, v in st.items() if k in ("done", "existing", "dup", "skipped", "error", "missing")),
                "done": st.get("done", 0) + st.get("dup", 0) + st.get("skipped", 0),
                "errors": st.get("error", 0)}


JOBS = {}
_jobs_lock = threading.Lock()


def new_job(name, **cfg):
    import time
    jid = uuid.uuid4().hex[:8]
    job = Job(jid)
    base = {"name": name, "created": time.time(), "immich_url": ENV_IMMICH_URL,
            "immich_key": ENV_IMMICH_KEY, "verify_tls": True}
    base.update({k: v for k, v in cfg.items() if v is not None})
    job.save(base)
    with _jobs_lock:
        JOBS[jid] = job
    return job


def get_job(jid) -> Job:
    job = JOBS.get(jid)
    if not job:
        raise HTTPException(404, "Migration not found")
    return job


def upgrade_legacy_layout():
    """v1 kept one migration at /data/{config.json,token.json,state.db}. Move it into a job."""
    old_cfg, old_tok, old_db = (os.path.join(DATA, n) for n in ("config.json", "token.json", "state.db"))
    if not any(os.path.exists(p) for p in (old_cfg, old_tok, old_db)):
        return
    cfg = read_json(old_cfg, {})
    s = load_settings()
    for k in ("public_url", "password_hash"):
        if cfg.get(k) and not s.get(k):
            s[k] = cfg[k]
    save_settings(s)
    import time
    jid = uuid.uuid4().hex[:8]
    jdir = os.path.join(JOBS_DIR, jid)
    os.makedirs(jdir, exist_ok=True)
    write_json(os.path.join(jdir, "config.json"), {
        "name": "Migration 1", "created": time.time(),
        "immich_url": cfg.get("immich_url") or ENV_IMMICH_URL,
        "immich_key": cfg.get("immich_key") or ENV_IMMICH_KEY,
        "verify_tls": cfg.get("verify_tls", True)})
    if os.path.exists(old_tok):
        shutil.move(old_tok, os.path.join(jdir, "token.json"))
    if os.path.exists(old_db):
        shutil.move(old_db, os.path.join(jdir, "state.db"))
    if os.path.exists(old_cfg):
        os.remove(old_cfg)


def load_jobs():
    upgrade_legacy_layout()
    for jid in sorted(os.listdir(JOBS_DIR)):
        if os.path.isdir(os.path.join(JOBS_DIR, jid)):
            JOBS[jid] = Job(jid)


load_jobs()


# ----------------------------------------------------------------------------- auth
def hash_pw(pw, salt=None):
    salt = salt or secrets.token_hex(16)
    h = hashlib.pbkdf2_hmac("sha256", pw.encode(), bytes.fromhex(salt), 200_000).hex()
    return f"{salt}${h}"


def check_pw(pw, stored):
    try:
        return secrets.compare_digest(hash_pw(pw, stored.split("$", 1)[0]), stored)
    except Exception:
        return False


SESSION_COOKIE = "i2g_session"
PUBLIC_PATHS = ("/login", "/api/login", "/api/logout", "/oauth/callback", "/healthz")
_fails = {}            # ip -> (count, first_fail_ts)


def password_fingerprint():
    """Changes whenever the password changes, so old sessions stop working."""
    if ENV_PASSWORD:
        return hashlib.sha256(("env:" + ENV_PASSWORD).encode()).hexdigest()
    return load_settings().get("password_hash")


def session_secret():
    s = load_settings()
    if not s.get("session_secret"):
        s["session_secret"] = secrets.token_hex(32)
        save_settings(s)
    return s["session_secret"]


def make_session(days):
    exp = int(time.time() + days * 86400)
    sig = hashlib.sha256(f"{session_secret()}|{password_fingerprint()}|{exp}".encode()).hexdigest()
    return f"{exp}.{sig}"


def valid_session(tok):
    try:
        exp, sig = tok.split(".", 1)
        if int(exp) < time.time():
            return False
        want = hashlib.sha256(f"{session_secret()}|{password_fingerprint()}|{exp}".encode()).hexdigest()
        return secrets.compare_digest(sig, want)
    except Exception:
        return False


def password_ok(pw):
    return secrets.compare_digest(pw, ENV_PASSWORD) if ENV_PASSWORD else check_pw(pw, load_settings().get("password_hash") or "")


def set_session_cookie(request, resp, remember=True):
    days = 30 if remember else 1
    secure = request.url.scheme == "https" or request.headers.get("x-forwarded-proto") == "https"
    resp.set_cookie(SESSION_COOKIE, make_session(days), max_age=days * 86400 if remember else None,
                    httponly=True, samesite="lax", secure=secure, path="/")


@app.middleware("http")
async def require_login(request: Request, call_next):
    if password_fingerprint() and request.url.path not in PUBLIC_PATHS:
        ok = valid_session(request.cookies.get(SESSION_COOKIE, ""))
        hdr = request.headers.get("authorization", "")
        if not ok and hdr.startswith("Basic "):          # still works for scripts / curl
            try:
                ok = password_ok(base64.b64decode(hdr[6:]).decode().split(":", 1)[1])
            except Exception:
                ok = False
        if not ok:
            if request.url.path.startswith("/api/") or request.method != "GET":
                return JSONResponse({"detail": "Sign in required", "login": True}, status_code=401)
            nxt = request.url.path + (("?" + request.url.query) if request.url.query else "")
            return RedirectResponse("/login" + ("" if nxt == "/" else "?next=" + quote(nxt)), status_code=303)
    return await call_next(request)


@app.get("/login")
def login_page():
    if not password_fingerprint():
        return RedirectResponse("/", status_code=303)
    return FileResponse(os.path.join(HERE, "static", "login.html"), headers={"Cache-Control": "no-store"})


@app.post("/api/login")
async def login(request: Request):
    body = await request.json()
    ip = request.headers.get("x-forwarded-for", request.client.host if request.client else "?").split(",")[0].strip()
    n, first = _fails.get(ip, (0, time.time()))
    if time.time() - first > 900:
        n, first = 0, time.time()
    if n >= 8:
        wait = int(900 - (time.time() - first)) // 60 + 1
        raise HTTPException(429, f"Too many wrong attempts. Try again in {wait} min.")
    if not password_fingerprint():
        return {"ok": True}
    if not password_ok(body.get("password") or ""):
        _fails[ip] = (n + 1, first)
        await asyncio.sleep(0.6)
        left = 8 - (n + 1)
        raise HTTPException(401, "That password isn't right." + (f" {left} tries left." if left <= 3 else ""))
    _fails.pop(ip, None)
    resp = JSONResponse({"ok": True})
    set_session_cookie(request, resp, bool(body.get("remember", True)))
    return resp


@app.post("/api/logout")
def logout():
    resp = JSONResponse({"ok": True})
    resp.delete_cookie(SESSION_COOKIE, path="/")
    return resp


# ----------------------------------------------------------------------------- oauth helpers
def public_url(request: Request):
    return (ENV_PUBLIC_URL or load_settings().get("public_url") or str(request.base_url)).rstrip("/")


def oauth_mode(request: Request):
    u = urlparse(public_url(request))
    return "direct" if u.scheme == "https" or u.hostname in ("localhost", "127.0.0.1") else "paste"


def redirect_uri(request: Request):
    return LOOPBACK_REDIRECT if oauth_mode(request) == "paste" else public_url(request) + "/oauth/callback"


def client_secret_type():
    data = read_json(CLIENT_SECRET, None)
    return next(iter(data), None) if data else None


def email_from_creds(creds):
    try:
        payload = creds.id_token.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        return json.loads(base64.urlsafe_b64decode(payload)).get("email", "")
    except Exception:
        return ""


def finish_oauth(jid, flow, query):
    flow.fetch_token(authorization_response=f"{flow.redirect_uri}?{query}")
    job = get_job(jid)
    job.save_creds(flow.credentials)
    job.update(google_email=email_from_creds(flow.credentials))


# ----------------------------------------------------------------------------- global routes
@app.get("/healthz")
def healthz():
    return {"ok": True, "running": sum(j.migrator.running for j in JOBS.values())}


@app.get("/")
def index():
    return FileResponse(os.path.join(HERE, "static", "index.html"))


@app.get("/api/state")
def state(request: Request):
    s = load_settings()
    return {
        "settings": {"public_url": ENV_PUBLIC_URL or s.get("public_url", ""),
                     "public_url_locked": bool(ENV_PUBLIC_URL),
                     "password_set": bool(ENV_PASSWORD or s.get("password_hash")),
                     "password_locked": bool(ENV_PASSWORD)},
        "google": {"client_secret": client_secret_type(), "redirect_uri": redirect_uri(request),
                   "mode": oauth_mode(request), "app_url": public_url(request)},
        "jobs": sorted((j.summary() for j in JOBS.values()), key=lambda x: x["created"]),
    }


@app.post("/api/settings")
async def set_settings(request: Request):
    body = await request.json()
    s = load_settings()
    if "public_url" in body and not ENV_PUBLIC_URL:
        url = (body["public_url"] or "").strip().rstrip("/")
        if url and not url.startswith(("http://", "https://")):
            raise HTTPException(400, "Public URL must start with http:// or https://")
        s["public_url"] = url
    if body.get("new_password") and not ENV_PASSWORD:
        if len(body["new_password"]) < 8:
            raise HTTPException(400, "Password must be at least 8 characters")
        s["password_hash"] = hash_pw(body["new_password"])
    if body.get("remove_password") and not ENV_PASSWORD:
        s.pop("password_hash", None)
    save_settings(s)
    resp = JSONResponse({"ok": True})
    if body.get("new_password") and not ENV_PASSWORD:
        set_session_cookie(request, resp)        # keep this browser signed in with the new password
    return resp


@app.post("/api/google/client-secret")
async def upload_client_secret(file: UploadFile):
    raw = await file.read()
    try:
        data = json.loads(raw)
        kind = next(iter(data))
        assert kind in ("web", "installed") and data[kind].get("client_id")
    except Exception:
        raise HTTPException(400, "Not a valid Google OAuth client JSON")
    with open(CLIENT_SECRET, "wb") as f:
        f.write(raw)
    os.chmod(CLIENT_SECRET, 0o600)
    return {"ok": True, "type": kind}


@app.get("/oauth/callback")
def oauth_callback(request: Request, state: str = "", error: str = ""):
    with _flock:
        entry = _flows.pop(state, None)
    jq = f"job={entry[0]}&" if entry else ""
    if error:
        return RedirectResponse(f"/?{jq}google_error={error}")
    if not entry:
        return RedirectResponse("/?google_error=session_expired")
    try:
        finish_oauth(entry[0], entry[1], request.url.query)
    except Exception as e:
        return RedirectResponse(f"/?{jq}google_error={str(e)[:100]}")
    return RedirectResponse(f"/?{jq}google=connected")


@app.post("/api/google/complete")
async def google_complete(request: Request):
    """Paste mode: the user pastes the http://localhost:8080/oauth/callback?... URL."""
    query = urlparse(((await request.json()).get("url") or "").strip()).query
    params = parse_qs(query)
    if "error" in params:
        raise HTTPException(400, f"Google returned: {params['error'][0]}")
    if "code" not in params or "state" not in params:
        raise HTTPException(400, "That doesn't look like the callback URL - copy the whole address bar")
    with _flock:
        entry = _flows.pop(params["state"][0], None)
    if not entry:
        raise HTTPException(400, "Sign-in session expired or already used - click Connect again")
    try:
        finish_oauth(entry[0], entry[1], query)
    except Exception as e:
        raise HTTPException(400, f"Token exchange failed: {e}")
    return {"ok": True, "job": entry[0]}


# ----------------------------------------------------------------------------- job routes
@app.post("/api/jobs")
async def create_job(request: Request):
    body = await request.json()
    name = (body.get("name") or "").strip() or f"Migration {len(JOBS) + 1}"
    src = JOBS.get(body.get("copy_from") or "")
    extra = {}
    if src:   # reuse Immich connection from another migration
        c = src.cfg
        extra = {k: c.get(k) for k in ("immich_url", "immich_key", "verify_tls")}
    extra["dest"] = body.get("dest") if body.get("dest") in ("nextcloud", "synology") else "google"
    extra["source"] = body.get("source") if body.get("source") in SOURCE_NAMES else "immich"
    if src and src.src == extra["source"] and extra["source"] != "immich":
        extra.update({k: v for k, v in src.cfg.items() if k.startswith("src_")})
    return {"id": new_job(name[:80], **extra).id}


@app.get("/api/jobs/{jid}")
def job_state(jid: str):
    job = get_job(jid)
    c = job.cfg
    key = c.get("immich_key", "")
    creds = job.creds()
    return {"id": jid, "name": c.get("name", ""),
            "immich_url": c.get("immich_url", ""), "immich_key_set": bool(key),
            "immich_key_hint": ("•" * 6 + key[-4:]) if key else "",
            "verify_tls": c.get("verify_tls", True),
            "google_connected": bool(creds and creds.refresh_token),
            "google_email": c.get("google_email", ""),
            "dest": job.dest, "dest_label": job.dest_label(), "dest_connected": job.dest_connected(),
            "source": job.src, "source_label": job.source_label(), "source_ok": job.source_configured(),
            "src": {"nc_url": c.get("src_nc_url", ""), "nc_user": c.get("src_nc_user", ""), "nc_pass_set": bool(c.get("src_nc_pass")),
                    "nc_folder": c.get("src_nc_folder", "Photos"), "nc_verify_tls": c.get("src_nc_verify_tls", True),
                    "syn_url": c.get("src_syn_url", ""), "syn_user": c.get("src_syn_user", ""), "syn_pass_set": bool(c.get("src_syn_pass")),
                    "syn_folder": c.get("src_syn_folder", "/home/Photos"), "syn_verify_tls": c.get("src_syn_verify_tls", True),
                    "syn_device_saved": bool(c.get("src_syn_did")),
                    "folder_path": c.get("src_folder_path", "/import"), "folder_albums": bool(c.get("src_folder_albums")),
                    "info": c.get("src_info", {})},
            "has_progress": bool(job.migrator.state.stats()),
            "nextcloud": {"url": c.get("nc_url", ""), "user": c.get("nc_user", ""),
                          "pass_set": bool(c.get("nc_pass")), "folder": c.get("nc_folder", "Photos"),
                          "layout": c.get("nc_layout", "year/month"), "verify_tls": c.get("nc_verify_tls", True),
                          "ok": bool(c.get("nc_ok")), "info": c.get("nc_info", {}), "layouts": LAYOUTS},
            "synology": {"url": c.get("syn_url", ""), "user": c.get("syn_user", ""), "pass_set": bool(c.get("syn_pass")),
                         "folder": c.get("syn_folder", "/home/Photos"), "layout": c.get("syn_layout", "year/month"),
                         "verify_tls": c.get("syn_verify_tls", True), "ok": bool(c.get("syn_ok")),
                         "info": c.get("syn_info", {}), "device_saved": bool(c.get("syn_did")), "layouts": LAYOUTS},
            "options": c.get("options", {}),
            "schedule": c.get("schedule") or {"enabled": False, "mode": "interval", "hours": 6, "time": "03:00", "incremental": True},
            "next_run": c.get("next_run") if (c.get("schedule") or {}).get("enabled") else None,
            "last_sync": c.get("last_sync"), "sched_error": c.get("sched_error", ""),
            "counts": job.counts,
            "migration": job.migrator.snapshot()}


@app.post("/api/jobs/{jid}/count")
def job_count(jid: str):
    get_job(jid).start_count()
    return {"ok": True}


@app.post("/api/jobs/{jid}/config")
async def job_config(jid: str, request: Request):
    job, body = get_job(jid), await request.json()
    c = job.cfg
    if "name" in body and body["name"].strip():
        c["name"] = body["name"].strip()[:80]
    if "immich_url" in body:
        c["immich_url"] = body["immich_url"].strip().rstrip("/")
    if body.get("immich_key"):
        c["immich_key"] = body["immich_key"].strip()
    if "verify_tls" in body:
        c["verify_tls"] = bool(body["verify_tls"])
    if body.get("immich_key") or ("immich_url" in body and body["immich_url"].strip().rstrip("/") != job.cfg.get("immich_url")):
        job.counts = {"status": "none"}
        if os.path.exists(job.counts_path):
            os.remove(job.counts_path)
    job.save(c)
    return {"ok": True}


@app.post("/api/jobs/{jid}/dest")
async def set_dest(jid: str, request: Request):
    job, body = get_job(jid), await request.json()
    dest = body.get("dest") if body.get("dest") in ("nextcloud", "synology") else "google"
    if dest != job.dest and job.migrator.state.stats():
        raise HTTPException(409, "This migration already uploaded files. Create a new migration for a different destination.")
    job.update(dest=dest)
    return {"ok": True}


@app.post("/api/jobs/{jid}/nextcloud")
async def nextcloud_config(jid: str, request: Request):
    job, body = get_job(jid), await request.json()
    c = job.cfg
    if "url" in body:
        url = body["url"].strip().rstrip("/")
        if url and not url.startswith(("http://", "https://")):
            url = "https://" + url
        c["nc_url"] = re.sub(r"/(index\.php.*|apps/.*|remote\.php.*)$", "", url)
    for k, ck in (("user", "nc_user"), ("folder", "nc_folder"), ("layout", "nc_layout")):
        if k in body:
            c[ck] = (body[k] or "").strip()
    if body.get("password"):
        c["nc_pass"] = body["password"].strip()
    if "verify_tls" in body:
        c["nc_verify_tls"] = bool(body["verify_tls"])
    c["nc_folder"] = (c.get("nc_folder") or "Photos").strip("/") or "Photos"
    c["nc_ok"] = False
    job.save(c)
    try:
        info = job.nextcloud().test()
    except HTTPException:
        raise
    except DestinationFatal as e:
        raise HTTPException(400, str(e))
    except Exception as e:
        raise HTTPException(400, f"Couldn't connect to Nextcloud: {e}")
    job.update(nc_ok=True, nc_info=info)
    return {"ok": True, **info}


@app.post("/api/jobs/{jid}/synology")
async def synology_config(jid: str, request: Request):
    job, body = get_job(jid), await request.json()
    c = job.cfg
    if "url" in body:
        url = body["url"].strip().rstrip("/")
        if url and not url.startswith(("http://", "https://")):
            url = "https://" + url
        c["syn_url"] = re.sub(r"/(webapi|photo|#).*$", "", url)
    for k, ck in (("user", "syn_user"), ("folder", "syn_folder"), ("layout", "syn_layout")):
        if k in body:
            c[ck] = (body[k] or "").strip()
    if body.get("password"):
        c["syn_pass"] = body["password"]
        c.pop("syn_did", None)                 # new password -> sign in fresh
    if "verify_tls" in body:
        c["syn_verify_tls"] = bool(body["verify_tls"])
    c["syn_folder"] = "/" + (c.get("syn_folder") or "/home/Photos").strip("/")
    c["syn_ok"] = False
    job.save(c)
    try:
        info = job.synology(otp=(body.get("otp") or "").strip() or None).test()
    except HTTPException:
        raise
    except DestinationFatal as e:
        raise HTTPException(400, str(e))
    except Exception as e:
        raise HTTPException(400, f"Couldn't connect to Synology: {e}")
    job.update(syn_ok=True, syn_info=info)
    return {"ok": True, **info}


@app.delete("/api/jobs/{jid}")
def delete_job(jid: str):
    job = get_job(jid)
    if job.migrator.running:
        raise HTTPException(409, "Stop this migration first")
    with _jobs_lock:
        JOBS.pop(jid, None)
    try:
        job.migrator.state.db.close()
    except Exception:
        pass
    shutil.rmtree(job.dir, ignore_errors=True)
    return {"ok": True}


@app.post("/api/jobs/{jid}/immich/test")
def immich_test(jid: str):
    try:
        me = get_job(jid).immich().me()
        get_job(jid).update(src_ok=True)
        return {"ok": True, "user": me.get("name") or me.get("email")}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(400, f"Immich connection failed: {e}")


@app.get("/api/jobs/{jid}/immich/albums")
def immich_albums(jid: str):
    try:
        albums = get_job(jid).source().albums()
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(400, str(e))
    return sorted(({"id": a["id"], "name": a.get("albumName") or "Untitled",
                    "count": a.get("assetCount", 0)} for a in albums), key=lambda a: a["name"].lower())


@app.post("/api/jobs/{jid}/source")
async def set_source(jid: str, request: Request):
    job, body = get_job(jid), await request.json()
    t = body.get("source") if body.get("source") in SOURCE_NAMES else "immich"
    if t != job.src and job.migrator.state.stats():
        raise HTTPException(409, "This migration already copied files. Create a new migration for a different source.")
    if t != job.src:
        job.counts = {"status": "none"}
        if os.path.exists(job.counts_path):
            os.remove(job.counts_path)
    job.update(source=t, src_ok=False if t != "immich" else job.cfg.get("src_ok", False))
    return {"ok": True}


@app.post("/api/jobs/{jid}/source/config")
async def source_config(jid: str, request: Request):
    job, body = get_job(jid), await request.json()
    c, t = job.cfg, job.src
    if t == "nextcloud":
        if "url" in body:
            url = body["url"].strip().rstrip("/")
            c["src_nc_url"] = re.sub(r"/(index\.php.*|apps/.*|remote\.php.*)$", "", url if url.startswith("http") else "https://" + url)
        for k in ("user", "folder"):
            if k in body:
                c[f"src_nc_{k}"] = (body[k] or "").strip().strip("/") if k == "folder" else (body[k] or "").strip()
        if body.get("password"):
            c["src_nc_pass"] = body["password"].strip()
        if "verify_tls" in body:
            c["src_nc_verify_tls"] = bool(body["verify_tls"])
    elif t == "synology":
        if "url" in body:
            url = body["url"].strip().rstrip("/")
            c["src_syn_url"] = re.sub(r"/(webapi|photo|#).*$", "", url if url.startswith("http") else "https://" + url)
        for k in ("user", "folder"):
            if k in body:
                c[f"src_syn_{k}"] = (body[k] or "").strip()
        c["src_syn_folder"] = "/" + (c.get("src_syn_folder") or "/home/Photos").strip("/")
        if body.get("password"):
            c["src_syn_pass"] = body["password"]
            c.pop("src_syn_did", None)
        if "verify_tls" in body:
            c["src_syn_verify_tls"] = bool(body["verify_tls"])
    elif t == "folder":
        if "path" in body:
            c["src_folder_path"] = "/" + (body["path"] or "/import").strip().strip("/")
        if "folders_as_albums" in body:
            c["src_folder_albums"] = bool(body["folders_as_albums"])
    else:
        raise HTTPException(400, "Use the Immich settings for an Immich source")
    c["src_ok"] = False
    job.save(c)
    try:
        info = job.source(otp=(body.get("otp") or "").strip() or None).test()
    except HTTPException:
        raise
    except DestinationFatal as e:
        raise HTTPException(400, str(e))
    except Exception as e:
        raise HTTPException(400, f"Couldn't connect to the source: {e}")
    job.counts = {"status": "none"}
    if os.path.exists(job.counts_path):
        os.remove(job.counts_path)
    job.update(src_ok=True, src_info=info)
    return {"ok": True, **info}


@app.get("/api/jobs/{jid}/google/login")
def google_login(jid: str, request: Request):
    get_job(jid)
    if not os.path.exists(CLIENT_SECRET):
        raise HTTPException(400, "Upload your Google OAuth client JSON in Settings first")
    flow = Flow.from_client_secrets_file(CLIENT_SECRET, scopes=OAUTH_SCOPES, redirect_uri=redirect_uri(request))
    # select_account so each migration can use a different Google account
    url, st = flow.authorization_url(access_type="offline", prompt="consent select_account",
                                     include_granted_scopes="true")
    with _flock:
        _flows[st] = (jid, flow)
    return RedirectResponse(url)


@app.post("/api/jobs/{jid}/google/disconnect")
def google_disconnect(jid: str):
    job = get_job(jid)
    if os.path.exists(job.token_path):
        os.remove(job.token_path)
    job.update(google_email="")
    return {"ok": True}


OPTION_KEYS = ("scope", "include_archived", "recreate_albums", "album_ids", "workers", "live_photos", "organize_only",
               "google_live", "test_limit")


class LaunchError(Exception):
    def __init__(self, status, msg):
        super().__init__(msg)
        self.status = status


def launch(job, opts, trigger="manual"):
    """Start a run for a job. Raises LaunchError with an HTTP-ish status on problems."""
    immich = job.source()
    gp = None
    opts = dict(opts)
    opts["source_name"] = SOURCE_NAMES.get(job.src, "Immich")
    opts["dest"], opts["trigger"] = job.dest, trigger
    if opts.get("dry_run") and job.dest in ("nextcloud", "synology") and job.dest_connected():
        gp = job.destination()        # read-only: lets the dry run check what's already there
    if not opts.get("dry_run"):
        if job.dest in ("nextcloud", "synology"):
            if not job.dest_connected():
                raise LaunchError(400, f"Connect {'Nextcloud' if job.dest == 'nextcloud' else 'Synology'} for this migration first (Save & test)")
            gp = job.destination()
        else:
            creds = job.creds()
            if not creds:
                raise LaunchError(400, "Connect a Google account to this migration first")
            gp = GPhotos(creds, on_refresh=job.save_creds)
    if opts.get("scope") == "albums" and not opts.get("album_ids") and opts.get("album_ids") is not None:
        raise LaunchError(400, "Select at least one album")
    if opts.get("organize_only"):
        if job.dest not in ("nextcloud", "synology") or opts.get("scope") != "albums":
            opts["organize_only"] = False
        else:
            opts.update(live_photos=False, recreate_albums=True)
    job.migrator._opt_workers = int(opts.get("workers") or 4)
    job.migrator.on_finish = lambda st: on_run_finished(job, st)
    try:
        job.migrator.start(immich, gp, opts)
    except RuntimeError as e:
        raise LaunchError(409, str(e))


def on_run_finished(job, st):
    """Advance the incremental sync point after a successful real run."""
    if st.get("phase") == "finished" and not st.get("dry_run") and st.get("started") and st.get("kind") != "live":
        job.update(last_sync=st["started"], sched_error="")


def incremental_opts(job, trigger):
    c = job.cfg
    opts = dict(c.get("options") or {"scope": "all"})
    for k in ("organize_only", "test_limit", "google_live"):   # never run tests/experiments on a schedule
        opts.pop(k, None)
    if c.get("last_sync") and (c.get("schedule") or {}).get("incremental", True):
        since = c["last_sync"] - 600              # 10-minute overlap; already-done files are skipped anyway
        opts["since"] = datetime.datetime.fromtimestamp(since, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    return opts


@app.post("/api/jobs/{jid}/start")
async def start(jid: str, request: Request):
    job, opts = get_job(jid), await request.json()
    job.update(options={k: opts.get(k) for k in OPTION_KEYS})
    try:
        launch(job, opts)
    except LaunchError as e:
        raise HTTPException(e.status, str(e))
    return {"ok": True}


@app.post("/api/jobs/{jid}/fix-live")
def fix_live(jid: str):
    """Go over every file on Nextcloud and tag photo + video pairs as Live Photos (like the iOS app does)."""
    job = get_job(jid)
    if job.dest != "nextcloud":
        raise HTTPException(400, "Fixing Live Photos works for Nextcloud destinations")
    if not job.dest_connected():
        raise HTTPException(400, "Connect Nextcloud for this migration first (Save & test)")
    if job.migrator.running:
        raise HTTPException(409, "A run is in progress - it tags Live Photos as it goes. Fix the rest when it finishes.")
    job.migrator.on_finish = lambda st: on_run_finished(job, st)
    try:
        job.migrator.start(None, job.destination(), {"live_repair": True, "dest": "nextcloud", "trigger": "manual",
                                                     "scope": "all", "source_name": SOURCE_NAMES.get(job.src, "Immich")})
    except RuntimeError as e:
        raise HTTPException(409, str(e))
    return {"ok": True}


@app.post("/api/jobs/{jid}/sync")
def sync_now(jid: str):
    job = get_job(jid)
    try:
        launch(job, incremental_opts(job, "manual"))
    except LaunchError as e:
        raise HTTPException(e.status, str(e))
    return {"ok": True}


# ----------------------------------------------------------------------------- scheduler
def next_run_after(sched, t):
    if not sched or not sched.get("enabled"):
        return None
    if sched.get("mode") == "daily":
        hh, mm = (int(x) for x in (sched.get("time") or "03:00").split(":"))
        d = datetime.datetime.fromtimestamp(t).replace(hour=hh, minute=mm, second=0, microsecond=0)
        if d.timestamp() <= t:
            d += datetime.timedelta(days=1)
        return d.timestamp()
    return t + max(1, int(sched.get("hours") or 6)) * 3600


@app.post("/api/jobs/{jid}/schedule")
async def set_schedule(jid: str, request: Request):
    job, body = get_job(jid), await request.json()
    mode = "daily" if body.get("mode") == "daily" else "interval"
    t = (body.get("time") or "03:00").strip()
    if not re.fullmatch(r"([01]\d|2[0-3]):[0-5]\d", t):
        raise HTTPException(400, "Time must be HH:MM (24-hour)")
    sched = {"enabled": bool(body.get("enabled")), "mode": mode,
             "hours": max(1, min(168, int(body.get("hours") or 6))), "time": t,
             "incremental": body.get("incremental", True) is not False}
    job.update(schedule=sched, next_run=next_run_after(sched, time.time()), sched_error="")
    return {"ok": True, "next_run": job.cfg.get("next_run")}


def scheduler_loop():
    while True:
        time.sleep(20)
        now = time.time()
        for job in list(JOBS.values()):
            try:
                c = job.cfg
                sched = c.get("schedule") or {}
                if not sched.get("enabled") or not c.get("next_run") or now < c["next_run"]:
                    continue
                job.update(next_run=next_run_after(sched, now))
                if job.migrator.running:
                    continue
                launch(job, incremental_opts(job, "schedule"), trigger="schedule")
            except Exception as e:  # noqa
                job.update(sched_error=str(e)[:300])
                try:
                    job.migrator.log(f"Scheduled sync couldn't start: {e}", "error", "schedule")
                except Exception:
                    pass


threading.Thread(target=scheduler_loop, daemon=True, name="scheduler").start()


@app.post("/api/jobs/{jid}/stop")
def stop(jid: str):
    get_job(jid).migrator.stop()
    return {"ok": True}


@app.get("/api/jobs/{jid}/errors")
def errors(jid: str):
    return get_job(jid).migrator.state.errors()


@app.get("/api/jobs/{jid}/events")
def events(jid: str, after: int = 0, before: int = 0, levels: str = "", q: str = "", run: int = 0, limit: int = 300):
    lv = [x for x in levels.split(",") if x] or None
    return get_job(jid).migrator.state.events(after=after, before=before or None, levels=lv, q=q or None,
                                              run_id=run or None, limit=max(1, min(limit, 2000)))


@app.get("/api/jobs/{jid}/log.txt")
def log_txt(jid: str, levels: str = "", run: int = 0):
    job = get_job(jid)
    lv = [x for x in levels.split(",") if x] or None
    rows = job.migrator.state.events(levels=lv, run_id=run or None, limit=500_000)
    out = "\n".join(f"{time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(e['t']))}  {e['level'].upper():5}  "
                     f"[run {e['run_id'] or '-'}] {e['msg']}" for e in rows)
    name = re.sub(r"[^A-Za-z0-9_-]+", "_", job.cfg.get("name", "migration"))
    return PlainTextResponse(out + "\n", headers={"Content-Disposition": f'attachment; filename="{name}-log.txt"'})


@app.get("/api/jobs/{jid}/report")
def report(jid: str):
    job = get_job(jid)
    r = job.migrator.state.report()
    r["counts"] = job.counts if job.counts.get("status") == "done" else None
    r["dest"], r["dest_label"] = job.dest, job.dest_label()
    return r


@app.get("/api/jobs/{jid}/report.csv")
def report_csv(jid: str, status: str = ""):
    import csv
    import io
    job = get_job(jid)
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["file", "type", "size_bytes", "taken", "status", "destination", "error", "immich_id", "updated"])
    wanted_status = set(x for x in status.split(",") if x)
    for row in job.migrator.state.export_rows():
        if wanted_status and row[4] not in wanted_status:
            continue
        row = list(row)
        row[8] = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(row[8])) if row[8] else ""
        w.writerow(row)
    name = re.sub(r"[^A-Za-z0-9_-]+", "_", job.cfg.get("name", "migration"))
    return Response(buf.getvalue(), media_type="text/csv",
                    headers={"Content-Disposition": f'attachment; filename="{name}-report.csv"'})


@app.post("/api/jobs/{jid}/reset")
def reset(jid: str):
    m = get_job(jid).migrator
    if m.running:
        raise HTTPException(409, "Stop the migration first")
    m.state.reset()
    m.logs.clear()
    m._reset_status("idle")
    return {"ok": True}
