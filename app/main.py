"""immich2gphotos web app - FastAPI backend."""

import base64
import json
import os
import secrets
import threading

from fastapi import FastAPI, HTTPException, Request, UploadFile
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import Flow

from migrator import SCOPES, GPhotos, Immich, Migrator

DATA = os.environ.get("DATA_DIR", "/data")
PUBLIC_URL = os.environ.get("PUBLIC_URL", "http://localhost:8080").rstrip("/")
APP_PASSWORD = os.environ.get("APP_PASSWORD", "")
CONFIG = os.path.join(DATA, "config.json")
CLIENT_SECRET = os.path.join(DATA, "client_secret.json")
TOKEN = os.path.join(DATA, "token.json")
REDIRECT = f"{PUBLIC_URL}/oauth/callback"

os.makedirs(DATA, exist_ok=True)
if PUBLIC_URL.startswith("http://"):
    os.environ["OAUTHLIB_INSECURE_TRANSPORT"] = "1"   # allowed by Google for localhost only
os.environ["OAUTHLIB_RELAX_TOKEN_SCOPE"] = "1"

app = FastAPI(title="immich2gphotos")
migrator = Migrator(DATA)
_flows, _flock = {}, threading.Lock()
HERE = os.path.dirname(os.path.abspath(__file__))


# ----------------------------------------------------------------------------- auth
@app.middleware("http")
async def basic_auth(request: Request, call_next):
    if APP_PASSWORD and request.url.path not in ("/oauth/callback", "/healthz"):
        hdr = request.headers.get("authorization", "")
        ok = False
        if hdr.startswith("Basic "):
            try:
                _, pw = base64.b64decode(hdr[6:]).decode().split(":", 1)
                ok = secrets.compare_digest(pw, APP_PASSWORD)
            except Exception:
                ok = False
        if not ok:
            return JSONResponse({"detail": "auth required"}, status_code=401,
                                headers={"WWW-Authenticate": 'Basic realm="immich2gphotos"'})
    return await call_next(request)


# ----------------------------------------------------------------------------- helpers
def load_config():
    if os.path.exists(CONFIG):
        with open(CONFIG) as f:
            return json.load(f)
    return {"immich_url": os.environ.get("IMMICH_URL", ""),
            "immich_key": os.environ.get("IMMICH_API_KEY", ""), "verify_tls": True}


def save_config(cfg):
    with open(CONFIG, "w") as f:
        json.dump(cfg, f)
    os.chmod(CONFIG, 0o600)


def immich_client():
    cfg = load_config()
    if not cfg.get("immich_url") or not cfg.get("immich_key"):
        raise HTTPException(400, "Immich URL and API key are not set")
    return Immich(cfg["immich_url"], cfg["immich_key"], verify=cfg.get("verify_tls", True))


def save_creds(creds):
    with open(TOKEN, "w") as f:
        f.write(creds.to_json())
    os.chmod(TOKEN, 0o600)


def google_creds():
    if not os.path.exists(TOKEN):
        return None
    try:
        return Credentials.from_authorized_user_file(TOKEN, SCOPES)
    except Exception:
        return None


def client_secret_type():
    if not os.path.exists(CLIENT_SECRET):
        return None
    with open(CLIENT_SECRET) as f:
        return next(iter(json.load(f)), None)   # "web" or "installed"


# ----------------------------------------------------------------------------- routes
@app.get("/healthz")
def healthz():
    return {"ok": True, "running": migrator.running}


@app.get("/")
def index():
    return FileResponse(os.path.join(HERE, "static", "index.html"))


@app.get("/api/state")
def state():
    cfg = load_config()
    key = cfg.get("immich_key", "")
    creds = google_creds()
    return {
        "config": {"immich_url": cfg.get("immich_url", ""),
                   "immich_key_set": bool(key),
                   "immich_key_hint": ("•" * 6 + key[-4:]) if key else "",
                   "verify_tls": cfg.get("verify_tls", True)},
        "google": {"connected": bool(creds and creds.refresh_token),
                   "client_secret": client_secret_type(),
                   "redirect_uri": REDIRECT},
        "migration": migrator.snapshot(),
    }


@app.post("/api/config")
async def set_config(request: Request):
    body = await request.json()
    cfg = load_config()
    if "immich_url" in body:
        cfg["immich_url"] = body["immich_url"].strip().rstrip("/")
    if body.get("immich_key"):
        cfg["immich_key"] = body["immich_key"].strip()
    if "verify_tls" in body:
        cfg["verify_tls"] = bool(body["verify_tls"])
    save_config(cfg)
    return {"ok": True}


@app.post("/api/immich/test")
def immich_test():
    try:
        me = immich_client().me()
        return {"ok": True, "user": me.get("name") or me.get("email")}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(400, f"Immich connection failed: {e}")


@app.get("/api/immich/albums")
def immich_albums():
    try:
        albums = immich_client().albums()
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(400, str(e))
    return sorted(({"id": a["id"], "name": a.get("albumName") or "Untitled",
                    "count": a.get("assetCount", 0)} for a in albums), key=lambda a: a["name"].lower())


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


@app.get("/api/google/login")
def google_login():
    if not os.path.exists(CLIENT_SECRET):
        raise HTTPException(400, "Upload your Google OAuth client JSON first")
    flow = Flow.from_client_secrets_file(CLIENT_SECRET, scopes=SCOPES, redirect_uri=REDIRECT)
    url, st = flow.authorization_url(access_type="offline", prompt="consent", include_granted_scopes="true")
    with _flock:
        _flows[st] = flow
    return RedirectResponse(url)


@app.get("/oauth/callback")
def oauth_callback(request: Request, state: str = "", error: str = ""):
    if error:
        return RedirectResponse(f"/?google_error={error}")
    with _flock:
        flow = _flows.pop(state, None)
    if not flow:
        return RedirectResponse("/?google_error=session_expired")
    try:
        flow.fetch_token(authorization_response=f"{PUBLIC_URL}{request.url.path}?{request.url.query}")
    except Exception as e:
        return RedirectResponse(f"/?google_error={str(e)[:100]}")
    save_creds(flow.credentials)
    return RedirectResponse("/?google=connected")


@app.post("/api/google/disconnect")
def google_disconnect():
    if os.path.exists(TOKEN):
        os.remove(TOKEN)
    return {"ok": True}


@app.post("/api/start")
async def start(request: Request):
    opts = await request.json()
    immich = immich_client()
    gp = None
    if not opts.get("dry_run"):
        creds = google_creds()
        if not creds:
            raise HTTPException(400, "Connect Google Photos first")
        gp = GPhotos(creds, on_refresh=save_creds)
    migrator._opt_workers = int(opts.get("workers") or 4)
    try:
        migrator.start(immich, gp, opts)
    except RuntimeError as e:
        raise HTTPException(409, str(e))
    return {"ok": True}


@app.post("/api/stop")
def stop():
    migrator.stop()
    return {"ok": True}


@app.get("/api/errors")
def errors():
    return migrator.state.errors()


@app.post("/api/reset")
def reset():
    if migrator.running:
        raise HTTPException(409, "Stop the migration first")
    migrator.state.reset()
    migrator.logs.clear()
    migrator._reset_status("idle")
    return {"ok": True}
