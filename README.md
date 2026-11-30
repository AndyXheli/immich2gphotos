# immich2gphotos (web)

A self-hosted web app that copies your Immich library and albums to Google Photos. You get live progress, a Start/Stop button, and the ability to resume.

## 1. Google Cloud (one-time)
1. Create a project → **APIs & Services → Library** → enable **Photos Library API**.
2. **OAuth consent screen** → External → add yourself as a test user. Click **Publish app** so refresh tokens don't expire after 7 days. For personal use, the app doesn't need verification.
3. **Credentials → Create OAuth client ID → Web application**.
   - Authorized redirect URI: `<PUBLIC_URL>/oauth/callback`. Examples: `http://localhost:8080/oauth/callback` or `https://photos-migrate.yourdomain.com/oauth/callback`.
   - Download the JSON file. You'll upload it in the app.

> Google accepts `http://` redirect URIs only for `localhost`. To reach the app from another machine, put it behind HTTPS (Nginx Proxy Manager works) and set `PUBLIC_URL` to that address.

## 2. Run

The image is published to `ghcr.io/andyxheli/immich2gphotos:latest` (amd64 + arm64). It's rebuilt on every push to `main`. Tags like `v1.0.0` also publish `1.0.0` and `1.0`.

**Portainer:** Stacks → Add stack → Repository, compose path `portainer-stack.yml`. No environment variables are needed. Set the public URL, password, Immich, and Google in the web UI. Env vars, if you set them, override the UI.

**CLI:**
```bash
docker compose pull && docker compose up -d
```
To build locally instead, use `docker compose -f docker-compose.build.yml up -d --build`.

Open the app. Each migration is its own tab with its own Immich account, Google account, album choices and progress. Use **+ New migration** for another Immich user, another Google account, or a different set of albums. Shared settings (password, public URL, Google OAuth client) are under **Settings**.

For each migration:
0. **App access**: set a password. If the app is behind a proxy, also set the public URL. It's auto-detected otherwise.
1. **Immich**: enter the server URL and an API key (Account Settings → API Keys). Click **Save & test**.
2. **Google Photos**: upload the client JSON, then click **Connect Google account**.
3. **What to upload**: the app counts your Immich library, then you choose **Everything** (library + albums), **Library only** (photos not in any album) or **Albums only** (the albums you pick). To do the library and the albums as separate runs, use the same migration for both so photos in both are uploaded once.
4. Click **Dry run** to preview, then **Start migration**.

You can close the browser and the migration keeps running. Stop it at any time; **Start** resumes where it left off. If it hits Google's daily quota, the status changes to `quota`. Press Start again the next day.

## Notes
- All state lives in `/data`: shared settings and OAuth client at the top level, and each migration in `jobs/<id>/` (config, Google token, progress DB). These files are created with `600` permissions. Data from the single-migration version is moved automatically into "Migration 1".
- Migrations can run at the same time, but they share the Google project's daily quota.
- Set a password in **App access** (or with `APP_PASSWORD`). The app holds your Immich key and Google token.
- Uploads are stored at original quality and count against your Google storage.
- Live Photos: only the still image is uploaded. Trashed, hidden, and locked assets are skipped. Duplicates (same checksum) are uploaded once.
- **Reset progress** makes the app forget what it already uploaded. Running again after a reset creates duplicates in Google Photos.
