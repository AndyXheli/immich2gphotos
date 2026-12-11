# Immich Migrator

A self-hosted web app that migrates a photo library – photos, videos, albums, Live Photos and original dates – **from** Immich, Nextcloud, Synology Photos or a Google Takeout / any folder **to** Google Photos, Nextcloud or Synology Photos.

- **Multiple migrations**, each with its own Immich account, destination, options and progress
- **Google Photos**: uploads via the Photos Library API and recreates albums
- **Nextcloud**: uploads over WebDAV into `Photos/YEAR/MONTH` (configurable), keeps original dates for Memories, chunked uploads for large videos, skips files that are already there, optional Nextcloud Photos albums
- **Live status**: stage tracker, what each parallel worker is doing, speed and time left
- **Activity log**: persistent, filterable and searchable, with per-file entries; downloadable
- **Reports**: run history, outcome, by-year chart, photos vs videos, problems grouped by cause, per-file CSV export
- Resumable, de-duplicated, password-protected

## Nextcloud setup
1. In Nextcloud: Personal settings → Security → **Create new app password**.
2. In the app: New migration → **Nextcloud** → enter the URL, username and app password → **Save & test**.
3. Choose the folder (default `Photos`) and layout (Year / Month, Year, or a single folder).
4. Files with the same name and size already in the target folder are skipped, so photos uploaded earlier (e.g. by the iOS app) aren't duplicated. Different files with the same name get a suffix – nothing is ever overwritten.
5. **Live Photos**: with *Include Live Photo videos* on, the video half of each Live Photo is saved next to the photo with the same name (`IMG_1234.HEIC` + `IMG_1234.MOV`). The app then links each pair with Nextcloud's `metadata-files-live-photo` property (Nextcloud 28+, the same link the Nextcloud mobile apps set), so the Files and Photos apps show one Live Photo and hide the separate video. Memories pairs them too. For Google Photos, turn on *Upload Live Photos as Motion Photos*: each photo and its video are merged into one Motion Photo file (the photo is not re-encoded; format from [MotionPhoto2](https://github.com/PetrVys/MotionPhoto2), MIT), so Google shows one moving photo instead of a photo plus a clip. Use *Test on only N Live Photos* first. Live Photos already uploaded as stills stay as they are (Google's API can't replace or delete them).
   - Each pair is tagged as soon as both halves are uploaded, and the app reads the tag back to make sure Nextcloud kept it.
   - **Fix Live Photos on Nextcloud** (⋯ menu, or *Retag Live Photos already on Nextcloud* under What to copy) goes over every file in the destination folder and tags any photo + video with the same name in the same folder (`IMG_1234.HEIC` + `IMG_1234.MOV`) that isn't linked yet, like the iOS app does. Use it for files copied by older versions, by a stopped run, or by anything else. Already-linked pairs are left alone.
   - Nextcloud only hides the video half when it's a `.MOV`. `.MP4` pairs are linked but the clip still shows in Files.
6. Large uploads: if Nextcloud is behind a reverse proxy, allow large request bodies (Nginx Proxy Manager: `client_max_body_size 0;`). Files over 100 MB are sent in 50 MB chunks.

## Sources
| Source | What it reads |
|---|---|
| **Immich** | Library and albums through the API key of one Immich user |
| **Nextcloud** | Every photo/video under a folder (WebDAV), Nextcloud Photos albums, Live Photo links, original dates when Nextcloud has them |
| **Synology Photos** | Your Photos personal space through File Station, Synology Photos albums and capture dates. Supports 2-step sign-in |
| **Takeout / Folder** | Any folder mounted into the container at `/import` (see the stack file). **Google Takeout** is detected automatically: dates and descriptions come from the JSON sidecars, album folders become albums, and photos that appear in both a year folder and an album are copied once. A photo and a video with the same name (HEIC/JPG + MOV/MP4) become a Live Photo. Works for iCloud exports, old drives and SMB/NFS mounts too. Optionally, subfolders can become albums |

Google Photos can't be a source: since March 2025 its API only lets apps read photos they uploaded themselves. Use **Google Takeout** instead.

## Synology Photos setup
1. New migration → **Synology Photos** → enter the DSM address (e.g. `https://nas.example.com:5001`), username and password → **Save & test**.
2. With 2-step verification, enter a current code once. The NAS remembers this app as a trusted device after that.
3. Folder: `/home/Photos` is your Synology Photos **personal space** (needs DSM → User Home enabled). Files go into `YEAR/MONTH` under it. Albums only work for folders inside `/home/Photos`.
4. Uploads use File Station. Synology Photos indexes new files on its own. Albums are built from indexed photos, so a photo still being indexed is added to its album on the next run.
5. **Build albums** works here too: point the folder at where your files already are (e.g. `/home/Photos/MobileBackup`).
6. Live Photos: the video is saved next to the photo with the same name.

## Keeping it in sync (incremental)
Each migration has an **Automatic sync** card (Setup tab): every N hours or daily at a set time. After the first full run, scheduled runs only ask Immich for items added or changed since the last successful sync, so they're quick. Files that failed earlier are retried, and new album photos are added. **Sync now** runs one immediately. The run history marks each run as full or incremental, and whether the schedule started it. Daily times use the container's timezone (`TZ`).

## Albums for files that are already on Nextcloud
Choose **Albums only** and tick **Files are already on Nextcloud – just build the albums**. The app indexes every file under the Nextcloud folder you set, matches each album photo by name and size (or, if the name differs, by a unique file size with the same extension), then creates Nextcloud Photos albums and adds the matches. Nothing is uploaded; photos it can't find are listed under **Report → Problems** as *Not found*. Run a **Dry run** first to see how many will match. (Google Photos can't do this: its API only lets apps add photos they uploaded themselves to albums.)

## Google Photos setup

### 1. Google Cloud (one-time)
1. Create a project → **APIs & Services → Library** → enable **Photos Library API**.
2. **OAuth consent screen** → External → add yourself as a test user. Click **Publish app** so refresh tokens don't expire after 7 days. For personal use, the app doesn't need verification.
3. **Credentials → Create OAuth client ID → Web application**.
   - Authorized redirect URI: `<PUBLIC_URL>/oauth/callback`. Examples: `http://localhost:8080/oauth/callback` or `https://photos-migrate.yourdomain.com/oauth/callback`.
   - Download the JSON file. You'll upload it in the app.

> Google accepts `http://` redirect URIs only for `localhost`. To reach the app from another machine, put it behind HTTPS (Nginx Proxy Manager works) and set `PUBLIC_URL` to that address.

## Run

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
  With a password set, the app shows a sign-in page and keeps you signed in for up to 30 days (cookie). Changing the password signs out every other browser. After 8 wrong tries from one IP, sign-in pauses for 15 minutes. Scripts can still use HTTP basic auth (any username).
  Forgot it? Remove `password_hash` from `/data/settings.json` and restart, or change `APP_PASSWORD` in the stack.
- Uploads are stored at original quality and count against your Google storage.
- Live Photos: only the still image is uploaded. Trashed, hidden, and locked assets are skipped. Duplicates (same checksum) are uploaded once.
- **Reset progress** makes the app forget what it already uploaded. Running again after a reset creates duplicates in Google Photos.
