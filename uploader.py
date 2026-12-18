import os
import re
import time
import random
import string
import asyncio
import subprocess
from urllib.parse import urlparse
import requests
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.types import PeerChannel

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
STRING_SESSION = os.environ["STRING_SESSION"]
IA_ACCESS_KEY = os.environ["IA_ACCESS_KEY"]
IA_SECRET_KEY = os.environ["IA_SECRET_KEY"]

BOT_PEER = os.environ["BOT_PEER"].strip()
MESSAGE_ID = int(os.environ["MESSAGE_ID"])
RAW_TITLE = os.environ.get("DISPLAY_TITLE", "").strip()
QUEUE_ID = os.environ.get("QUEUE_ID", "").strip()
REPLY_TO_MESSAGE_ID = int(os.environ.get("REPLY_TO_MESSAGE_ID", "0") or "0")
DIRECT_STORAGE = os.environ.get("DIRECT_STORAGE", "0").strip() in ("1", "true", "yes")
CALLBACK_URL = os.environ.get("CALLBACK_URL", "").strip()
PROGRESS_URL = os.environ.get("PROGRESS_URL", "").strip()
CALLBACK_SECRET = os.environ.get("CALLBACK_SECRET", "").strip()
STATUS_CHAT_ID = os.environ.get("STATUS_CHAT_ID", "").strip()
STATUS_MESSAGE_ID = int(os.environ.get("STATUS_MESSAGE_ID", "0") or "0")

STORAGE_CHANNEL_ID = int(os.environ.get("STORAGE_CHANNEL_ID", "-1005854648037"))
BRIDGE_DOMAIN = "https://filmmaya.online"

# Existing vaults stay untouched so old stream links keep working
PRIMARY_ITEM_ID = "vip-promo_202612"
VAULT_PREFIX = "natimovies-vault-"
EXISTING_VAULT_MAX = 12

# Skip old vaults for NEW uploads and use fresh neutral arc-bin- vaults immediately
USE_NEW_VAULTS_ONLY = True
NEW_VAULT_PREFIX = "arc-bin-"
MAX_EPISODES_PER_ITEM = 350
MAX_GB_PER_ITEM = 100

MAX_UNTOUCHED_MP4_MB = 300    # H.264/AAC <= 300 MB is remuxed with -c copy (instant, no re-encode)
TARGET_COMPRESSED_MB = 265    # Larger or non-H.264/AAC files -> ultrafast 720p MP4 (~265 MB)

# Fast node hunting thresholds + early cutoff so uploads don't throw away big progress
MIN_SUPER_SPEED_MBPS = 4.0    # Tries 1-6: hunts aggressively for 4.0–25+ MB/s nodes
MIN_FAST_SPEED_MBPS = 2.0     # Tries 7-10: hunts for >= 2.0 MB/s nodes
SLOW_NODE_CUTOFF_PCT = 18     # Only abort & switch servers during the first 18% of the file

# Hard limits so one bad episode never freezes the whole overnight queue
UPLOAD_SOCKET_TIMEOUT_SEC = 180   # 3 min per stalled socket instead of 40 min
MAX_STEADY_ROUNDS = 5             # Stop steady retries cleanly after 5 rounds
MAX_JOB_RUNTIME_SEC = 35 * 60     # Exit before GitHub Actions' 45-minute timeout

ETHIOPIC_CONSONANTS = {
    0x1200: "h",  0x1208: "l",  0x1210: "h",  0x1218: "m",  0x1220: "s",
    0x1228: "r",  0x1230: "s",  0x1238: "sh", 0x1240: "q",  0x1248: "qh",
    0x1260: "b",  0x1268: "v",  0x1270: "t",  0x1278: "ch", 0x1280: "h",
    0x1290: "n",  0x1298: "gn", 0x12A0: "",   0x12A8: "k",  0x12B0: "kh",
    0x12C8: "w",  0x12D0: "",   0x12D8: "z",  0x12E0: "zh", 0x12E8: "y",
    0x12F0: "d",  0x12F8: "j",  0x1300: "g",  0x1310: "t",  0x1318: "ch",
    0x1320: "p",  0x1328: "ts", 0x1330: "ts", 0x1338: "f",  0x1340: "p",
}
ETHIOPIC_VOWELS = ["e", "u", "i", "a", "ie", "i", "o", "wa"]
GLOTTAL_VOWELS = ["a", "u", "i", "a", "e", "e", "o", "wa"]


class SlowStorageNodeError(Exception):
    pass


class LiveTelegramProgress:
    def __init__(self, title):
        self.title = title
        self.last_sent = 0.0
        self.last_text = ""

    def update(self, body, force=False):
        if not PROGRESS_URL or not STATUS_CHAT_ID or not STATUS_MESSAGE_ID or STATUS_MESSAGE_ID == 0:
            return
        now = time.time()
        if not force and (now - self.last_sent) < 4.0:
            return
        full_text = f"✅ {self.title}\n{body}"
        if full_text == self.last_text:
            return
        self.last_sent = now
        self.last_text = full_text
        headers = {}
        if CALLBACK_SECRET:
            headers["X-Telegram-Bot-Api-Secret-Token"] = CALLBACK_SECRET
        try:
            requests.post(
                PROGRESS_URL,
                json={
                    "chat_id": STATUS_CHAT_ID,
                    "message_id": STATUS_MESSAGE_ID,
                    "text": full_text,
                },
                headers=headers,
                timeout=4,
            )
        except Exception:
            pass


class ProgressFileReader:
    def __init__(self, filepath, progress_cb, min_speed_mbps=0.0):
        self._f = open(filepath, "rb")
        self._size = os.path.getsize(filepath)
        self._read_bytes = 0
        self._start_time = time.time()
        self._win_start = self._start_time
        self._win_bytes = 0
        self._cb = progress_cb
        self._min_speed_mbps = min_speed_mbps

    def __len__(self):
        return self._size

    def tell(self):
        return self._f.tell()

    def seek(self, offset, whence=0):
        pos = self._f.seek(offset, whence)
        if pos == 0:
            self._read_bytes = 0
            self._start_time = time.time()
            self._win_start = self._start_time
            self._win_bytes = 0
        return pos

    def read(self, size=-1):
        read_size = max(size, 524288) if size > 0 else size
        chunk = self._f.read(read_size)
        if chunk:
            now = time.time()
            n = len(chunk)
            self._read_bytes += n
            self._win_bytes += n

            elapsed = max(now - self._start_time, 0.05)
            mb_done = self._read_bytes / (1024 * 1024)
            mb_total = self._size / (1024 * 1024)
            pct = min(100, int((self._read_bytes / max(self._size, 1)) * 100))

            win_elapsed = now - self._win_start
            live_speed = (self._win_bytes / (1024 * 1024)) / max(win_elapsed, 0.05) if win_elapsed >= 1.5 else (mb_done / elapsed)
            self._cb(pct, mb_done, mb_total, live_speed)

            if elapsed >= 5.0 and win_elapsed >= 6.0:
                if self._min_speed_mbps > 0 and pct < SLOW_NODE_CUTOFF_PCT and live_speed < self._min_speed_mbps:
                    raise SlowStorageNodeError(f"Slow node ({live_speed:.2f} MB/s)")
                self._win_start = now
                self._win_bytes = 0
        return chunk

    def close(self):
        self._f.close()


def format_duration(seconds):
    sec = int(max(seconds, 1))
    mins, rem = divmod(sec, 60)
    return f"{mins}m {rem:02d}s" if mins else f"{rem}s"


def amharic_to_latin(text):
    out = []
    chars = list(text.strip())
    for idx, ch in enumerate(chars):
        code = ord(ch)
        if 0x1200 <= code <= 0x1357:
            base = (code // 8) * 8
            order = code % 8
            cons = ETHIOPIC_CONSONANTS.get(base)
            if cons is not None and order < 8:
                is_word_end = (idx + 1 == len(chars)) or (not (0x1200 <= ord(chars[idx + 1]) <= 0x1357))
                if cons == "":
                    vowel = GLOTTAL_VOWELS[order]
                elif order == 5 and is_word_end:
                    vowel = ""
                else:
                    vowel = ETHIOPIC_VOWELS[order]
                out.append(cons + vowel)
                continue
        if ch.isalnum() and ord(ch) < 128:
            out.append(ch)
        elif ch in (" ", "-", "_"):
            out.append(" ")
    cleaned = re.sub(r"\s+", " ", "".join(out)).strip()
    return cleaned.title() if cleaned else "Series"


def normalize_title(raw, msg):
    base = raw
    if not base:
        text = (msg.raw_text or "").strip()
        if text:
            base = text.splitlines()[0].strip()
        elif msg.file and msg.file.name:
            base = msg.file.name.strip()
        else:
            base = f"Episode_{msg.id}"
    clean = re.sub(r"\.(mp4|mkv|avi|mov|webm|flv|ts|wmv|m4v)$", "", base, flags=re.I).strip()
    return f"{clean}.mp4"


def build_remote_name(display_title):
    clean_base = re.sub(r"\.mp4$", "", display_title, flags=re.I).strip()
    m = re.match(r"^(.*?)\s*ክፍል\s*(\d+)", clean_base)
    if m and m.group(1).strip():
        series_name = m.group(1).strip()
        ep_num = m.group(2)
    else:
        series_name = clean_base
        ep_num = None

    latin_series = amharic_to_latin(series_name)
    file_series = re.sub(r"[^A-Za-z0-9]+", "_", latin_series).strip("_") or "Series"
    return f"{file_series}_Ep{ep_num}.mp4" if ep_num else f"{file_series}.mp4"


def probe_video(filepath):
    proc = subprocess.run(
        ["ffmpeg", "-i", filepath],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        errors="replace",
    )
    info = proc.stderr
    duration = 0.0
    m = re.search(r"Duration:\s*(\d+):(\d+):(\d+(?:\.\d+)?)", info)
    if m:
        duration = int(m.group(1)) * 3600 + int(m.group(2)) * 60 + float(m.group(3))

    has_h264 = bool(re.search(r"Video:\s*h264", info, re.I))
    has_aac = bool(re.search(r"Audio:\s*aac", info, re.I)) or ("Audio:" not in info)
    return duration, (has_h264 and has_aac)


def prepare_web_mp4(input_path, output_path, orig_filename="", reporter=None, keep_direct=False):
    if keep_direct and os.path.exists(input_path):
        if reporter:
            reporter.update("⚡ Using original file directly (no rename/re-encode)...", force=True)
        return input_path

    max_bytes = MAX_UNTOUCHED_MP4_MB * 1024 * 1024
    target_bytes = TARGET_COMPRESSED_MB * 1024 * 1024
    input_bytes = os.path.getsize(input_path)
    duration, is_h264_aac = probe_video(input_path)

    # Fast remux for ANY container (MP4, MKV, TS, MOV, etc.) that already uses H.264 + AAC
    if is_h264_aac and input_bytes <= max_bytes:
        if reporter:
            reporter.update("⚡ Fast remuxing to web MP4 (no re-encode needed)...", force=True)
        res = subprocess.run(
            [
                "ffmpeg", "-y", "-i", input_path,
                "-map", "0:v:0", "-map", "0:a:0?",
                "-c", "copy", "-movflags", "+faststart",
                output_path,
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        if res.returncode == 0 and os.path.exists(output_path) and os.path.getsize(output_path) > 0:
            return output_path

    safe_duration = max(duration, 10.0)
    total_kbps = int((target_bytes * 8) / safe_duration / 1000)
    audio_kbps = 96
    video_kbps = max(400, min(total_kbps - audio_kbps, 1600))

    if reporter:
        reporter.update(f"⚙️ Fast converting to 720p MP4 ({video_kbps} kbps, ultrafast)...", force=True)

    cmd = [
        "ffmpeg", "-y", "-i", input_path,
        "-map", "0:v:0", "-map", "0:a:0?",
        "-vf", "scale='min(1280,iw)':-2",
        "-c:v", "libx264", "-preset", "ultrafast", "-threads", "0",
        "-profile:v", "main", "-level", "4.0", "-pix_fmt", "yuv420p",
        "-b:v", f"{video_kbps}k",
        "-maxrate", f"{int(video_kbps * 1.15)}k",
        "-bufsize", f"{int(video_kbps * 2)}k",
        "-c:a", "aac", "-b:a", f"{audio_kbps}k", "-ac", "2",
        "-movflags", "+faststart",
        output_path,
    ]
    res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, errors="replace")
    if res.returncode != 0 or not os.path.exists(output_path) or os.path.getsize(output_path) == 0:
        raise RuntimeError(f"FFmpeg failed: {res.stderr[-300:]}")
    return output_path


def _random_suffix(length=6):
    alphabet = string.ascii_lowercase + string.digits
    return "".join(random.choice(alphabet) for _ in range(length))


def pick_active_archive_item(force_new=False):
    """Uses fresh arc-bin- vaults when USE_NEW_VAULTS_ONLY or force_new is True."""
    max_bytes = MAX_GB_PER_ITEM * (1024 ** 3)

    if not USE_NEW_VAULTS_ONLY and not force_new:
        existing_candidates = [PRIMARY_ITEM_ID] + [
            f"{VAULT_PREFIX}{i}" for i in range(2, EXISTING_VAULT_MAX + 1)
        ]
        for item_id in existing_candidates:
            try:
                res = requests.get(f"https://archive.org/metadata/{item_id}", timeout=8)
                if not res.ok:
                    continue
                data = res.json() if res.text else {}
                if not data or not data.get("metadata"):
                    continue

                files = data.get("files", [])
                mp4_files = [f for f in files if str(f.get("name", "")).lower().endswith(".mp4")]
                total_bytes = sum(int(f.get("size", 0) or 0) for f in mp4_files)

                if len(mp4_files) < MAX_EPISODES_PER_ITEM and total_bytes < max_bytes:
                    return item_id, False
            except Exception:
                continue

    for _ in range(10):
        new_id = f"{NEW_VAULT_PREFIX}{random.randint(13, 999)}-{_random_suffix(6)}"
        try:
            res = requests.get(f"https://archive.org/metadata/{new_id}", timeout=8)
            data = res.json() if (res.ok and res.text) else {}
            if not data or not data.get("metadata"):
                return new_id, True
        except Exception:
            return new_id, True

    return f"{NEW_VAULT_PREFIX}{_random_suffix(8)}", True


def _put_to_bucket(filepath, item_id, remote_name, is_new_bucket, reporter=None, max_attempts=2, min_speed=MIN_SUPER_SPEED_MBPS, try_range=(1, 2)):
    base_url = f"https://s3.us.archive.org/{item_id}/{remote_name}"
    file_size = os.path.getsize(filepath)
    headers = {
        "Authorization": f"LOW {IA_ACCESS_KEY}:{IA_SECRET_KEY}",
        "User-Agent": "ArchiveUploader/3.1",
        "Content-Type": "video/mp4",
        "Content-Length": str(file_size),
        "Connection": "close",
        "x-archive-auto-make-bucket": "1",
        "x-archive-queue-derive": "0",
    }
    if is_new_bucket:
        headers["x-archive-size-hint"] = str(MAX_GB_PER_ITEM * (1024 ** 3))
        headers["x-archive-meta-mediatype"] = "movies"
        headers["x-archive-meta-collection"] = "opensource_movies"
        headers["x-archive-meta-title"] = item_id

    last_err = ""
    for attempt in range(1, max_attempts + 1):
        url = base_url
        active_node = "s3.us.archive.org"
        current_try = try_range[0] + attempt - 1
        tag = f" [Try {current_try}/10]" if min_speed > 0 else " [Steady Retry]"

        def on_upload_chunk(pct, mb_done, mb_total, speed):
            if reporter:
                reporter.update(
                    f"☁️ Uploading to {item_id} ({active_node}){tag}: {pct}% ({mb_done:.1f} / {mb_total:.1f} MB)\n⚡ Speed: {speed:.2f} MB/s"
                )

        reader = ProgressFileReader(filepath, on_upload_chunk, min_speed_mbps=min_speed)
        session = requests.Session()
        t_up = time.time()
        try:
            for _ in range(4):
                reader.seek(0)
                t_up = time.time()
                resp = session.put(
                    url,
                    data=reader,
                    headers=headers,
                    allow_redirects=False,
                    timeout=(25, UPLOAD_SOCKET_TIMEOUT_SEC),
                )
                if resp.status_code in (301, 302, 307, 308) and "Location" in resp.headers:
                    url = resp.headers["Location"]
                    host = urlparse(url).hostname or ""
                    if host:
                        active_node = host.split(".")[0]
                    continue
                break

            if resp.status_code in (200, 201):
                up_sec = max(time.time() - t_up, 0.1)
                avg_speed = (file_size / (1024 * 1024)) / up_sec
                return avg_speed

            last_err = f"HTTP {resp.status_code}: {resp.text[:200]}"
        except SlowStorageNodeError as e:
            last_err = str(e)
            if reporter:
                reporter.update(f"🔄 {last_err} on {active_node}{tag} — switching to faster server...", force=True)
            time.sleep(1.5)
            continue
        except requests.RequestException as e:
            last_err = str(e)
        finally:
            reader.close()
            session.close()

        if attempt < max_attempts:
            wait_sec = 2 + random.randint(1, 3)
            if reporter:
                reporter.update(f"⏳ Archive S3 busy, retrying in {wait_sec}s...", force=True)
            time.sleep(wait_sec)

    raise RuntimeError(f"Archive S3 error -> {last_err}")


def upload_to_archive_direct(filepath, remote_name, reporter=None, job_start_time=None):
    start_ts = job_start_time or time.time()
    if QUEUE_ID and not DIRECT_STORAGE:
        time.sleep(2)

    item_id, is_new_bucket = pick_active_archive_item()
    if is_new_bucket and reporter:
        reporter.update(f"🆕 Using fresh 100 GB storage vault: {item_id}...", force=True)

    fast_stages = [
        (6, MIN_SUPER_SPEED_MBPS, (1, 6)),
        (4, MIN_FAST_SPEED_MBPS,  (7, 10)),
    ]
    for max_att, min_spd, t_range in fast_stages:
        if (time.time() - start_ts) >= MAX_JOB_RUNTIME_SEC:
            break
        try:
            avg_speed = _put_to_bucket(
                filepath,
                item_id,
                remote_name,
                is_new_bucket,
                reporter=reporter,
                max_attempts=max_att,
                min_speed=min_spd,
                try_range=t_range,
            )
            return f"{BRIDGE_DOMAIN}/ia/{item_id}/{remote_name}", avg_speed
        except RuntimeError:
            pass

    # All 10 fast tries missed -> rotate to a fresh vault and cap steady retries cleanly
    item_id, is_new_bucket = pick_active_archive_item(force_new=True)
    if reporter:
        reporter.update(f"🆕 Rotating to fresh vault {item_id} for steady upload...", force=True)

    last_err = "Steady retries exhausted"
    for steady_round in range(1, MAX_STEADY_ROUNDS + 1):
        if (time.time() - start_ts) >= MAX_JOB_RUNTIME_SEC:
            last_err = "Reached 35-minute safety limit before GitHub timeout"
            break
        if reporter:
            reporter.update(
                f"🔄 Uploading to {item_id} (steady round {steady_round}/{MAX_STEADY_ROUNDS})...",
                force=True,
            )
        try:
            avg_speed = _put_to_bucket(
                filepath,
                item_id,
                remote_name,
                is_new_bucket,
                reporter=reporter,
                max_attempts=2,
                min_speed=0.0,
                try_range=(11, 12),
            )
            return f"{BRIDGE_DOMAIN}/ia/{item_id}/{remote_name}", avg_speed
        except RuntimeError as e:
            last_err = str(e)
            if reporter:
                reporter.update(f"⏳ Retrying Archive.org upload in 5s ({last_err[:90]})...", force=True)
            time.sleep(5)

    raise RuntimeError(f"Archive.org upload skipped after steady retries -> {last_err}")


def notify_queue_next(status="done"):
    if not CALLBACK_URL:
        return
    headers = {}
    if CALLBACK_SECRET:
        headers["X-Telegram-Bot-Api-Secret-Token"] = CALLBACK_SECRET
    payload = {"action": "archive_done", "queue_id": QUEUE_ID, "status": status}
    for attempt in range(1, 4):
        try:
            requests.post(CALLBACK_URL, json=payload, headers=headers, timeout=15)
            return
        except Exception as e:
            print(f"Callback warning (try {attempt}/3): {e}")
            if attempt < 3:
                time.sleep(3)


async def resolve_chat_entity(client, target_id, label):
    """Resolves channel/chat entities across normal & archived chats or reports which account needs access."""
    target_str = str(target_id).strip()
    if not target_str.lstrip("-").isdigit():
        return await client.get_input_entity(target_str)

    peer_int = int(target_str)
    raw_channel_id = abs(peer_int) - 1000000000000 if target_str.startswith("-100") else abs(peer_int)

    for folder_id in (0, 1):
        try:
            async for dialog in client.iter_dialogs(limit=None, folder=folder_id):
                ent_id = getattr(dialog.entity, "id", None)
                if dialog.id == peer_int or ent_id == raw_channel_id or dialog.id == -raw_channel_id:
                    return dialog.input_entity
        except Exception:
            pass

    try:
        return await client.get_input_entity(peer_int)
    except Exception:
        try:
            return await client.get_input_entity(PeerChannel(raw_channel_id))
        except Exception:
            me = await client.get_me()
            acct = f"{me.first_name or ''} (@{me.username})" if getattr(me, "username", None) else f"{me.first_name or 'Account'} (ID: {me.id})"
            raise RuntimeError(f"Telegram account {acct} is not a member of {label} ({target_id}). Add it to that channel first.")


async def main():
    t0 = time.time()
    clean_header = re.sub(r"\.mp4$", "", RAW_TITLE, flags=re.I).strip() or f"Episode {MESSAGE_ID}"
    reporter = LiveTelegramProgress(clean_header)

    try:
        async with TelegramClient(
            StringSession(STRING_SESSION),
            API_ID,
            API_HASH,
            request_retries=15,
            connection_retries=15,
            retry_delay=3,
            flood_sleep_threshold=60,
        ) as client:
            source_entity = await resolve_chat_entity(client, BOT_PEER, "Source Channel")
            storage_entity = await resolve_chat_entity(client, STORAGE_CHANNEL_ID, "Website Movie Storage")

            msg = None
            for fetch_try in range(1, 5):
                try:
                    msg = await client.get_messages(source_entity, ids=MESSAGE_ID)
                    break
                except Exception as fetch_exc:
                    if fetch_try == 4:
                        raise
                    reporter.update(f"⏳ Retrying Telegram message fetch ({fetch_try}/4): {str(fetch_exc)[:60]}", force=True)
                    await asyncio.sleep(4)

            if not msg or not msg.media:
                raise RuntimeError(f"Message {MESSAGE_ID} not found or has no media in chat {BOT_PEER}")

            orig_filename = (msg.file.name if msg.file and msg.file.name else "")
            display_title = normalize_title(RAW_TITLE, msg)
            clean_label = re.sub(r"\.mp4$", "", display_title, flags=re.I).strip()
            reporter.title = clean_label
            remote_name = build_remote_name(display_title)

            dl_start = time.time()
            def on_dl_progress(received, total):
                if not total:
                    return
                elapsed = max(time.time() - dl_start, 0.05)
                mb_done = received / (1024 * 1024)
                mb_total = total / (1024 * 1024)
                pct = min(100, int((received / total) * 100))
                speed = mb_done / elapsed
                reporter.update(
                    f"⬇️ Downloading from Telegram: {pct}% ({mb_done:.1f} / {mb_total:.1f} MB)\n⚡ Speed: {speed:.2f} MB/s"
                )

            raw_path = "/tmp/raw_video"
            for dl_try in range(1, 6):
                try:
                    dl_start = time.time()
                    reporter.update(
                        "⬇️ Downloading from Telegram: 0%..." if dl_try == 1 else f"🔄 Telegram connection hiccup, retrying download ({dl_try}/5)...",
                        force=True,
                    )
                    if msg.document:
                        await client.download_file(msg.document, raw_path, part_size_kb=512, progress_callback=on_dl_progress)
                    else:
                        raw_path = await msg.download_media(file=raw_path, progress_callback=on_dl_progress)
                    if os.path.exists(raw_path) and os.path.getsize(raw_path) > 0:
                        break
                    raise RuntimeError("Downloaded file is empty")
                except Exception as dl_exc:
                    if dl_try == 5:
                        raise
                    reporter.update(f"⏳ Telegram download retry in 5s ({str(dl_exc)[:60]})...", force=True)
                    await asyncio.sleep(5)

            ready_path = "/tmp/ready_episode.mp4"
            upload_path = prepare_web_mp4(
                raw_path,
                ready_path,
                orig_filename,
                reporter,
                keep_direct=DIRECT_STORAGE,
            )

            reporter.update("☁️ Hunting fastest Archive.org server (10 fast tries)...", force=True)
            stream_url, avg_upload_mbps = upload_to_archive_direct(
                upload_path,
                remote_name,
                reporter,
                job_start_time=t0,
            )

            for send_try in range(1, 7):
                try:
                    if DIRECT_STORAGE:
                        post_text = f"{clean_label} — Stream link ready:\n{stream_url}"
                        reply_id = REPLY_TO_MESSAGE_ID or MESSAGE_ID
                        await client.send_message(storage_entity, post_text, reply_to=reply_id)
                    else:
                        post_text = f"{display_title} — Stream link ready:\n{stream_url}"
                        await client.send_message(storage_entity, post_text)
                    break
                except Exception as send_exc:
                    if send_try == 6:
                        raise
                    reporter.update(f"⏳ Retrying Telegram reply ({send_try}/6): {str(send_exc)[:60]}", force=True)
                    await asyncio.sleep(4)

            total_elapsed = format_duration(time.time() - t0)
            reporter.update(
                f"🎉 Uploaded in {total_elapsed} (avg {avg_upload_mbps:.2f} MB/s)\n🔗 {stream_url}",
                force=True,
            )
            print(f"SUCCESS in {total_elapsed} -> {stream_url}")
    except Exception as exc:
        reporter.update(f"❌ Upload failed (moving to next episode): {str(exc)[:180]}", force=True)
        notify_queue_next("failed")
        raise
    else:
        notify_queue_next("done")


if __name__ == "__main__":
    asyncio.run(main())
