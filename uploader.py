import os
import re
import json
import time
import random
import string
import asyncio
import threading
import subprocess
from urllib.parse import urlparse
import requests
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.types import PeerChannel, InputDocumentFileLocation
from telethon.tl.functions.upload import GetFileRequest
from telethon.errors import FloodWaitError, FileReferenceExpiredError

try:
    import cryptg  # noqa: F401
    CRYPTG_OK = True
except Exception:
    CRYPTG_OK = False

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
CALLBACK_MARKER = "/tmp/callback_sent"

# Existing vaults stay untouched so old stream links keep working
PRIMARY_ITEM_ID = "vip-promo_202612"
VAULT_PREFIX = "natimovies-vault-"
EXISTING_VAULT_MAX = 12

# Fresh neutral arc-bin- vaults for new uploads
USE_NEW_VAULTS_ONLY = True
NEW_VAULT_PREFIX = "arc-bin-"
MAX_EPISODES_PER_ITEM = 350
MAX_GB_PER_ITEM = 100

# Video compatibility & size policy
MAX_UNTOUCHED_MP4_MB = 500      # <= 500 MB + MP4 + H.264/yuv420p + stereo AAC -> direct upload (0s FFmpeg)
TARGET_MIN_COMPRESSED_MB = 280
TARGET_MAX_COMPRESSED_MB = 460

# Speed, cooldown & safety limits
TELEGRAM_DL_CONCURRENCY = 8     # Concurrent pipelined 512 KB chunk requests
COOLDOWN_SEC = 18               # 15-20s cooldown when GitHub / Archive.org / Telegram restricts
UPLOAD_CHUNK_BYTES = 1024 * 1024  # 1 MB streaming read buffer
UPLOAD_SOCKET_TIMEOUT_SEC = 150
MAX_JOB_RUNTIME_SEC = 23 * 60   # Exit cleanly before GitHub Actions' 28-minute timeout
PROGRESS_INTERVAL_SEC = 3.5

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


class ArchiveRestrictedError(Exception):
    pass


class LiveTelegramProgress:
    """Non-blocking background reporter so Telegram edits never stall downloads/uploads."""

    def __init__(self, title):
        self.title = title
        self.last_sent = 0.0
        self.last_text = ""
        self._enabled = bool(PROGRESS_URL and STATUS_CHAT_ID and STATUS_MESSAGE_ID and STATUS_MESSAGE_ID != 0)
        self._lock = threading.Lock()
        self._pending_text = None
        self._in_flight = False
        self._event = threading.Event()
        self._stop = False
        self._thread = None
        if self._enabled:
            self._thread = threading.Thread(target=self._worker, daemon=True)
            self._thread.start()

    def _post(self, text):
        headers = {}
        if CALLBACK_SECRET:
            headers["X-Telegram-Bot-Api-Secret-Token"] = CALLBACK_SECRET
        try:
            requests.post(
                PROGRESS_URL,
                json={
                    "chat_id": STATUS_CHAT_ID,
                    "message_id": STATUS_MESSAGE_ID,
                    "text": text,
                },
                headers=headers,
                timeout=5,
            )
        except Exception:
            pass

    def _worker(self):
        while not self._stop:
            self._event.wait(timeout=1.0)
            self._event.clear()
            while not self._stop:
                with self._lock:
                    text = self._pending_text
                    self._pending_text = None
                    if not text:
                        break
                    self._in_flight = True
                try:
                    self._post(text)
                finally:
                    with self._lock:
                        self._in_flight = False

    def update(self, body, force=False):
        if not self._enabled:
            return
        now = time.time()
        if not force and (now - self.last_sent) < PROGRESS_INTERVAL_SEC:
            return
        full_text = f"✅ {self.title}\n{body}"
        if full_text == self.last_text:
            return
        self.last_sent = now
        self.last_text = full_text
        with self._lock:
            self._pending_text = full_text
        self._event.set()

    def flush(self):
        if not self._enabled:
            return
        deadline = time.time() + 4.0
        while time.time() < deadline:
            with self._lock:
                pending = self._pending_text
                busy = self._in_flight
            if not pending and not busy:
                return
            time.sleep(0.15)
        with self._lock:
            leftover = self._pending_text
            self._pending_text = None
        if leftover:
            self._post(leftover)

    def close(self):
        self.flush()
        self._stop = True
        self._event.set()


class ProgressFileReader:
    def __init__(self, filepath, progress_cb, min_speed_mbps=0.0, cutoff_pct=15, max_waste_mb=40.0, stall_floor_mbps=0.0, win_sec=7.0):
        self._f = open(filepath, "rb")
        self._size = os.path.getsize(filepath)
        self._read_bytes = 0
        self._start_time = time.time()
        self._win_start = self._start_time
        self._win_bytes = 0
        self._slow_windows = 0
        self._cb = progress_cb
        self._min_speed_mbps = min_speed_mbps
        self._cutoff_pct = cutoff_pct
        self._max_waste_mb = max_waste_mb
        self._stall_floor_mbps = stall_floor_mbps
        self._win_sec = win_sec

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
            self._slow_windows = 0
        return pos

    def read(self, size=-1):
        read_size = max(size, UPLOAD_CHUNK_BYTES) if size > 0 else size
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
            live_speed = (
                (self._win_bytes / (1024 * 1024)) / max(win_elapsed, 0.05)
                if win_elapsed >= 1.5
                else (mb_done / elapsed)
            )
            self._cb(pct, mb_done, mb_total, live_speed)

            if elapsed >= self._win_sec and win_elapsed >= self._win_sec:
                # Early aggressive cutoff during initial fast-node hunt
                if (
                    self._min_speed_mbps > 0
                    and pct < self._cutoff_pct
                    and mb_done < self._max_waste_mb
                    and live_speed < self._min_speed_mbps
                ):
                    raise SlowStorageNodeError(f"Slow node ({live_speed:.2f} MB/s)")

                # Mid-upload stall detector so a crawling node never drags an upload out 15+ min
                if self._stall_floor_mbps > 0 and pct < 80:
                    if live_speed < self._stall_floor_mbps:
                        self._slow_windows += 1
                        if self._slow_windows >= 2:
                            raise SlowStorageNodeError(f"Speed dropped to {live_speed:.2f} MB/s")
                    else:
                        self._slow_windows = 0

                self._win_start = now
                self._win_bytes = 0
        return chunk

    def close(self):
        self._f.close()


def format_duration(seconds):
    sec = int(max(seconds, 1))
    mins, rem = divmod(sec, 60)
    return f"{mins}m {rem:02d}s" if mins else f"{rem}s"


def is_permanent_error(err_text):
    low = (err_text or "").lower()
    markers = (
        "not found or has no media",
        "is not a member of",
        "channelprivateerror",
        "messageidinvaliderror",
    )
    return any(m in low for m in markers)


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


def mp4_has_faststart(filepath):
    try:
        file_size = os.path.getsize(filepath)
        with open(filepath, "rb") as f:
            pos = 0
            while pos + 8 <= file_size:
                f.seek(pos)
                header = f.read(16)
                if len(header) < 8:
                    return False
                box_size = int.from_bytes(header[0:4], "big")
                box_type = header[4:8]
                if box_size == 1:
                    if len(header) < 16:
                        return False
                    box_size = int.from_bytes(header[8:16], "big")
                elif box_size == 0:
                    box_size = file_size - pos
                if box_size < 8:
                    return False
                if box_type == b"moov":
                    return True
                if box_type == b"mdat":
                    return False
                pos += box_size
    except Exception:
        return False
    return False


def probe_video_info(filepath, orig_filename="", mime_type=""):
    info = {
        "duration": 0.0,
        "is_mp4_container": False,
        "video_ok": False,
        "audio_ok": False,
        "has_audio": False,
        "audio_bps": 0,
        "has_video": False,
    }
    try:
        proc = subprocess.run(
            [
                "ffprobe",
                "-v", "error",
                "-print_format", "json",
                "-show_format",
                "-show_streams",
                filepath,
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            errors="replace",
            timeout=30,
        )
        if proc.returncode != 0 or not proc.stdout.strip():
            return info
        data = json.loads(proc.stdout)
    except Exception:
        return info

    fmt = data.get("format") or {}
    format_name = str(fmt.get("format_name", "")).lower()
    ext = os.path.splitext(orig_filename or "")[1].lower()
    mime = (mime_type or "").lower()

    non_mp4_exts = (".mkv", ".avi", ".mov", ".webm", ".flv", ".ts", ".wmv", ".m4v", ".3gp", ".ogv")
    non_mp4_formats = ("matroska", "avi", "webm", "mpegts", "flv", "asf")
    mime_ok = (mime == "" or mime.startswith("video/mp4") or mime == "application/octet-stream")
    info["is_mp4_container"] = (
        "mp4" in format_name
        and ext not in non_mp4_exts
        and not any(f in format_name for f in non_mp4_formats)
        and mime_ok
    )

    try:
        info["duration"] = float(fmt.get("duration") or 0.0)
    except (ValueError, TypeError):
        info["duration"] = 0.0

    video_stream = None
    audio_stream = None
    for s in data.get("streams") or []:
        ctype = str(s.get("codec_type", "")).lower()
        disp = s.get("disposition") or {}
        if ctype == "video" and not int(disp.get("attached_pic", 0) or 0) and video_stream is None:
            video_stream = s
        elif ctype == "audio" and audio_stream is None:
            audio_stream = s

    if video_stream:
        info["has_video"] = True
        v_codec = str(video_stream.get("codec_name", "")).lower()
        pix_fmt = str(video_stream.get("pix_fmt", "")).lower()
        info["video_ok"] = (v_codec == "h264" and pix_fmt in ("yuv420p", "yuvj420p"))
        if info["duration"] <= 0:
            try:
                info["duration"] = float(video_stream.get("duration") or 0.0)
            except (ValueError, TypeError):
                pass

    if audio_stream:
        info["has_audio"] = True
        a_codec = str(audio_stream.get("codec_name", "")).lower()
        channels = int(audio_stream.get("channels", 2) or 2)
        try:
            audio_bps = int(audio_stream.get("bit_rate") or 0)
        except (ValueError, TypeError):
            audio_bps = 0
        info["audio_bps"] = audio_bps
        info["audio_ok"] = (a_codec == "aac" and channels <= 2)
    else:
        info["audio_ok"] = True

    return info


def prepare_web_mp4(input_path, output_path, orig_filename="", mime_type="", reporter=None):
    max_bytes = MAX_UNTOUCHED_MP4_MB * 1024 * 1024
    input_bytes = os.path.getsize(input_path)
    mb_size = input_bytes / (1024 * 1024)
    info = probe_video_info(input_path, orig_filename=orig_filename, mime_type=mime_type)

    # 1. Ready MP4 <= 500 MB -> upload directly (0s FFmpeg)
    if (
        input_bytes <= max_bytes
        and info["is_mp4_container"]
        and info["video_ok"]
        and info["audio_ok"]
        and mp4_has_faststart(input_path)
    ):
        if reporter:
            reporter.update(f"⚡ Direct upload ({mb_size:.0f} MB MP4 ≤ 500MB)", force=True)
        return input_path, "direct"

    # 2. <= 500 MB with H.264/yuv420p + stereo AAC -> instant remux (no video re-encode)
    if input_bytes <= max_bytes and info["video_ok"] and info["audio_ok"]:
        if reporter:
            reporter.update(f"⚡ Fast remuxing {mb_size:.0f} MB to web MP4 (no re-encode)...", force=True)
        res = subprocess.run(
            [
                "ffmpeg", "-y", "-v", "error", "-i", input_path,
                "-map", "0:v:0", "-map", "0:a:0?",
                "-c", "copy", "-movflags", "+faststart",
                output_path,
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            errors="replace",
            timeout=180,
        )
        if res.returncode == 0 and os.path.exists(output_path) and os.path.getsize(output_path) > 0:
            if os.path.abspath(input_path) != os.path.abspath(output_path):
                try:
                    os.remove(input_path)
                except OSError:
                    pass
            return output_path, "remux"

    # 3. <= 500 MB with H.264/yuv420p + non-AAC/surround audio -> copy video, convert audio only
    if input_bytes <= max_bytes and info["video_ok"] and not info["audio_ok"]:
        if reporter:
            reporter.update(f"⚡ Audio -> AAC ({mb_size:.0f} MB, video copy)...", force=True)
        res = subprocess.run(
            [
                "ffmpeg", "-y", "-v", "error", "-i", input_path,
                "-map", "0:v:0", "-map", "0:a:0?",
                "-c:v", "copy",
                "-c:a", "aac", "-b:a", "96k", "-ac", "2",
                "-movflags", "+faststart",
                output_path,
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            errors="replace",
            timeout=240,
        )
        if res.returncode == 0 and os.path.exists(output_path) and os.path.getsize(output_path) > 0:
            if os.path.abspath(input_path) != os.path.abspath(output_path):
                try:
                    os.remove(input_path)
                except OSError:
                    pass
            return output_path, "audio-aac"

    # 4. > 500 MB or non-H.264 / incompatible format -> full 720p MP4 conversion
    safe_duration = max(info.get("duration", 0.0) or 0.0, 10.0)
    target_mb = min(
        TARGET_MAX_COMPRESSED_MB,
        max(TARGET_MIN_COMPRESSED_MB, int((safe_duration / 60.0) * 6.0)),
    )
    target_bytes = target_mb * 1024 * 1024
    copy_audio = info.get("audio_ok", False) and info.get("has_audio", False) and info.get("audio_bps", 0) <= 192000
    audio_kbps = 96 if info.get("has_audio", True) else 0
    total_kbps = int((target_bytes * 8) / safe_duration / 1000)
    video_kbps = max(450, min(total_kbps - audio_kbps, 1600))

    reason = f"{mb_size:.0f}MB >500MB" if input_bytes > max_bytes else f"{mb_size:.0f}MB codec/fmt"
    if reporter:
        reporter.update(f"⚙️ Converting ({reason}, {video_kbps}k)...", force=True)

    cmd = [
        "ffmpeg", "-y", "-v", "error", "-i", input_path,
        "-map", "0:v:0", "-map", "0:a:0?",
        "-vf", "scale='trunc(min(1280,iw)/2)*2':-2",
        "-c:v", "libx264", "-preset", "ultrafast", "-threads", "0",
        "-profile:v", "main", "-level", "4.0", "-pix_fmt", "yuv420p",
        "-b:v", f"{video_kbps}k",
        "-maxrate", f"{int(video_kbps * 1.15)}k",
        "-bufsize", f"{int(video_kbps * 2)}k",
    ]
    if copy_audio:
        cmd.extend(["-c:a", "copy"])
    elif info.get("has_audio", True):
        cmd.extend(["-c:a", "aac", "-b:a", "96k", "-ac", "2"])
    cmd.extend(["-movflags", "+faststart", output_path])

    res = subprocess.run(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        errors="replace",
        timeout=900,
    )
    if res.returncode != 0 or not os.path.exists(output_path) or os.path.getsize(output_path) == 0:
        raise RuntimeError(f"FFmpeg failed: {res.stderr[-300:]}")

    if os.path.abspath(input_path) != os.path.abspath(output_path):
        try:
            os.remove(input_path)
        except OSError:
            pass
    return output_path, f"encode({reason})"


def _random_suffix(length=8):
    alphabet = string.ascii_lowercase + string.digits
    return "".join(random.choice(alphabet) for _ in range(length))


def new_fresh_bucket_id():
    return f"{NEW_VAULT_PREFIX}{random.randint(13, 999)}-{_random_suffix(8)}"


def pick_active_archive_item(force_new=False):
    max_bytes = MAX_GB_PER_ITEM * (1024 ** 3)

    if not USE_NEW_VAULTS_ONLY and not force_new:
        existing_candidates = [PRIMARY_ITEM_ID] + [
            f"{VAULT_PREFIX}{i}" for i in range(2, EXISTING_VAULT_MAX + 1)
        ]
        for item_id in existing_candidates:
            try:
                res = requests.get(f"https://archive.org/metadata/{item_id}", timeout=6)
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

    return new_fresh_bucket_id(), True


def _put_to_bucket(
    filepath,
    item_id,
    remote_name,
    is_new_bucket,
    reporter=None,
    min_speed=0.0,
    cutoff_pct=15,
    max_waste_mb=40.0,
    stall_floor=0.0,
    win_sec=7.0,
    socket_timeout=UPLOAD_SOCKET_TIMEOUT_SEC,
    label="",
):
    base_url = f"https://s3.us.archive.org/{item_id}/{remote_name}"
    file_size = os.path.getsize(filepath)
    headers = {
        "Authorization": f"LOW {IA_ACCESS_KEY}:{IA_SECRET_KEY}",
        "User-Agent": "ArchiveUploader/4.0",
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

    url = base_url
    active_node = "s3.us.archive.org"

    def on_upload_chunk(pct, mb_done, mb_total, speed):
        if reporter:
            reporter.update(
                f"☁️ Uploading ({active_node}){label}: {pct}% ({mb_done:.1f} / {mb_total:.1f} MB)\n⚡ Speed: {speed:.2f} MB/s"
            )

    reader = ProgressFileReader(
        filepath,
        on_upload_chunk,
        min_speed_mbps=min_speed,
        cutoff_pct=cutoff_pct,
        max_waste_mb=max_waste_mb,
        stall_floor_mbps=stall_floor,
        win_sec=win_sec,
    )
    session = requests.Session()
    t_up = time.time()
    resp = None
    try:
        for _ in range(5):
            reader.seek(0)
            t_up = time.time()
            resp = session.put(
                url,
                data=reader,
                headers=headers,
                allow_redirects=False,
                timeout=(20, socket_timeout),
            )
            if resp.status_code in (301, 302, 307, 308) and "Location" in resp.headers:
                url = resp.headers["Location"]
                host = urlparse(url).hostname or ""
                if host:
                    active_node = host.split(".")[0]
                resp.close()
                continue
            break

        if resp is not None and resp.status_code in (200, 201):
            up_sec = max(time.time() - t_up, 0.1)
            avg_speed = (file_size / (1024 * 1024)) / up_sec
            return avg_speed, active_node

        code = resp.status_code if resp is not None else 0
        body = (resp.text or "")[:200] if resp is not None else "No response"
        low = body.lower()
        if code in (429, 503, 502, 504, 500, 403) or any(
            k in low for k in ("slowdown", "slow down", "rate", "too many", "busy", "overloaded")
        ):
            raise ArchiveRestrictedError(f"HTTP {code}: {body[:120]}")
        raise RuntimeError(f"HTTP {code}: {body[:160]}")
    except (SlowStorageNodeError, ArchiveRestrictedError):
        raise
    except requests.RequestException as e:
        raise ArchiveRestrictedError(f"Network error: {str(e)[:120]}")
    finally:
        reader.close()
        session.close()


def upload_to_archive_direct(filepath, remote_name, reporter=None, job_start_time=None):
    start_ts = job_start_time or time.time()
    # Each try rotates to a fresh bucket so Archive.org doesn't pin retries onto one slow node
    plan = [
        # (tries, min_speed, cutoff_pct, max_waste_mb, stall_floor, win_sec, socket_timeout, stage_name)
        (5, 6.0, 15, 40.0, 1.5, 7.0, 120, "Turbo"),
        (5, 3.0, 18, 50.0, 1.0, 8.0, 150, "Fast"),
        (6, 0.0, 15, 50.0, 0.9, 10.0, 180, "Steady"),
        (3, 0.0, 15, 50.0, 0.0, 12.0, 240, "Finish"),
    ]

    try_num = 0
    consecutive_slow = 0
    last_err = "Archive.org upload failed"

    for tries, min_spd, cut_pct, max_waste, stall_fl, win_s, sock_to, stage_name in plan:
        for _ in range(tries):
            if (time.time() - start_ts) >= MAX_JOB_RUNTIME_SEC:
                raise RuntimeError("Reached 23m safety limit — retrying same episode")

            try_num += 1
            item_id, is_new_bucket = pick_active_archive_item(force_new=True)
            label = f" [{stage_name} #{try_num}]"

            try:
                avg_speed, node = _put_to_bucket(
                    filepath,
                    item_id,
                    remote_name,
                    is_new_bucket,
                    reporter=reporter,
                    min_speed=min_spd,
                    cutoff_pct=cut_pct,
                    max_waste_mb=max_waste,
                    stall_floor=stall_fl,
                    win_sec=win_s,
                    socket_timeout=sock_to,
                    label=label,
                )
                return f"{BRIDGE_DOMAIN}/ia/{item_id}/{remote_name}", avg_speed, node
            except SlowStorageNodeError as e:
                last_err = str(e)
                consecutive_slow += 1
                if consecutive_slow >= 3:
                    consecutive_slow = 0
                    if reporter:
                        reporter.update(f"🧊 {last_err} — cooling down {COOLDOWN_SEC}s then switching server...", force=True)
                    time.sleep(COOLDOWN_SEC)
                else:
                    if reporter:
                        reporter.update(f"🔄 {last_err}{label} — jumping to faster server...", force=True)
                    time.sleep(1.5)
            except ArchiveRestrictedError as e:
                last_err = str(e)
                consecutive_slow = 0
                if reporter:
                    reporter.update(f"🧊 Archive.org busy/restricted — cooling down {COOLDOWN_SEC}s ({last_err[:70]})", force=True)
                time.sleep(COOLDOWN_SEC)
            except RuntimeError as e:
                last_err = str(e)
                consecutive_slow = 0
                if reporter:
                    reporter.update(f"🧊 Archive.org error — cooling down {COOLDOWN_SEC}s ({last_err[:70]})", force=True)
                time.sleep(COOLDOWN_SEC)

    raise RuntimeError(f"Archive.org upload exhausted retries -> {last_err}")


def notify_queue_next(status="done", error_msg="", permanent=False):
    if not CALLBACK_URL:
        return
    headers = {}
    if CALLBACK_SECRET:
        headers["X-Telegram-Bot-Api-Secret-Token"] = CALLBACK_SECRET
    payload = {
        "action": "archive_done",
        "queue_id": QUEUE_ID,
        "status": status,
        "error": (error_msg or "")[:200],
        "permanent": bool(permanent),
    }
    for attempt in range(1, 5):
        try:
            resp = requests.post(CALLBACK_URL, json=payload, headers=headers, timeout=20)
            if resp.ok:
                try:
                    with open(CALLBACK_MARKER, "w") as f:
                        f.write(status)
                except OSError:
                    pass
                return
        except Exception as e:
            print(f"Callback warning (try {attempt}/4): {e}")
        if attempt < 4:
            time.sleep(4)


async def resolve_chat_entity(client, target_id, label):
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
            acct = (
                f"{me.first_name or ''} (@{me.username})"
                if getattr(me, "username", None)
                else f"{me.first_name or 'Account'} (ID: {me.id})"
            )
            raise RuntimeError(f"Telegram account {acct} is not a member of {label} ({target_id}). Add it to that channel first.")


async def fast_download_document(client, source_entity, msg, dest_path, reporter=None, job_start_time=None):
    """Pipelined concurrent 512 KB chunk downloader with per-chunk retry & FloodWait cooldown."""
    doc = msg.document
    file_size = getattr(doc, "size", 0) or 0
    part_size = 512 * 1024  # Max Telegram GetFileRequest chunk size
    if file_size <= part_size * 2:
        return await client.download_file(doc, dest_path, part_size_kb=512)

    with open(dest_path, "wb") as f:
        f.truncate(file_size)

    queue = asyncio.Queue()
    for offset in range(0, file_size, part_size):
        queue.put_nowait(offset)

    location = InputDocumentFileLocation(
        id=doc.id,
        access_hash=doc.access_hash,
        file_reference=doc.file_reference,
        thumb_size="",
    )

    dc_id = doc.dc_id
    sender = None
    owns_borrow = False
    fd = os.open(dest_path, os.O_RDWR)
    ref_lock = asyncio.Lock()
    stop_event = asyncio.Event()
    state = {"received": 0, "err": None}
    dl_start = time.time()
    start_ts = job_start_time or dl_start

    try:
        if dc_id and dc_id != client.session.dc_id:
            sender = await client._borrow_exported_sender(dc_id)
            owns_borrow = True

        async def worker():
            nonlocal location
            while not stop_event.is_set():
                try:
                    offset = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return

                flood_waits = 0
                net_tries = 0
                while not stop_event.is_set():
                    if (time.time() - start_ts) >= MAX_JOB_RUNTIME_SEC:
                        state["err"] = RuntimeError("Reached 23m safety limit during download")
                        stop_event.set()
                        return
                    try:
                        req = GetFileRequest(location=location, offset=offset, limit=part_size)
                        res = await client._call(sender, req) if sender is not None else await client(req)
                        if not hasattr(res, "bytes") or not res.bytes:
                            raise RuntimeError("Empty chunk or CDN redirect")
                        os.pwrite(fd, res.bytes, offset)
                        state["received"] += len(res.bytes)
                        if reporter:
                            elapsed = max(time.time() - dl_start, 0.05)
                            mb_done = state["received"] / (1024 * 1024)
                            mb_total = file_size / (1024 * 1024)
                            pct = min(100, int((state["received"] / file_size) * 100))
                            speed = mb_done / elapsed
                            reporter.update(
                                f"⬇️ Downloading (x{TELEGRAM_DL_CONCURRENCY}): {pct}% ({mb_done:.1f} / {mb_total:.1f} MB)\n⚡ Speed: {speed:.2f} MB/s"
                            )
                        break
                    except FloodWaitError as fw:
                        flood_waits += 1
                        if flood_waits > 5:
                            state["err"] = fw
                            stop_event.set()
                            return
                        wait_s = max(int(getattr(fw, "seconds", 0) or 0) + 2, COOLDOWN_SEC)
                        if reporter:
                            reporter.update(f"🧊 Telegram rate-limit — cooling down {wait_s}s...", force=True)
                        await asyncio.sleep(wait_s)
                    except FileReferenceExpiredError:
                        net_tries += 1
                        if net_tries > 4:
                            state["err"] = RuntimeError("Telegram file reference expired repeatedly")
                            stop_event.set()
                            return
                        async with ref_lock:
                            refreshed = await client.get_messages(source_entity, ids=msg.id)
                            if refreshed and refreshed.document:
                                d = refreshed.document
                                location = InputDocumentFileLocation(
                                    id=d.id,
                                    access_hash=d.access_hash,
                                    file_reference=d.file_reference,
                                    thumb_size="",
                                )
                    except Exception as e:
                        net_tries += 1
                        if net_tries >= 4:
                            state["err"] = e
                            stop_event.set()
                            return
                        await asyncio.sleep(min(2 * net_tries, 6))

        tasks = [asyncio.create_task(worker()) for _ in range(TELEGRAM_DL_CONCURRENCY)]
        await asyncio.gather(*tasks)

        if state["err"] is not None:
            raise state["err"]
        if state["received"] < file_size:
            raise RuntimeError(f"Incomplete download ({state['received']}/{file_size})")
        return dest_path
    finally:
        os.close(fd)
        if owns_borrow and sender is not None:
            try:
                await client._return_exported_sender(sender)
            except Exception:
                pass


async def main():
    t0 = time.time()
    print(f"Starting uploader (cryptg={'ON' if CRYPTG_OK else 'OFF'}, dl_workers={TELEGRAM_DL_CONCURRENCY})")
    clean_header = re.sub(r"\.mp4$", "", RAW_TITLE, flags=re.I).strip() or f"Episode {MESSAGE_ID}"
    reporter = LiveTelegramProgress(clean_header)

    try:
        async with TelegramClient(
            StringSession(STRING_SESSION),
            API_ID,
            API_HASH,
            request_retries=10,
            connection_retries=10,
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
                except FloodWaitError as fw:
                    wait_s = max(int(getattr(fw, "seconds", 0) or 0) + 2, COOLDOWN_SEC)
                    reporter.update(f"🧊 Telegram rate-limit — cooling down {wait_s}s...", force=True)
                    await asyncio.sleep(wait_s)
                except Exception as fetch_exc:
                    if fetch_try == 4:
                        raise
                    reporter.update(f"⏳ Retrying Telegram message fetch ({fetch_try}/4): {str(fetch_exc)[:60]}", force=True)
                    await asyncio.sleep(4)

            if not msg or not msg.media:
                raise RuntimeError(f"Message {MESSAGE_ID} not found or has no media in chat {BOT_PEER}")

            orig_filename = msg.file.name if msg.file and msg.file.name else ""
            mime_type = (msg.file.mime_type or "").lower() if msg.file and getattr(msg.file, "mime_type", None) else ""
            display_title = normalize_title(RAW_TITLE, msg)
            clean_label = re.sub(r"\.mp4$", "", display_title, flags=re.I).strip()
            reporter.title = clean_label
            remote_name = build_remote_name(display_title)

            raw_path = "/tmp/raw_video"
            t_dl = time.time()
            dl_done = False

            if msg.document:
                try:
                    reporter.update(f"⬇️ Downloading (x{TELEGRAM_DL_CONCURRENCY}): 0%...", force=True)
                    await fast_download_document(
                        client,
                        source_entity,
                        msg,
                        raw_path,
                        reporter=reporter,
                        job_start_time=t0,
                    )
                    if os.path.exists(raw_path) and os.path.getsize(raw_path) > 0:
                        dl_done = True
                except Exception as fast_exc:
                    print(f"Fast download fallback triggered: {fast_exc}")
                    try:
                        if os.path.exists(raw_path):
                            os.remove(raw_path)
                    except OSError:
                        pass

            if not dl_done:
                def on_dl_progress(received, total):
                    if not total:
                        return
                    elapsed = max(time.time() - t_dl, 0.05)
                    mb_done = received / (1024 * 1024)
                    mb_total = total / (1024 * 1024)
                    pct = min(100, int((received / total) * 100))
                    speed = mb_done / elapsed
                    reporter.update(
                        f"⬇️ Downloading (fallback): {pct}% ({mb_done:.1f} / {mb_total:.1f} MB)\n⚡ Speed: {speed:.2f} MB/s"
                    )

                for dl_try in range(1, 5):
                    try:
                        t_dl = time.time()
                        reporter.update(
                            f"🔄 Fallback download (try {dl_try}/4)...",
                            force=True,
                        )
                        if msg.document:
                            await client.download_file(msg.document, raw_path, part_size_kb=512, progress_callback=on_dl_progress)
                        else:
                            raw_path = await msg.download_media(file=raw_path, progress_callback=on_dl_progress)
                        if os.path.exists(raw_path) and os.path.getsize(raw_path) > 0:
                            break
                        raise RuntimeError("Downloaded file is empty")
                    except FloodWaitError as fw:
                        wait_s = max(int(getattr(fw, "seconds", 0) or 0) + 2, COOLDOWN_SEC)
                        reporter.update(f"🧊 Telegram rate-limit — cooling down {wait_s}s...", force=True)
                        await asyncio.sleep(wait_s)
                    except Exception as dl_exc:
                        if dl_try == 4:
                            raise
                        reporter.update(f"🧊 Download blip — cooling down {COOLDOWN_SEC}s ({str(dl_exc)[:55]})", force=True)
                        await asyncio.sleep(COOLDOWN_SEC)

            dl_sec = max(time.time() - t_dl, 0.1)
            dl_mb = os.path.getsize(raw_path) / (1024 * 1024)
            dl_speed = dl_mb / dl_sec

            ready_path = "/tmp/ready_episode.mp4"
            upload_path, prep_mode = prepare_web_mp4(
                raw_path,
                ready_path,
                orig_filename=orig_filename,
                mime_type=mime_type,
                reporter=reporter,
            )

            t_up = time.time()
            reporter.update("☁️ Hunting fastest Archive.org server...", force=True)
            stream_url, avg_upload_mbps, best_node = upload_to_archive_direct(
                upload_path,
                remote_name,
                reporter,
                job_start_time=t0,
            )
            up_sec = max(time.time() - t_up, 0.1)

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
                except FloodWaitError as fw:
                    wait_s = max(int(getattr(fw, "seconds", 0) or 0) + 2, COOLDOWN_SEC)
                    reporter.update(f"🧊 Telegram reply cooldown {wait_s}s...", force=True)
                    await asyncio.sleep(wait_s)
                except Exception as send_exc:
                    if send_try == 6:
                        raise
                    reporter.update(f"⏳ Retrying Telegram reply ({send_try}/6): {str(send_exc)[:60]}", force=True)
                    await asyncio.sleep(4)

            total_elapsed = format_duration(time.time() - t0)
            reporter.update(
                f"🎉 Uploaded in {total_elapsed} [{prep_mode}]\n"
                f"⬇️ DL: {format_duration(dl_sec)} ({dl_speed:.2f} MB/s) | ☁️ UP: {format_duration(up_sec)} ({avg_upload_mbps:.2f} MB/s, {best_node})\n"
                f"🔗 {stream_url}",
                force=True,
            )
            print(f"SUCCESS in {total_elapsed} (DL {dl_sec:.1f}s @ {dl_speed:.2f} MB/s | UP {up_sec:.1f}s @ {avg_upload_mbps:.2f} MB/s | {prep_mode}) -> {stream_url}")
    except Exception as exc:
        err_str = str(exc)[:200]
        permanent = is_permanent_error(err_str)
        if permanent:
            reporter.update(f"❌ Permanent error (skipping): {err_str}", force=True)
        else:
            reporter.update(f"🧊 Hit error — cooling down {COOLDOWN_SEC}s then retrying SAME episode: {err_str}", force=True)
            reporter.flush()
            await asyncio.sleep(COOLDOWN_SEC)
        notify_queue_next("failed", error_msg=err_str, permanent=permanent)
        raise
    else:
        notify_queue_next("done")
    finally:
        reporter.close()


if __name__ == "__main__":
    asyncio.run(main())
