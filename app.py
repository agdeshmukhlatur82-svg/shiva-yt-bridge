import os
import sys
import re
import subprocess
import json
import threading
import queue
import time
import base64
import shutil
import uuid
import traceback
import urllib.request
import urllib.parse
from flask import Flask, request, jsonify, Response, stream_with_context

app = Flask(__name__)

MASTER_COOKIE_FILE = "/tmp/yt_cookies_master.txt"
TITLE_CACHE = {}

def get_ytdlp_cmd():
    yt_bin = shutil.which("yt-dlp")
    if yt_bin:
        return [yt_bin]
    return [sys.executable, "-m", "yt_dlp"]

def init_cookies():
    b64 = os.environ.get("YT_COOKIES_B64", "").strip()
    if b64:
        try:
            raw = base64.b64decode(b64)
            with open(MASTER_COOKIE_FILE, "wb") as f:
                f.write(raw)
            return True
        except Exception as e:
            print("Cookie decode error:", e)
    return False

COOKIES_READY = init_cookies()

LAST_LOG = {
    "vid": "",
    "song_title": "",
    "status": "idle",
    "source_used": "",
    "real_audio_started": False,
    "real_bytes_sent": 0,
    "wait_seconds": 0.0,
    "error": ""
}

def build_valid_silent_mp3():
    try:
        cmd = [
            "ffmpeg", "-loglevel", "error",
            "-f", "lavfi", "-i", "anullsrc=r=44100:cl=stereo",
            "-t", "0.5",
            "-ar", "44100", "-ac", "2", "-b:a", "64k",
            "-write_xing", "0", "-id3v2_version", "0",
            "-f", "mp3", "pipe:1"
        ]
        res = subprocess.run(cmd, capture_output=True, timeout=8)
        if res.returncode == 0 and len(res.stdout) > 300:
            return res.stdout
    except Exception as e:
        print("Silent MP3 gen warning:", e)
    return b""

VALID_SILENT_MP3 = build_valid_silent_mp3()

def get_proxy_args():
    proxy = os.environ.get("YT_PROXY", "").strip()
    return ["--proxy", proxy] if proxy else []

def make_temp_cookie_args():
    if COOKIES_READY and os.path.exists(MASTER_COOKIE_FILE):
        tmp_path = f"/tmp/cookies_{uuid.uuid4().hex}.txt"
        shutil.copyfile(MASTER_COOKIE_FILE, tmp_path)
        return ["--cookies", tmp_path], tmp_path
    return [], None

def fetch_video_title(vid):
    if vid in TITLE_CACHE and TITLE_CACHE[vid]:
        return TITLE_CACHE[vid]
    try:
        oembed_url = f"https://www.youtube.com/oembed?url=https://www.youtube.com/watch?v={urllib.parse.quote(vid)}&format=json"
        req = urllib.request.Request(oembed_url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=5) as resp:
            data = json.loads(resp.read().decode("utf-8", errors="ignore"))
            title = data.get("title", "").strip()
            if title:
                TITLE_CACHE[vid] = title
                return title
    except Exception:
        pass
    return ""

def clean_search_title(title):
    if not title:
        return ""
    t = re.sub(r"\[[^\]]*\]|\([^\)]*\)", " ", title)
    t = t.replace("|", " ")
    t = re.sub(r"\b(official|video|audio|lyrical|lyrics|full\s*song|hd|4k|1080p|jukebox)\b", " ", t, flags=re.I)
    t = re.sub(r"\s+", " ", t).strip()
    return t[:80] if t else title[:80]

@app.route("/")
def home():
    has_proxy = bool(os.environ.get("YT_PROXY", "").strip())
    return jsonify({
        "status": "running",
        "service": "Shiva YouTube Audio Bridge",
        "proxy_configured": has_proxy,
        "cookies_configured": COOKIES_READY,
        "silent_frame_bytes": len(VALID_SILENT_MP3)
    })

@app.route("/yt_last_log")
def yt_last_log():
    return jsonify(LAST_LOG)

@app.route("/yt_search")
def yt_search():
    q = request.args.get("q", "").strip()
    if not q:
        return jsonify([])

    target = q if (q.startswith("http://") or q.startswith("https://")) else f"ytsearch10:{q}"

    cmd = [
        *get_ytdlp_cmd(),
        "--force-ipv4",
        "--flat-playlist",
        "--dump-single-json",
        "--no-warnings",
        *get_proxy_args(),
        "--playlist-end", "10",
        target
    ]

    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=20)
        if res.returncode != 0 or not res.stdout.strip():
            return jsonify([])

        data = json.loads(res.stdout)
        items = []

        if "entries" in data and data["entries"]:
            for entry in data["entries"]:
                if not entry:
                    continue
                vid = entry.get("id", "")
                title = entry.get("title", "YouTube Audio")
                if vid:
                    TITLE_CACHE[vid] = title
                    items.append({"id": vid, "title": title})
        elif data.get("id"):
            vid = data.get("id")
            title = data.get("title", "YouTube Audio")
            TITLE_CACHE[vid] = title
            items.append({"id": vid, "title": title})

        return jsonify(items[:10])
    except Exception as e:
        print("Search Exception:", e)
        return jsonify([])

def launch_audio_pipeline(yt_args):
    yt_cmd = [
        *get_ytdlp_cmd(),
        "--force-ipv4",
        "--no-progress",
        "--no-playlist",
        "--no-warnings",
        "--socket-timeout", "12",
        "-f", "bestaudio/best",
        "-o", "-",
        *yt_args
    ]

    ffmpeg_cmd = [
        "ffmpeg",
        "-loglevel", "error",
        "-probesize", "32768",
        "-analyzeduration", "500000",
        "-fflags", "+nobuffer",
        "-i", "pipe:0",
        "-vn",
        "-ar", "44100",
        "-ac", "2",
        "-b:a", "64k",
        "-write_xing", "0",
        "-id3v2_version", "0",
        "-f", "mp3",
        "pipe:1"
    ]

    yt_proc = subprocess.Popen(yt_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    ff_proc = subprocess.Popen(ffmpeg_cmd, stdin=yt_proc.stdout, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    yt_proc.stdout.close()

    q = queue.Queue(maxsize=64)
    stop_ev = threading.Event()
    err_lines = []

    def stderr_drain():
        try:
            for line in iter(yt_proc.stderr.readline, b""):
                if stop_ev.is_set():
                    break
                txt = line.decode("utf-8", errors="ignore").strip()
                if txt:
                    err_lines.append(txt)
                    if len(err_lines) > 6:
                        err_lines.pop(0)
        except Exception:
            pass

    def reader_worker():
        try:
            while not stop_ev.is_set():
                chunk = ff_proc.stdout.read(2048)
                if not chunk:
                    break
                while not stop_ev.is_set():
                    try:
                        q.put(chunk, timeout=0.5)
                        break
                    except queue.Full:
                        continue
        finally:
            while not stop_ev.is_set():
                try:
                    q.put(None, timeout=0.5)
                    break
                except queue.Full:
                    continue

    threading.Thread(target=stderr_drain, daemon=True).start()
    threading.Thread(target=reader_worker, daemon=True).start()

    def cleanup():
        stop_ev.set()
        for proc in (ff_proc, yt_proc):
            if proc:
                try:
                    proc.kill()
                    proc.wait(timeout=2)
                except Exception:
                    pass

    return q, err_lines, cleanup

@app.route("/yt_stream")
def yt_stream():
    vid = request.args.get("id", "").strip()
    if not vid:
        return "Missing video ID", 400

    video_url = f"https://www.youtube.com/watch?v={vid}"
    raw_title = fetch_video_title(vid)
    clean_title = clean_search_title(raw_title)

    LAST_LOG.update({
        "vid": vid,
        "song_title": raw_title,
        "status": "connecting",
        "source_used": "",
        "real_audio_started": False,
        "real_bytes_sent": 0,
        "wait_seconds": 0.0,
        "error": ""
    })

    def generate():
        if VALID_SILENT_MP3:
            yield VALID_SILENT_MP3 * 4

        stages = [
            ("youtube_direct", ["--extractor-args", "youtube:player_client=tv_simply,web_embedded,android_vr", *get_proxy_args(), video_url], None, 11)
        ]

        cookie_args, tmp_cookie = make_temp_cookie_args()
        if cookie_args:
            stages.append(
                ("youtube_cookies", ["--extractor-args", "youtube:player_client=web,mweb", *get_proxy_args(), *cookie_args, video_url], tmp_cookie, 11)
            )

        if clean_title:
            stages.append(
                ("audio_fallback", [f"scsearch1:{clean_title}"], None, 15)
            )

        global_start = time.time()
        all_errors = []

        try:
            for stage_name, yt_args, _, max_wait in stages:
                LAST_LOG["source_used"] = stage_name
                q, err_lines, cleanup = launch_audio_pipeline(yt_args)
                stage_start = time.time()
                started = False

                try:
                    while not started:
                        LAST_LOG["wait_seconds"] = round(time.time() - global_start, 1)
                        if time.time() - stage_start > max_wait:
                            all_errors.append(f"[{stage_name}] timeout")
                            break
                        try:
                            item = q.get(timeout=0.45)
                            if item is None:
                                all_errors.append(f"[{stage_name}] " + " | ".join(err_lines))
                                break
                            started = True
                            LAST_LOG["real_audio_started"] = True
                            LAST_LOG["status"] = "streaming_audio"
                            LAST_LOG["real_bytes_sent"] += len(item)
                            yield item
                        except queue.Empty:
                            if VALID_SILENT_MP3:
                                yield VALID_SILENT_MP3

                    if started:
                        while True:
                            try:
                                item = q.get(timeout=20)
                            except queue.Empty:
                                LAST_LOG["status"] = "midstream_stall"
                                break
                            if item is None:
                                LAST_LOG["status"] = "finished"
                                break
                            LAST_LOG["real_bytes_sent"] += len(item)
                            yield item
                        return
                finally:
                    cleanup()

            LAST_LOG["status"] = "all_sources_failed"
            LAST_LOG["error"] = " || ".join(all_errors)
        except Exception as e:
            LAST_LOG["status"] = "server_exception"
            LAST_LOG["error"] = f"{e} | {traceback.format_exc()[-250:]}"
        finally:
            if tmp_cookie and os.path.exists(tmp_cookie):
                try:
                    os.remove(tmp_cookie)
                except Exception:
                    pass

    headers = {
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
        "icy-name": "Shiva YouTube Audio"
    }
    return Response(stream_with_context(generate()), mimetype="audio/mpeg", headers=headers)

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    app.run(host="0.0.0.0", port=port)
