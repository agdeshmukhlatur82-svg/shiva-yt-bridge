import os
import sys
import subprocess
import json
import threading
import queue
import time
import base64
import shutil
import uuid
from flask import Flask, request, jsonify, Response, stream_with_context

app = Flask(__name__)

# सर्व्हर सुरू होताच yt-dlp नवीनतम आवृत्तीवर अपडेट करा
def update_ytdlp():
    try:
        subprocess.run(
            [sys.executable, "-m", "pip", "install", "-q", "-U", "yt-dlp"],
            timeout=30
        )
        print("yt-dlp updated successfully")
    except Exception as e:
        print("yt-dlp update warning:", e)

update_ytdlp()

MASTER_COOKIE_FILE = "/tmp/yt_cookies_master.txt"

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
    "status": "idle",
    "client_used": "",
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
        res = subprocess.run(cmd, capture_output=True, timeout=5)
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

@app.route("/")
def home():
    has_proxy = bool(os.environ.get("YT_PROXY", "").strip())
    ver = ""
    try:
        ver = subprocess.check_output(["yt-dlp", "--version"], text=True, timeout=5).strip()
    except Exception:
        pass
    return jsonify({
        "status": "running",
        "service": "Shiva YouTube Audio Bridge",
        "ytdlp_version": ver,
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
    cookie_args, tmp_cookie = make_temp_cookie_args()

    cmd = [
        "yt-dlp",
        "--force-ipv4",
        "--flat-playlist",
        "--dump-single-json",
        "--no-warnings",
        *get_proxy_args(),
        *cookie_args,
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
                    items.append({"id": vid, "title": title})
        elif data.get("id"):
            items.append({
                "id": data.get("id"),
                "title": data.get("title", "YouTube Audio")
            })

        return jsonify(items[:10])
    except Exception as e:
        print("Search Exception:", e)
        return jsonify([])
    finally:
        if tmp_cookie and os.path.exists(tmp_cookie):
            os.remove(tmp_cookie)

def launch_pipeline(video_url, use_cookies, clients):
    cookie_args, tmp_cookie = make_temp_cookie_args() if use_cookies else ([], None)
    yt_cmd = [
        "yt-dlp",
        "--force-ipv4",
        "--no-progress",
        "--no-playlist",
        "--no-warnings",
        "--socket-timeout", "15",
        "--extractor-args", f"youtube:player_client={clients}",
        *get_proxy_args(),
        *cookie_args,
        "-f", "bestaudio/best",
        "-o", "-",
        video_url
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
                    if len(err_lines) > 8:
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
        try:
            ff_proc.kill()
            yt_proc.kill()
            ff_proc.wait()
            yt_proc.wait()
        except Exception:
            pass
        if tmp_cookie and os.path.exists(tmp_cookie):
            try:
                os.remove(tmp_cookie)
            except Exception:
                pass

    return q, err_lines, cleanup

@app.route("/yt_stream")
def yt_stream():
    vid = request.args.get("id", "").strip()
    if not vid:
        return "Missing video ID", 400

    video_url = f"https://www.youtube.com/watch?v={vid}"
    LAST_LOG.update({
        "vid": vid,
        "status": "connecting",
        "client_used": "",
        "real_audio_started": False,
        "real_bytes_sent": 0,
        "wait_seconds": 0.0,
        "error": ""
    })

    def generate():
        attempts = [
            ("mweb,tv_embedded", True, "mweb,tv_embedded,default"),
            ("android_vr,ios", False, "android_vr,ios")
        ]

        if VALID_SILENT_MP3:
            yield VALID_SILENT_MP3 * 4

        global_start = time.time()
        all_errors = []

        for label, use_cookies, clients in attempts:
            LAST_LOG["client_used"] = label
            q, err_lines, cleanup = launch_pipeline(video_url, use_cookies, clients)
            attempt_start = time.time()
            started = False

            try:
                while not started:
                    LAST_LOG["wait_seconds"] = round(time.time() - global_start, 1)
                    if time.time() - attempt_start > 18:
                        all_errors.append(f"[{label}] timeout: " + " | ".join(err_lines))
                        break
                    try:
                        item = q.get(timeout=0.45)
                        if item is None:
                            all_errors.append(f"[{label}] " + " | ".join(err_lines))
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

        LAST_LOG["status"] = "ytdlp_failed"
        LAST_LOG["error"] = " || ".join(all_errors)

    headers = {
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
        "icy-name": "Shiva YouTube Audio"
    }
    return Response(stream_with_context(generate()), mimetype="audio/mpeg", headers=headers)

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    app.run(host="0.0.0.0", port=port)
