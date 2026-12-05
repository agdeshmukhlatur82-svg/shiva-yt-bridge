import os
import subprocess
import json
import threading
import queue
import time
from flask import Flask, request, jsonify, Response, stream_with_context

app = Flask(__name__)

def build_valid_silent_mp3():
    try:
        cmd = [
            "ffmpeg", "-loglevel", "error",
            "-f", "lavfi", "-i", "anullsrc=r=44100:cl=stereo",
            "-t", "0.5",
            "-ar", "44100", "-ac", "2", "-b:a", "96k",
            "-write_xing", "0", "-id3v2_version", "0",
            "-f", "mp3", "pipe:1"
        ]
        res = subprocess.run(cmd, capture_output=True, timeout=5)
        if res.returncode == 0 and len(res.stdout) > 300:
            return res.stdout
    except Exception as e:
        print("Silent MP3 gen warning:", e)
    return b""

# सर्व्हर सुरू होतानाच ०.५ सेकंदाचा अस्सल शांत MP3 तुकडा तयार ठेवा
VALID_SILENT_MP3 = build_valid_silent_mp3()

def get_proxy_args():
    proxy = os.environ.get("YT_PROXY", "").strip()
    return ["--proxy", proxy] if proxy else []

@app.route("/")
def home():
    has_proxy = bool(os.environ.get("YT_PROXY", "").strip())
    return jsonify({
        "status": "running",
        "service": "Shiva YouTube Audio Bridge",
        "proxy_configured": has_proxy,
        "silent_frame_bytes": len(VALID_SILENT_MP3)
    })

@app.route("/yt_search")
def yt_search():
    q = request.args.get("q", "").strip()
    if not q:
        return jsonify([])

    target = q if (q.startswith("http://") or q.startswith("https://")) else f"ytsearch10:{q}"

    cmd = [
        "yt-dlp",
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

@app.route("/yt_stream")
def yt_stream():
    vid = request.args.get("id", "").strip()
    if not vid:
        return "Missing video ID", 400

    video_url = f"https://www.youtube.com/watch?v={vid}"
    print(f"Starting valid MP3 stream for: {video_url}")

    def generate():
        yt_cmd = [
            "yt-dlp",
            "--force-ipv4",
            "--no-progress",
            "--no-playlist",
            *get_proxy_args(),
            "-f", "ba[ext=m4a]/ba/b",
            "-o", "-",
            video_url
        ]

        ffmpeg_cmd = [
            "ffmpeg",
            "-loglevel", "error",
            "-probesize", "65536",
            "-analyzeduration", "1000000",
            "-fflags", "+nobuffer",
            "-i", "pipe:0",
            "-vn",
            "-ar", "44100",
            "-ac", "2",
            "-b:a", "96k",
            "-write_xing", "0",
            "-id3v2_version", "0",
            "-f", "mp3",
            "pipe:1"
        ]

        yt_proc = subprocess.Popen(yt_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        ff_proc = subprocess.Popen(ffmpeg_cmd, stdin=yt_proc.stdout, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        yt_proc.stdout.close()

        audio_queue = queue.Queue(maxsize=64)
        stop_event = threading.Event()
        err_lines = []

        def stderr_drain():
            try:
                for line in iter(yt_proc.stderr.readline, b""):
                    if stop_event.is_set():
                        break
                    txt = line.decode("utf-8", errors="ignore").strip()
                    if txt:
                        err_lines.append(txt)
                        if len(err_lines) > 10:
                            err_lines.pop(0)
            except Exception:
                pass

        def reader_worker():
            try:
                while not stop_event.is_set():
                    chunk = ff_proc.stdout.read(2048)
                    if not chunk:
                        break
                    while not stop_event.is_set():
                        try:
                            audio_queue.put(chunk, timeout=0.5)
                            break
                        except queue.Full:
                            continue
            finally:
                while not stop_event.is_set():
                    try:
                        audio_queue.put(None, timeout=0.5)
                        break
                    except queue.Full:
                        continue

        threading.Thread(target=stderr_drain, daemon=True).start()
        threading.Thread(target=reader_worker, daemon=True).start()

        try:
            started_real_audio = False
            start_wait = time.time()
            while not started_real_audio:
                if time.time() - start_wait > 35:
                    print("Timeout waiting for real audio")
                    return
                try:
                    item = audio_queue.get(timeout=0.5)
                    if item is None:
                        if err_lines:
                            print("YT-DLP Error:", " | ".join(err_lines))
                        return
                    yield item
                    started_real_audio = True
                except queue.Empty:
                    if VALID_SILENT_MP3:
                        yield VALID_SILENT_MP3

            while True:
                item = audio_queue.get()
                if item is None:
                    break
                yield item
        finally:
            stop_event.set()
            ff_proc.kill()
            yt_proc.kill()
            ff_proc.wait()
            yt_proc.wait()

    headers = {
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
        "icy-name": "Shiva YouTube Audio"
    }
    return Response(stream_with_context(generate()), mimetype="audio/mpeg", headers=headers)

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    app.run(host="0.0.0.0", port=port)
