import os
import subprocess
import json
import urllib.request
from flask import Flask, request, jsonify, Response, stream_with_context

app = Flask(__name__)
COOKIES_PATH = "/tmp/cookies.txt"

def check_pot_server():
    try:
        with urllib.request.urlopen("http://127.0.0.1:4416/ping", timeout=1) as r:
            return r.status == 200
    except Exception:
        return False

def get_cookie_args():
    cookies_data = os.environ.get("YT_COOKIES", "").strip()
    if cookies_data:
        with open(COOKIES_PATH, "w", encoding="utf-8") as f:
            f.write(cookies_data + "\n")
        return ["--cookies", COOKIES_PATH]
    return []

@app.route("/")
def home():
    return jsonify({
        "status": "running",
        "service": "Shiva YouTube Audio Bridge",
        "pot_server_active": check_pot_server()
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
        "--playlist-end", "10",
        target
    ]

    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=20)
        if res.returncode != 0 or not res.stdout.strip():
            print("Search stderr:", res.stderr[-500:])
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

def start_audio_pipeline(video_url, use_cookies=False):
    if use_cookies:
        extra_args = [*get_cookie_args(), "--extractor-args", "youtube:player_client=web_safari"]
    else:
        extra_args = ["--extractor-args", "youtube:player_client=mweb,tv,android_vr"]

    yt_cmd = [
        "yt-dlp",
        "--force-ipv4",
        "--no-progress",
        "--no-playlist",
        *extra_args,
        "-f", "ba/b",
        "-o", "-",
        video_url
    ]

    ffmpeg_cmd = [
        "ffmpeg",
        "-loglevel", "error",
        "-i", "pipe:0",
        "-vn",
        "-ar", "44100",
        "-ac", "2",
        "-b:a", "128k",
        "-f", "mp3",
        "pipe:1"
    ]

    yt_proc = subprocess.Popen(yt_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    ff_proc = subprocess.Popen(ffmpeg_cmd, stdin=yt_proc.stdout, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    yt_proc.stdout.close()

    first_chunk = ff_proc.stdout.read(4096)
    if first_chunk:
        return yt_proc, ff_proc, first_chunk, ""

    yt_err = yt_proc.stderr.read().decode("utf-8", errors="ignore").strip()
    ff_err = ff_proc.stderr.read().decode("utf-8", errors="ignore").strip()
    yt_proc.kill()
    ff_proc.kill()
    yt_proc.wait()
    ff_proc.wait()
    err_msg = yt_err[-500:] if yt_err else ff_err[-500:]
    return None, None, None, err_msg

@app.route("/yt_stream")
def yt_stream():
    vid = request.args.get("id", "").strip()
    if not vid:
        return "Missing video ID", 400

    video_url = f"https://www.youtube.com/watch?v={vid}"
    print(f"Starting piped stream for: {video_url}")

    # टप्पा १: PO Token सह कुकीजशिवाय प्रयत्न करा (403 टाळण्यासाठी)
    yt_proc, ff_proc, first_chunk, err_msg = start_audio_pipeline(video_url, use_cookies=False)

    # टप्पा २: गरज पडल्यास कुकीजसह बॅकअप प्रयत्न
    if not first_chunk and os.environ.get("YT_COOKIES", "").strip():
        print("Retrying with cookies fallback...")
        yt_proc, ff_proc, first_chunk, err_msg = start_audio_pipeline(video_url, use_cookies=True)

    if not first_chunk:
        print("Stream failed:", err_msg)
        return f"Stream failed: {err_msg}", 500

    def generate():
        try:
            yield first_chunk
            while True:
                chunk = ff_proc.stdout.read(4096)
                if not chunk:
                    break
                yield chunk
        finally:
            ff_proc.kill()
            yt_proc.kill()
            ff_proc.wait()
            yt_proc.wait()

    headers = {
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no"
    }
    return Response(stream_with_context(generate()), mimetype="audio/mpeg", headers=headers)

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    app.run(host="0.0.0.0", port=port)
