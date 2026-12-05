import os
import subprocess
import json
from flask import Flask, request, jsonify, Response, stream_with_context

app = Flask(__name__)

def get_proxy_args():
    proxy = os.environ.get("YT_PROXY", "").strip()
    return ["--proxy", proxy] if proxy else []

@app.route("/")
def home():
    has_proxy = bool(os.environ.get("YT_PROXY", "").strip())
    return jsonify({
        "status": "running",
        "service": "Shiva YouTube Audio Bridge",
        "proxy_configured": has_proxy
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
    print(f"Streaming immediate response for: {video_url}")

    def generate():
        yt_cmd = [
            "yt-dlp",
            "--force-ipv4",
            "--no-progress",
            "--no-playlist",
            *get_proxy_args(),
            "-f", "ba/b",
            "-o", "-",
            video_url
        ]

        ffmpeg_cmd = [
            "ffmpeg",
            "-loglevel", "error",
            "-fflags", "+nobuffer",
            "-i", "pipe:0",
            "-vn",
            "-ar", "44100",
            "-ac", "2",
            "-b:a", "96k",
            "-f", "mp3",
            "pipe:1"
        ]

        yt_proc = subprocess.Popen(yt_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        ff_proc = subprocess.Popen(ffmpeg_cmd, stdin=yt_proc.stdout, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        yt_proc.stdout.close()

        try:
            while True:
                chunk = ff_proc.stdout.read(2048)
                if not chunk:
                    yt_err = yt_proc.stderr.read().decode("utf-8", errors="ignore").strip()
                    if yt_err:
                        print("YT-DLP stderr:", yt_err[-300:])
                    break
                yield chunk
        finally:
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
