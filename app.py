import os
import subprocess
import json
from flask import Flask, request, jsonify, Response, stream_with_context

app = Flask(__name__)

@app.route("/")
def home():
    return jsonify({"status": "running", "service": "Shiva YouTube Audio Bridge"})

@app.route("/yt_search")
def yt_search():
    q = request.args.get("q", "").strip()
    if not q:
        return jsonify([])

    target = q if (q.startswith("http://") or q.startswith("https://")) else f"ytsearch10:{q}"

    cmd = [
        "yt-dlp",
        "--flat-playlist",
        "--dump-single-json",
        "--no-warnings",
        "--playlist-end", "10",
        target
    ]

    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=15)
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
        print("Search Error:", e)
        return jsonify([])

@app.route("/yt_stream")
def yt_stream():
    vid = request.args.get("id", "").strip()
    if not vid:
        return "Missing video ID", 400

    video_url = f"https://www.youtube.com/watch?v={vid}"

    yt_cmd = [
        "yt-dlp",
        "-f", "bestaudio[ext=m4a]/bestaudio/best",
        "--extractor-args", "youtube:player_client=ios,android,web",
        "-g",
        "--no-warnings",
        video_url
    ]

    try:
        res = subprocess.run(yt_cmd, capture_output=True, text=True, timeout=15)
        audio_url = res.stdout.strip().splitlines()[0] if res.stdout.strip() else ""
        if not audio_url:
            return "Could not extract audio stream", 500
    except Exception as e:
        return f"Extraction error: {e}", 500

    ffmpeg_cmd = [
        "ffmpeg",
        "-loglevel", "error",
        "-reconnect", "1",
        "-reconnect_streamed", "1",
        "-reconnect_delay_max", "5",
        "-i", audio_url,
        "-vn",
        "-ar", "44100",
        "-ac", "2",
        "-b:a", "128k",
        "-f", "mp3",
        "pipe:1"
    ]

    def generate():
        proc = subprocess.Popen(ffmpeg_cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        try:
            while True:
                chunk = proc.stdout.read(4096)
                if not chunk:
                    break
                yield chunk
        finally:
            proc.kill()
            proc.wait()

    return Response(stream_with_context(generate()), mimetype="audio/mpeg")

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    app.run(host="0.0.0.0", port=port)
