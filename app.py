import os
import subprocess
import json
import urllib.request
from flask import Flask, request, jsonify, Response, stream_with_context

app = Flask(__name__)

STATIC_INVIDIOUS_HOSTS = [
    "https://inv.nadeko.net",
    "https://invidious.nerdvpn.de",
    "https://yt.artemislena.eu",
    "https://invidious.protokolla.fi",
    "https://invidious.privacyredirect.com",
    "https://iv.datura.network"
]

def get_invidious_hosts():
    hosts = list(STATIC_INVIDIOUS_HOSTS)
    try:
        req = urllib.request.Request(
            "https://api.invidious.io/instances.json?sort_by=health",
            headers={"User-Agent": "Mozilla/5.0"}
        )
        with urllib.request.urlopen(req, timeout=4) as resp:
            if resp.status == 200:
                data = json.loads(resp.read().decode("utf-8"))
                for item in data:
                    if isinstance(item, list) and len(item) >= 2 and isinstance(item[1], dict):
                        meta = item[1]
                        if meta.get("type") == "https" and meta.get("api") is True:
                            uri = meta.get("uri", "").rstrip("/")
                            if uri and uri not in hosts:
                                hosts.append(uri)
                            if len(hosts) >= 12:
                                break
    except Exception:
        pass
    return hosts

@app.route("/")
def home():
    return jsonify({
        "status": "running",
        "service": "Shiva YouTube Audio Bridge",
        "mode": "yt-dlp + invidious-proxy"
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

def try_ytdlp_pipeline(video_url):
    yt_cmd = [
        "yt-dlp",
        "--force-ipv4",
        "--no-progress",
        "--no-playlist",
        "--extractor-args", "youtube:player_client=ios,mediaconnect",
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
    err_msg = yt_err[-300:] if yt_err else ff_err[-300:]
    return None, None, None, err_msg

def try_invidious_pipeline(vid):
    hosts = get_invidious_hosts()
    last_err = "No Invidious host responded"

    for host in hosts:
        try:
            api_url = f"{host}/api/v1/videos/{vid}?fields=adaptiveFormats"
            req = urllib.request.Request(api_url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=5) as resp:
                if resp.status != 200:
                    continue
                data = json.loads(resp.read().decode("utf-8"))
                formats = data.get("adaptiveFormats", [])
                if not formats:
                    continue

                # सर्वोत्तम ऑडिओ itag निवडा (प्राधान्य: 140 m4a किंवा 251 opus)
                chosen_itag = "140"
                available_itags = [str(f.get("itag", "")) for f in formats if "audio" in f.get("type", "")]
                if "140" in available_itags:
                    chosen_itag = "140"
                elif "251" in available_itags:
                    chosen_itag = "251"
                elif available_itags:
                    chosen_itag = available_itags[0]

                proxy_stream_url = f"{host}/latest_version?id={vid}&itag={chosen_itag}&local=true"

                ffmpeg_cmd = [
                    "ffmpeg",
                    "-loglevel", "error",
                    "-user_agent", "Mozilla/5.0",
                    "-reconnect", "1",
                    "-reconnect_streamed", "1",
                    "-reconnect_delay_max", "5",
                    "-i", proxy_stream_url,
                    "-vn",
                    "-ar", "44100",
                    "-ac", "2",
                    "-b:a", "128k",
                    "-f", "mp3",
                    "pipe:1"
                ]
                ff_proc = subprocess.Popen(ffmpeg_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                first_chunk = ff_proc.stdout.read(4096)
                if first_chunk:
                    print(f"Streaming via Invidious proxy: {host} (itag={chosen_itag})")
                    return None, ff_proc, first_chunk, ""

                ff_err = ff_proc.stderr.read().decode("utf-8", errors="ignore").strip()
                ff_proc.kill()
                ff_proc.wait()
                last_err = f"{host}: {ff_err[-180:]}"
        except Exception as e:
            last_err = f"{host}: {e}"
            continue

    return None, None, None, last_err

@app.route("/yt_stream")
def yt_stream():
    vid = request.args.get("id", "").strip()
    if not vid:
        return "Missing video ID", 400

    video_url = f"https://www.youtube.com/watch?v={vid}"
    print(f"Starting stream for: {video_url}")

    # टप्पा १: ios/mediaconnect क्लायंटद्वारे प्रयत्न
    yt_proc, ff_proc, first_chunk, err1 = try_ytdlp_pipeline(video_url)

    # टप्पा २: Render IP ब्लॉक असल्यास सक्रिय Invidious Proxy सर्व्हरचा वापर
    err2 = ""
    if not first_chunk:
        print("Primary yt-dlp failed, trying Invidious proxy fallback...")
        yt_proc, ff_proc, first_chunk, err2 = try_invidious_pipeline(vid)

    if not first_chunk:
        full_err = f"[1: {err1}] | [2: {err2}]"
        print("All stream methods failed:", full_err)
        return f"Stream failed: {full_err}", 500

    def generate():
        try:
            yield first_chunk
            while True:
                chunk = ff_proc.stdout.read(4096)
                if not chunk:
                    break
                yield chunk
        finally:
            if ff_proc:
                ff_proc.kill()
                ff_proc.wait()
            if yt_proc:
                yt_proc.kill()
                yt_proc.wait()

    headers = {
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no"
    }
    return Response(stream_with_context(generate()), mimetype="audio/mpeg", headers=headers)

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    app.run(host="0.0.0.0", port=port)
