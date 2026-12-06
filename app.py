import os
import sys
import re
import uuid
import asyncio
import subprocess
import json
import threading
import queue
import time
import shutil
import traceback
import urllib.request
import urllib.parse
from flask import Flask, request, jsonify, Response, stream_with_context

try:
    import edge_tts
except ImportError:
    edge_tts = None

app = Flask(__name__)

META_CACHE = {}
TTS_CACHE = {}

def cleanup_tts_cache():
    now = time.time()
    expired = [k for k, v in TTS_CACHE.items() if now - v[0] > 90]
    for k in expired:
        TTS_CACHE.pop(k, None)

def get_ytdlp_cmd():
    yt_bin = shutil.which("yt-dlp")
    if yt_bin:
        return [yt_bin]
    return [sys.executable, "-m", "yt_dlp"]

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

def clean_tts_text(raw_text, max_len=2500):
    if not raw_text:
        return ""
    t = re.sub(r"[*#`_~]+", " ", raw_text)
    t = t.replace("।", ". ")
    t = t.replace(";", ", ").replace(":", ", ")
    t = re.sub(r"[^\w\s\u0900-\u097F.,?!\"'()\-/]", " ", t)
    t = re.sub(r"([.,?!])([^\s0-9\u0966-\u096F])", r"\1 \2", t)
    t = re.sub(r"\s+", " ", t).strip()
    return t[:max_len]

def synthesize_edge_tts(text, voice="mr-IN-ManoharNeural"):
    async def _run():
        communicate = edge_tts.Communicate(text, voice)
        audio_chunks = bytearray()
        async for chunk in communicate.stream():
            if chunk["type"] == "audio":
                audio_chunks.extend(chunk["data"])
        return bytes(audio_chunks)

    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(_run())
    finally:
        loop.close()

def fetch_video_meta(vid):
    cached = META_CACHE.get(vid, {})
    title = cached.get("title", "")
    author = cached.get("author", "")
    orig_query = cached.get("query", "")

    if not title:
        try:
            oembed_url = f"https://www.youtube.com/oembed?url=https://www.youtube.com/watch?v={urllib.parse.quote(vid)}&format=json"
            req = urllib.request.Request(oembed_url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=5) as resp:
                data = json.loads(resp.read().decode("utf-8", errors="ignore"))
                title = data.get("title", "").strip()
                author = data.get("author_name", "").strip()
                if title:
                    META_CACHE[vid] = {"title": title, "author": author, "query": orig_query}
        except Exception:
            pass

    return title, author, orig_query

def clean_search_title(title):
    if not title:
        return ""
    t = re.sub(r"[\[\]\(\)\|\-\–\—]", " ", title)
    t = re.sub(
        r"\b(official|video|audio|lyrical|lyrics|full\s*song|hd|4k|1080p|720p|status|from)\b",
        " ",
        t,
        flags=re.I
    )
    words = re.sub(r"\s+", " ", t).strip().split()
    short_q = " ".join(words[:8])
    return short_q if short_q else title[:60]

@app.route("/")
def home():
    has_proxy = bool(os.environ.get("YT_PROXY", "").strip())
    return jsonify({
        "status": "running",
        "service": "Shiva YouTube & TTS Bridge",
        "tts_ready": edge_tts is not None,
        "tts_voice": "mr-IN-ManoharNeural",
        "proxy_configured": has_proxy,
        "cached_tracks": len(META_CACHE),
        "cached_tts": len(TTS_CACHE)
    })

@app.route("/tts_prepare", methods=["POST"])
def tts_prepare():
    if edge_tts is None:
        return jsonify({"error": "edge-tts not installed"}), 500

    cleanup_tts_cache()
    data = request.get_json(silent=True) or {}
    raw_text = data.get("text") or request.form.get("text", "")
    voice = data.get("voice") or request.form.get("voice") or "mr-IN-ManoharNeural"

    clean_text = clean_tts_text(raw_text, max_len=2500)
    if not clean_text:
        return jsonify({"error": "Empty text"}), 400

    try:
        mp3_data = synthesize_edge_tts(clean_text, voice=voice.strip() or "mr-IN-ManoharNeural")
        if not mp3_data:
            return jsonify({"error": "TTS generation failed"}), 502

        tid = uuid.uuid4().hex[:10]
        TTS_CACHE[tid] = (time.time(), mp3_data)
        return jsonify({"id": tid, "bytes": len(mp3_data)})
    except Exception as e:
        print("TTS Prepare Error:", e)
        return jsonify({"error": str(e)}), 500

@app.route("/tts_audio/<tid>.mp3", methods=["GET"])
def tts_audio(tid):
    cleanup_tts_cache()
    item = TTS_CACHE.get(tid)
    if not item:
        return "TTS expired or not found", 404
    mp3_data = item[1]
    return Response(
        mp3_data,
        mimetype="audio/mpeg",
        headers={
            "Content-Length": str(len(mp3_data)),
            "Cache-Control": "no-cache",
            "Connection": "close"
        }
    )

@app.route("/tts", methods=["GET", "POST"])
def tts_endpoint():
    if edge_tts is None:
        return "edge-tts not installed", 500

    if request.method == "POST":
        data = request.get_json(silent=True) or {}
        raw_text = data.get("text") or request.form.get("text", "")
        voice = data.get("voice") or request.form.get("voice") or "mr-IN-ManoharNeural"
    else:
        raw_text = request.args.get("text", "")
        voice = request.args.get("voice", "mr-IN-ManoharNeural")

    clean_text = clean_tts_text(raw_text, max_len=1500)
    if not clean_text:
        return "Empty text", 400

    try:
        mp3_data = synthesize_edge_tts(clean_text, voice=voice.strip() or "mr-IN-ManoharNeural")
        if not mp3_data:
            return "TTS generation failed", 502
        return Response(
            mp3_data,
            mimetype="audio/mpeg",
            headers={
                "Content-Length": str(len(mp3_data)),
                "Cache-Control": "no-cache",
                "Connection": "close"
            }
        )
    except Exception as e:
        print("TTS Error:", e)
        return f"TTS Error: {e}", 500

@app.route("/yt_last_log")
def yt_last_log():
    return jsonify(LAST_LOG)

@app.route("/yt_search")
def yt_search():
    q = request.args.get("q", "").strip()
    if not q:
        return jsonify([])

    is_url = q.startswith("http://") or q.startswith("https://")
    max_items = 25 if is_url else 10
    target = q if is_url else f"ytsearch10:{q}"

    cmd = [
        *get_ytdlp_cmd(),
        "--force-ipv4",
        "--flat-playlist",
        "--dump-single-json",
        "--no-warnings",
        *get_proxy_args(),
        "--playlist-end", str(max_items),
        target
    ]

    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=25)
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
                author = entry.get("uploader", "") or entry.get("channel", "")
                if vid:
                    META_CACHE[vid] = {"title": title, "author": author, "query": "" if is_url else q}
                    items.append({"id": vid, "title": title})
        elif data.get("id"):
            vid = data.get("id")
            title = data.get("title", "YouTube Audio")
            META_CACHE[vid] = {"title": title, "author": "", "query": "" if is_url else q}
            items.append({"id": vid, "title": title})

        return jsonify(items[:max_items])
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
        "--socket-timeout", "15",
        "--retries", "5",
        "--fragment-retries", "5",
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
    raw_title, author, orig_query = fetch_video_meta(vid)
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
            yield VALID_SILENT_MP3 * 2

        stages = [
            (
                "youtube_fast",
                [
                    "--extractor-args", "youtube:player_client=tv_simply,web_embedded,android_vr;fetch_pot=never",
                    *get_proxy_args(),
                    "-f", "bestaudio/best",
                    video_url
                ],
                4.5
            )
        ]

        if clean_title:
            stages.append(
                (
                    "full_song_stream",
                    [
                        "--match-filter", "duration > 60",
                        "--max-downloads", "1",
                        "-f", "bestaudio[url!*=preview]/bestaudio/best",
                        f"scsearch5:{clean_title}"
                    ],
                    18.0
                )
            )

        backup_q = clean_search_title(orig_query) or clean_search_title(author)
        if backup_q and backup_q.lower() != clean_title.lower():
            stages.append(
                (
                    "query_backup_stream",
                    [
                        "--match-filter", "duration > 60",
                        "--max-downloads", "1",
                        "-f", "bestaudio[url!*=preview]/bestaudio/best",
                        f"scsearch5:{backup_q}"
                    ],
                    15.0
                )
            )

        fallback_q = clean_title or backup_q
        if fallback_q:
            stages.append(
                (
                    "short_clip_stream",
                    [
                        "--max-downloads", "1",
                        "-f", "bestaudio/best",
                        f"scsearch2:{fallback_q}"
                    ],
                    12.0
                )
            )

        global_start = time.time()
        all_errors = []

        try:
            for stage_name, yt_args, max_wait in stages:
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
                                item = q.get(timeout=30)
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

    headers = {
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
        "icy-name": "Shiva YouTube Audio"
    }
    return Response(stream_with_context(generate()), mimetype="audio/mpeg", headers=headers)

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    app.run(host="0.0.0.0", port=port)
