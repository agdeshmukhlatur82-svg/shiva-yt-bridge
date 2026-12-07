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
TTS_JOBS = {}
TTS_LOCK = threading.Lock()


def get_ytdlp_cmd():
    yt_bin = shutil.which("yt-dlp")
    if yt_bin:
        return [yt_bin]
    return [sys.executable, "-m", "yt_dlp"]


LAST_LOG = {
    "vid": "",
    "song_title": "",
    "clean_query": "",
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


def extract_youtube_ids(url):
    vid_match = re.search(
        r"(?:youtu\.be/|youtube(?:-nocookie)?\.com/(?:watch\?(?:.*&)?v=|shorts/|live/|embed/|v/))([A-Za-z0-9_-]{11})",
        url,
        flags=re.I
    )
    list_match = re.search(r"[?&]list=([A-Za-z0-9_-]+)", url, flags=re.I)
    vid = vid_match.group(1) if vid_match else ""
    plist = list_match.group(1) if list_match else ""
    return vid, plist


def clean_tts_text(raw_text):
    if not raw_text:
        return ""
    t = raw_text.replace("\r\n", "\n").replace("\r", "\n")
    t = re.sub(r"[*#`_~]+", " ", t)

    lines = [ln.strip() for ln in t.split("\n") if ln.strip()]
    processed_lines = []
    for ln in lines:
        if ln[-1] not in "।.?!,;:-—":
            ln += "।"
        processed_lines.append(ln)

    t = " ".join(processed_lines)
    t = re.sub(r"[^\w\s\u0900-\u097F.,?!:;\"'()\-—/]", " ", t)
    t = re.sub(r"\s+", " ", t).strip()
    return t[:3500]


def split_into_natural_sentences(text):
    raw_parts = re.split(r'(?<=[।?!])\s*|(?<=\.)\s+', text)
    sentences = []
    for part in raw_parts:
        part = part.strip()
        if not part:
            continue
        if len(part) > 250:
            sub_parts = re.split(r'(?<=[,;—])\s*', part)
            buf = ""
            for sp in sub_parts:
                sp = sp.strip()
                if not sp:
                    continue
                if len(buf) + len(sp) < 230:
                    buf = (buf + " " + sp).strip()
                else:
                    if buf:
                        sentences.append(buf)
                    buf = sp
            if buf:
                sentences.append(buf)
        else:
            sentences.append(part)
    return sentences if sentences else [text]


def synthesize_edge_tts(text, voice="mr-IN-ManoharNeural", rate="+6%"):
    async def _run():
        communicate = edge_tts.Communicate(text, voice, rate=rate)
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


def cleanup_old_tts_jobs():
    now = time.time()
    with TTS_LOCK:
        expired = [k for k, v in TTS_JOBS.items() if now - v["ts"] > 180]
        for k in expired:
            del TTS_JOBS[k]


def fetch_video_meta(vid):
    cached = META_CACHE.get(vid, {})
    title = cached.get("title", "")
    author = cached.get("author", "")
    orig_query = cached.get("query", "")

    if not title:
        try:
            oembed_url = (
                f"https://www.youtube.com/oembed?url="
                f"https://www.youtube.com/watch?v={urllib.parse.quote(vid)}&format=json"
            )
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

    noise_pattern = re.compile(
        r"\b(official|video|audio|lyrical|lyrics|full\s*song|hd|4k|1080p|720p|status|from|"
        r"old\s*marathi\s*songs?|marathi\s*songs?|hindi\s*songs?|jukebox|nonstop|superhit|hits)\b",
        flags=re.I
    )

    segments = re.split(r"[\|\-\–\—\[\]\(\)]", title)
    for seg in segments:
        ascii_seg = re.sub(r"[^\x20-\x7E]", " ", seg)
        ascii_seg = noise_pattern.sub(" ", ascii_seg)
        words = re.sub(r"\s+", " ", ascii_seg).strip().split()
        if len(words) >= 2:
            return " ".join(words[:7])

    ascii_all = re.sub(r"[^\x20-\x7E]", " ", title)
    ascii_all = re.sub(r"[\[\]\(\)\|\-\–\—]", " ", ascii_all)
    ascii_all = noise_pattern.sub(" ", ascii_all)
    words = re.sub(r"\s+", " ", ascii_all).strip().split()
    return " ".join(words[:6])


@app.route("/")
def home():
    has_proxy = bool(os.environ.get("YT_PROXY", "").strip())
    return jsonify({
        "status": "running",
        "service": "Shiva YouTube Audio & Streaming TTS Bridge",
        "tts_ready": edge_tts is not None,
        "tts_voice": "mr-IN-ManoharNeural",
        "proxy_configured": has_proxy,
        "cached_tracks": len(META_CACHE)
    })


@app.route("/tts_prepare", methods=["POST"])
def tts_prepare():
    if edge_tts is None:
        return jsonify({"error": "edge-tts not installed"}), 500

    cleanup_old_tts_jobs()
    data = request.get_json(silent=True) or {}
    raw_text = data.get("text") or request.form.get("text", "")
    voice = (data.get("voice") or request.form.get("voice") or "mr-IN-ManoharNeural").strip()
    rate = (data.get("rate") or request.form.get("rate") or "+6%").strip()

    clean_text = clean_tts_text(raw_text)
    if not clean_text:
        return jsonify({"error": "Empty text"}), 400

    job_id = uuid.uuid4().hex[:8]
    with TTS_LOCK:
        TTS_JOBS[job_id] = {
            "text": clean_text,
            "voice": voice or "mr-IN-ManoharNeural",
            "rate": rate or "+6%",
            "ts": time.time()
        }

    return jsonify({"id": job_id})


@app.route("/tts_play")
def tts_play():
    if edge_tts is None:
        return "edge-tts not installed", 500

    job_id = request.args.get("id", "").strip()
    with TTS_LOCK:
        job = TTS_JOBS.pop(job_id, None)

    if not job:
        return "TTS job not found or expired", 404

    sentences = split_into_natural_sentences(job["text"])
    voice = job["voice"]
    rate = job.get("rate", "+6%")

    def generate_stream():
        for sent in sentences:
            try:
                mp3_bytes = synthesize_edge_tts(sent, voice=voice, rate=rate)
                if mp3_bytes:
                    for i in range(0, len(mp3_bytes), 2048):
                        yield mp3_bytes[i:i + 2048]
            except Exception as e:
                print(f"TTS sentence error ({sent[:25]}): {e}")

    return Response(
        stream_with_context(generate_stream()),
        mimetype="audio/mpeg",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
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
        rate = data.get("rate") or request.form.get("rate") or "+6%"
    else:
        raw_text = request.args.get("text", "")
        voice = request.args.get("voice", "mr-IN-ManoharNeural")
        rate = request.args.get("rate", "+6%")

    clean_text = clean_tts_text(raw_text)
    if not clean_text:
        return "Empty text", 400

    sentences = split_into_natural_sentences(clean_text)

    def generate_stream():
        for sent in sentences:
            try:
                mp3_bytes = synthesize_edge_tts(
                    sent,
                    voice=voice.strip() or "mr-IN-ManoharNeural",
                    rate=rate.strip() or "+6%"
                )
                if mp3_bytes:
                    for i in range(0, len(mp3_bytes), 2048):
                        yield mp3_bytes[i:i + 2048]
            except Exception as e:
                print("TTS Error:", e)

    return Response(
        stream_with_context(generate_stream()),
        mimetype="audio/mpeg",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
            "Connection": "close"
        }
    )


@app.route("/yt_last_log")
def yt_last_log():
    return jsonify(LAST_LOG)


@app.route("/yt_search")
def yt_search():
    q = request.args.get("q", "").strip()
    if not q:
        return jsonify([])

    q_lower = q.lower()
    is_url = q_lower.startswith("http://") or q_lower.startswith("https://")
    vid_from_url, plist_from_url = extract_youtube_ids(q) if is_url else ("", "")

    # १. जर सिंगल व्हिडिओ लिंक असेल (youtu.be/... किंवा watch?v=...) आणि playlist नसेल
    if is_url and vid_from_url and not plist_from_url:
        title, author, _ = fetch_video_meta(vid_from_url)
        final_title = title or f"YouTube ({vid_from_url})"
        META_CACHE[vid_from_url] = {"title": final_title, "author": author, "query": final_title}
        return jsonify([{"id": vid_from_url, "title": final_title}])

    # २. जर प्लेलिस्ट लिंक असेल तर yt-dlp ने यादी काढा
    if is_url and plist_from_url:
        target = f"https://www.youtube.com/playlist?list={plist_from_url}"
        max_items = 25
    elif is_url:
        target = q
        max_items = 25
    else:
        target = f"ytsearch10:{q}"
        max_items = 10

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
        items = []

        if res.returncode == 0 and res.stdout.strip():
            data = json.loads(res.stdout)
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

        if items:
            return jsonify(items[:max_items])

        # जर लिंकमध्ये v= आणि list= दोन्ही असतील आणि प्लेलिस्ट चालली नाही, तर सिंगल व्हिडिओ वाजवा
        if is_url and vid_from_url:
            title, author, _ = fetch_video_meta(vid_from_url)
            final_title = title or f"YouTube ({vid_from_url})"
            META_CACHE[vid_from_url] = {"title": final_title, "author": author, "query": final_title}
            return jsonify([{"id": vid_from_url, "title": final_title}])

        return jsonify([])
    except Exception as e:
        print("Search Exception:", e)
        if is_url and vid_from_url:
            title, author, _ = fetch_video_meta(vid_from_url)
            final_title = title or f"YouTube ({vid_from_url})"
            META_CACHE[vid_from_url] = {"title": final_title, "author": author, "query": final_title}
            return jsonify([{"id": vid_from_url, "title": final_title}])
        return jsonify([])


def launch_audio_pipeline(yt_args):
    yt_cmd = [
        *get_ytdlp_cmd(),
        "--force-ipv4",
        "--no-progress",
        "--no-playlist",
        "--no-warnings",
        "--socket-timeout", "15",
        "--retries", "4",
        "--fragment-retries", "4",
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
        "clean_query": clean_title,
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
                "youtube_pot",
                [
                    "--extractor-args", "youtube:player_client=web_embedded,tv_simply,mweb",
                    *get_proxy_args(),
                    "-f", "bestaudio/best",
                    video_url
                ],
                12.0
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
                    15.0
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
                    12.0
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
                        f"scsearch3:{fallback_q}"
                    ],
                    10.0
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
    app.run(host="0.0.0.0", port=port, threaded=True)
