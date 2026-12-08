import os
import sys
import re
import html
import base64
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
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from flask import Flask, request, jsonify, Response, stream_with_context

try:
    import edge_tts
except ImportError:
    edge_tts = None

app = Flask(__name__)

CACHE_FILE = "/tmp/shiva_yt_only_cache.json"
COOKIE_FILE = "/tmp/shiva_yt_cookies.txt"
CACHE_LOCK = threading.Lock()
TTS_JOBS = {}
TTS_LOCK = threading.Lock()

_MARATHI_DIGITS = str.maketrans("०१२३४५६७८९", "0123456789")


def _load_cache():
    try:
        if os.path.exists(CACHE_FILE):
            with open(CACHE_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    return data.get("meta", {}), data.get("streams", {})
    except Exception as e:
        print("Cache load warning:", e)
    return {}, {}


def _save_cache():
    try:
        with CACHE_LOCK:
            tmp_path = CACHE_FILE + ".tmp"
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump({"meta": META_CACHE, "streams": STREAM_URL_CACHE}, f, ensure_ascii=False)
            os.replace(tmp_path, CACHE_FILE)
    except Exception as e:
        print("Cache save warning:", e)


META_CACHE, STREAM_URL_CACHE = _load_cache()


def get_ytdlp_cmd():
    yt_bin = shutil.which("yt-dlp")
    if yt_bin:
        return [yt_bin]
    return [sys.executable, "-m", "yt_dlp"]


def _sanitize_netscape_cookies(raw_ck):
    content = raw_ck.strip()
    if "\t" not in content and not content.startswith("#"):
        try:
            decoded = base64.b64decode(content).decode("utf-8", errors="ignore")
            if "youtube.com" in decoded:
                content = decoded
        except Exception:
            pass

    content = content.replace("\r\n", "\n").replace("\r", "\n")
    out_lines = ["# Netscape HTTP Cookie File"]
    valid_count = 0

    for raw_ln in content.splitlines():
        ln = raw_ln.strip()
        if not ln:
            continue
        if ln.startswith("#") and not ln.startswith("#HttpOnly_"):
            continue
        if "\t" in ln:
            parts = ln.split("\t")
            if len(parts) >= 7:
                out_lines.append("\t".join(parts[:6]) + "\t" + "\t".join(parts[6:]))
                valid_count += 1
                continue
        parts = ln.split()
        if len(parts) >= 7:
            out_lines.append("\t".join(parts[:6]) + "\t" + " ".join(parts[6:]))
            valid_count += 1

    return "\n".join(out_lines) + "\n", valid_count


def get_cookie_args():
    raw_ck = os.environ.get("YT_COOKIES", "").strip()
    if not raw_ck:
        return []
    try:
        clean_content, count = _sanitize_netscape_cookies(raw_ck)
        if count == 0:
            return []
        with open(COOKIE_FILE, "w", encoding="utf-8") as f:
            f.write(clean_content)
        return ["--cookies", COOKIE_FILE]
    except Exception as e:
        print("Cookie write warning:", e)
        return []


LAST_LOG = {
    "vid": "",
    "song_title": "",
    "chapters_found": 0,
    "extracted_songs": [],
    "playlist_items_found": 0,
    "playlist_source": "",
    "cookies_configured": False,
    "cookie_lines_valid": 0,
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
            "-t", "0.1",
            "-ar", "44100", "-ac", "2", "-b:a", "64k",
            "-write_xing", "0", "-id3v2_version", "0",
            "-f", "mp3", "pipe:1"
        ]
        res = subprocess.run(cmd, capture_output=True, timeout=8)
        if res.returncode == 0 and len(res.stdout) > 100:
            return res.stdout
    except Exception as e:
        print("Silent MP3 gen warning:", e)
    return b""


VALID_SILENT_MP3 = build_valid_silent_mp3()


def get_proxy():
    return os.environ.get("YT_PROXY", "").strip()


def get_proxy_args():
    proxy = get_proxy()
    return ["--proxy", proxy] if proxy else []


def urlopen_yt(req, timeout=8.0, use_proxy=True):
    proxy = get_proxy() if use_proxy else ""
    if proxy:
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({"http": proxy, "https": proxy})
        )
        return opener.open(req, timeout=timeout)
    return urllib.request.urlopen(req, timeout=timeout)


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


def is_invalid_yt_title(title):
    if not title:
        return True
    t = title.strip().lower()
    if len(t) < 2:
        return True
    bad_phrases = [
        "before you continue",
        "sign in",
        "consent",
        "video unavailable",
        "private video",
        "members-only",
        "deleted video"
    ]
    if t in ("youtube", "- youtube"):
        return True
    for bp in bad_phrases:
        if bp in t and len(t) < 50:
            return True
    if re.match(r"^youtube\s*\([a-z0-9_-]{11}\)$", t):
        return True
    return False


# --- OLED स्क्रीनवर स्वच्छ इंग्रजी अक्षरे दिसण्यासाठी देवनागरी -> रोमन रूपांतरण ---
def _transliterate_word(word):
    vowels = {
        "अ": "a", "आ": "aa", "इ": "i", "ई": "ee", "उ": "u", "ऊ": "oo",
        "ऋ": "ri", "ए": "e", "ऐ": "ai", "ओ": "o", "औ": "au", "ॲ": "a", "ऑ": "o"
    }
    matras = {
        "ा": "a", "ि": "i", "ी": "ee", "ु": "u", "ू": "oo",
        "ृ": "ri", "े": "e", "ै": "ai", "ो": "o", "ौ": "au",
        "ॅ": "a", "ॉ": "o", "्": ""
    }
    consonants = {
        "क": "k", "ख": "kh", "ग": "g", "घ": "gh", "ङ": "ng",
        "च": "ch", "छ": "chh", "ज": "j", "झ": "jh", "ञ": "ny",
        "ट": "t", "ठ": "th", "ड": "d", "ढ": "dh", "ण": "n",
        "त": "t", "थ": "th", "द": "d", "ध": "dh", "न": "n",
        "प": "p", "फ": "ph", "ब": "b", "भ": "bh", "म": "m",
        "य": "y", "र": "r", "ल": "l", "ळ": "l", "व": "v",
        "श": "sh", "ष": "sh", "स": "s", "ह": "h",
        "क़": "q", "ख़": "kh", "ग़": "gh", "ज़": "z", "ड़": "d", "ढ़": "dh", "फ़": "f"
    }
    nasals = {"ं": "n", "ँ": "n", "ः": "h"}

    chars = list(word)
    n = len(chars)
    out = []
    i = 0
    while i < n:
        ch = chars[i]
        if ch in consonants:
            out.append(consonants[ch])
            nxt = chars[i + 1] if (i + 1) < n else ""
            if nxt in matras:
                out.append(matras[nxt])
                i += 2
                continue
            is_last_consonant = (i == n - 1) or (i == n - 2 and chars[i + 1] in nasals)
            if not is_last_consonant and nxt and (nxt in consonants or nxt in vowels or nxt in nasals):
                out.append("a")
        elif ch in vowels:
            out.append(vowels[ch])
        elif ch in nasals:
            out.append(nasals[ch])
        elif ch in matras:
            out.append(matras[ch])
        else:
            out.append(ch)
        i += 1
    return "".join(out)


def devanagari_to_roman(text):
    if not text or not re.search(r"[\u0900-\u097F]", text):
        return ""
    tokens = re.findall(r"[\u0900-\u097F]+|[a-zA-Z0-9]+", text)
    converted = []
    for tok in tokens:
        if re.search(r"[\u0900-\u097F]", tok):
            converted.append(_transliterate_word(tok))
        else:
            converted.append(tok)
    res = " ".join(converted)
    return re.sub(r"\s+", " ", res).strip().title()


# --- TTS (नैसर्गिक मराठी आवाज ManoharNeural) ---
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


# --- YouTube Chapters आणि Jukebox Timestamps पार्सर ---
def _parse_ts_to_sec(ts_str):
    parts = [int(p) for p in ts_str.translate(_MARATHI_DIGITS).replace(".", ":").strip().split(":")]
    if len(parts) == 3:
        return parts[0] * 3600 + parts[1] * 60 + parts[2]
    if len(parts) == 2:
        return parts[0] * 60 + parts[1]
    return 0


def _clean_chapter_song_title(cand):
    cand = re.sub(r'^[\d०-९\.\)\-\–\—\:\|\•\*\►\♪\s]+', '', cand).strip()
    cand = re.sub(r'[\-\–\—\:\|\s]*\(?\s*\d{1,2}[:\.]\d{2}(?:[:\.]\d{2})?\s*(?:[\-\–]\s*\d{1,2}[:\.]\d{2}(?:[:\.]\d{2})?)?\s*\)?\s*$', '', cand).strip()
    return cand


def _parse_timestamps_from_text(desc_text):
    chapters = []
    seen = set()

    for line in desc_text.splitlines():
        ln = line.translate(_MARATHI_DIGITS).strip()
        if not ln:
            continue

        m0 = re.match(
            r'^(?:[^\w\u0900-\u097F]*\d+[\.\)\-]\s*)?(?:\[|\()?\s*(\d{1,2}[:\.]\d{2}(?:[:\.]\d{2})?)\s*[\-\–\—to]+\s*(\d{1,2}[:\.]\d{2}(?:[:\.]\d{2})?)\s*(?:\]|\))?\s*[\-\–\—\:\|\.]*\s*(.+)$',
            ln,
            flags=re.I
        )
        m1 = re.match(
            r'^(?:[^\w\u0900-\u097F]*\d+[\.\)\-]\s*)?(?:\[|\()?\s*(\d{1,2}[:\.]\d{2}(?:[:\.]\d{2})?)\s*(?:\]|\))?\s*[\-\–\—\:\|\.]*\s*(.+)$',
            ln
        )
        m2 = re.match(
            r'^(?:[^\w\u0900-\u097F]*\d+[\.\)\-]\s*)?(.+?)\s*[\-\–\—\:\|]*\s*(?:\[|\()?\s*(\d{1,2}[:\.]\d{2}(?:[:\.]\d{2})?)\s*(?:\]|\))?\s*$',
            ln
        )

        cand = ""
        start_s = 0
        end_s = None
        if m0 and len(m0.group(3).strip()) >= 3:
            start_s = _parse_ts_to_sec(m0.group(1))
            end_s = _parse_ts_to_sec(m0.group(2))
            cand = m0.group(3).strip()
        elif m1 and len(m1.group(2).strip()) >= 3:
            start_s = _parse_ts_to_sec(m1.group(1))
            cand = m1.group(2).strip()
        elif m2 and len(m2.group(1).strip()) >= 3:
            cand = m2.group(1).strip()
            start_s = _parse_ts_to_sec(m2.group(2))

        if cand:
            cand = _clean_chapter_song_title(cand)
            if len(cand) >= 3 and cand.lower() not in ("intro", "start", "outro", "end", "songs", "tracklist") and cand not in seen:
                seen.add(cand)
                item = {"title": cand, "start": start_s}
                if end_s and end_s > start_s:
                    item["end"] = end_s
                chapters.append(item)

    return chapters


def _extract_yt_text(title_obj):
    if not isinstance(title_obj, dict):
        return ""
    if title_obj.get("simpleText"):
        return html.unescape(str(title_obj["simpleText"])).strip()
    runs = title_obj.get("runs")
    if isinstance(runs, list):
        return html.unescape("".join(str(r.get("text", "")) for r in runs)).strip()
    return ""


def _walk_yt_initial_data(node, chapters_out, seen_ch, desc_texts):
    if isinstance(node, dict):
        for ch_key in ("macroMarkersListItemRenderer", "chapterRenderer"):
            item = node.get(ch_key)
            if isinstance(item, dict):
                t = _clean_chapter_song_title(_extract_yt_text(item.get("title")))
                ms = item.get("timeRangeStartMillis")
                if t and len(t) >= 3 and t.lower() not in ("intro", "start", "outro", "end") and t not in seen_ch:
                    seen_ch.add(t)
                    chapters_out.append({"title": t, "start": int(ms) // 1000 if ms is not None else 0})

        for desc_key in ("attributedDescription", "attributedDescriptionBodyText"):
            d_obj = node.get(desc_key)
            if isinstance(d_obj, dict) and isinstance(d_obj.get("content"), str):
                txt = d_obj["content"].strip()
                if txt and txt not in desc_texts:
                    desc_texts.append(txt)

        if "description" in node and isinstance(node["description"], dict):
            d_txt = _extract_yt_text(node["description"])
            if d_txt and d_txt not in desc_texts:
                desc_texts.append(d_txt)

        for val in node.values():
            _walk_yt_initial_data(val, chapters_out, seen_ch, desc_texts)
    elif isinstance(node, list):
        for item in node:
            _walk_yt_initial_data(item, chapters_out, seen_ch, desc_texts)


def _finalize_chapters(chapters, total_duration=0):
    for i in range(len(chapters)):
        if chapters[i].get("end"):
            continue
        if i + 1 < len(chapters) and chapters[i + 1].get("start", 0) > chapters[i].get("start", 0):
            chapters[i]["end"] = chapters[i + 1]["start"]
        elif total_duration > chapters[i].get("start", 0):
            chapters[i]["end"] = total_duration
        else:
            chapters[i]["end"] = chapters[i].get("start", 0) + 420
    return chapters


def _task_watch_html(vid):
    title, author, chapters, duration = "", "", [], 0
    seen, desc_texts = set(), []
    try:
        watch_url = f"https://www.youtube.com/watch?v={urllib.parse.quote(vid)}&hl=en"
        req = urllib.request.Request(
            watch_url,
            headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
                "Accept-Language": "en-US,en;q=0.9",
                "Cookie": "SOCS=CAESHAgBEhJnd3NfMjAyMzA4MTAtMF9SQzIaAmVuIAEaBgiA_LyaBg; CONSENT=YES+cb"
            }
        )
        with urlopen_yt(req, timeout=5.5) as resp:
            page_html = resp.read().decode("utf-8", errors="ignore")

            for var_pat in (
                r'(?:var\s+ytInitialPlayerResponse|window\["ytInitialPlayerResponse"\])\s*=\s*\{',
                r'(?:var\s+ytInitialData|window\["ytInitialData"\])\s*=\s*\{'
            ):
                m_json = re.search(var_pat, page_html)
                if m_json:
                    try:
                        decoder = json.JSONDecoder()
                        obj, _ = decoder.raw_decode(page_html, m_json.end() - 1)
                        vd = obj.get("videoDetails") or {}
                        if vd.get("videoId") == vid:
                            t_cand = html.unescape(vd.get("title") or "").strip()
                            if t_cand and not is_invalid_yt_title(t_cand):
                                title = t_cand
                            if vd.get("author"):
                                author = html.unescape(vd["author"]).strip()
                            if vd.get("lengthSeconds"):
                                duration = int(vd["lengthSeconds"])
                            if vd.get("shortDescription"):
                                desc_texts.append(vd["shortDescription"])
                        _walk_yt_initial_data(obj, chapters, seen, desc_texts)
                    except Exception:
                        pass

            if not title:
                for pat in (
                    r'<meta\s+property="og:title"\s+content="([^"]+)"',
                    r'<meta\s+name="title"\s+content="([^"]+)"',
                    r"<title>(.*?)\s*-\s*YouTube</title>"
                ):
                    m = re.search(pat, page_html, flags=re.I | re.S)
                    if m:
                        cand = html.unescape(m.group(1)).strip()
                        if not is_invalid_yt_title(cand):
                            title = cand
                            break

            if len(chapters) < 2:
                for d_txt in desc_texts:
                    parsed = _parse_timestamps_from_text(d_txt)
                    if len(parsed) > len(chapters):
                        chapters = parsed
                    if len(chapters) >= 2:
                        break
    except Exception as e:
        print("Watch HTML task warning:", e)
    return title, author, _finalize_chapters(chapters, duration), duration


def _task_innertube_player(vid):
    try:
        api_url = "https://www.youtube.com/youtubei/v1/player?prettyPrint=false"
        body = json.dumps({
            "context": {
                "client": {
                    "clientName": "WEB",
                    "clientVersion": "2.20241126.01.00",
                    "hl": "en",
                    "gl": "IN"
                }
            },
            "videoId": vid
        }).encode("utf-8")
        req = urllib.request.Request(
            api_url,
            data=body,
            headers={
                "Content-Type": "application/json",
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
            }
        )
        with urlopen_yt(req, timeout=5.5) as resp:
            data = json.loads(resp.read().decode("utf-8", errors="ignore"))
            vd = data.get("videoDetails") or {}
            t = html.unescape(vd.get("title") or "").strip()
            auth = html.unescape(vd.get("author") or "").strip()
            dur = int(vd.get("lengthSeconds") or 0)
            desc = vd.get("shortDescription") or ""
            ch = _finalize_chapters(_parse_timestamps_from_text(desc), dur) if desc else []
            return (t if not is_invalid_yt_title(t) else ""), auth, ch, dur
    except Exception as e:
        print("Innertube player task warning:", e)
        return "", "", [], 0


def _task_innertube_next(vid):
    chapters, seen, desc_texts = [], set(), []
    try:
        api_url = "https://www.youtube.com/youtubei/v1/next?prettyPrint=false"
        body = json.dumps({
            "context": {
                "client": {
                    "clientName": "WEB",
                    "clientVersion": "2.20241126.01.00",
                    "hl": "en",
                    "gl": "IN"
                }
            },
            "videoId": vid
        }).encode("utf-8")
        req = urllib.request.Request(
            api_url,
            data=body,
            headers={
                "Content-Type": "application/json",
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
            }
        )
        with urlopen_yt(req, timeout=5.5) as resp:
            yt_data = json.loads(resp.read().decode("utf-8", errors="ignore"))
            _walk_yt_initial_data(yt_data, chapters, seen, desc_texts)
            if len(chapters) < 2:
                for d_txt in desc_texts:
                    parsed = _parse_timestamps_from_text(d_txt)
                    if len(parsed) > len(chapters):
                        chapters = parsed
                    if len(chapters) >= 2:
                        break
    except Exception as e:
        print("Innertube next task warning:", e)
    return "", "", _finalize_chapters(chapters, 0), 0


def _store_chapter_entries(vid, author, chapters):
    items = []
    for idx, ch in enumerate(chapters[:25]):
        ch_id = f"{vid}__ch__{idx}"
        ch_title = ch["title"]
        disp_title = devanagari_to_roman(ch_title) or ch_title
        META_CACHE[ch_id] = {
            "title": ch_title,
            "author": author,
            "base_vid": vid,
            "start": ch.get("start", 0),
            "end": ch.get("end", 420)
        }
        items.append({"id": ch_id, "title": disp_title})
    return items


def fetch_video_meta(vid, need_chapters=False):
    cached = META_CACHE.get(vid, {})
    title = cached.get("title", "")
    author = cached.get("author", "")
    chapters = cached.get("chapters", [])
    duration = cached.get("duration", 0)
    checked_full = cached.get("checked_full", False)

    if is_invalid_yt_title(title):
        title = ""

    if title and (not need_chapters or checked_full or len(chapters) >= 2):
        return title, author

    tasks = [_task_watch_html, _task_innertube_player]
    if need_chapters:
        tasks.append(_task_innertube_next)

    executor = ThreadPoolExecutor(max_workers=len(tasks))
    futures = [executor.submit(fn, vid) for fn in tasks]
    try:
        for fut in as_completed(futures, timeout=6.0):
            try:
                t_res, a_res, ch_res, dur_res = fut.result()
                if t_res and not title:
                    title = t_res
                if a_res and not author:
                    author = a_res
                if dur_res and not duration:
                    duration = dur_res
                if len(ch_res) > len(chapters):
                    chapters = ch_res
                if title and (not need_chapters or len(chapters) >= 2):
                    break
            except Exception:
                pass
    except Exception:
        pass
    finally:
        executor.shutdown(wait=False)

    if chapters:
        chapters = _finalize_chapters(chapters, duration)

    if title and not is_invalid_yt_title(title):
        META_CACHE[vid] = {
            "title": title,
            "author": author,
            "duration": duration,
            "chapters": chapters,
            "checked_full": need_chapters or checked_full or (len(chapters) >= 2)
        }
        if len(chapters) >= 2:
            _store_chapter_entries(vid, author, chapters)
        _save_cache()

    return title, author


# --- YouTube प्लेलिस्ट मधील सर्व व्हिडिओ काढण्याचे मार्ग ---
def fetch_playlist_items_from_rss(plist_id, max_items=25):
    items = []
    try:
        rss_url = f"https://www.youtube.com/feeds/videos.xml?playlist_id={urllib.parse.quote(plist_id)}"
        req = urllib.request.Request(
            rss_url,
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
        )
        with urlopen_yt(req, timeout=6.0) as resp:
            xml_bytes = resp.read()
            root = ET.fromstring(xml_bytes)
            atom_ns = "{http://www.w3.org/2005/Atom}"
            yt_ns = "{http://www.youtube.com/xml/schemas/2015}"
            seen = set()
            for entry in root.findall(f"{atom_ns}entry"):
                if len(items) >= max_items:
                    break
                vid_el = entry.find(f"{yt_ns}videoId")
                title_el = entry.find(f"{atom_ns}title")
                author_el = entry.find(f"{atom_ns}author/{atom_ns}name")
                vid = (vid_el.text or "").strip() if vid_el is not None else ""
                orig_t = html.unescape((title_el.text or "").strip()) if title_el is not None else ""
                author = html.unescape((author_el.text or "").strip()) if author_el is not None else ""
                if vid and len(vid) == 11 and vid not in seen and not is_invalid_yt_title(orig_t):
                    seen.add(vid)
                    disp_t = devanagari_to_roman(orig_t) or orig_t
                    META_CACHE[vid] = {
                        "title": orig_t,
                        "author": author,
                        "chapters": [],
                        "checked_full": True
                    }
                    items.append({"id": vid, "title": disp_t})
        if items:
            _save_cache()
    except Exception as e:
        print("Playlist RSS warning:", e)
    return items


def _walk_playlist_videos(node, out_list, seen_ids):
    if isinstance(node, dict):
        for key in ("playlistVideoRenderer", "playlistPanelVideoRenderer"):
            pvr = node.get(key)
            if isinstance(pvr, dict):
                vid = (pvr.get("videoId") or "").strip()
                if vid and len(vid) == 11 and vid not in seen_ids:
                    raw_t = _extract_yt_text(pvr.get("title"))
                    if raw_t and not is_invalid_yt_title(raw_t):
                        seen_ids.add(vid)
                        author = _extract_yt_text(pvr.get("shortBylineText"))
                        out_list.append({"id": vid, "title": raw_t, "author": author})
                return
        for val in node.values():
            _walk_playlist_videos(val, out_list, seen_ids)
    elif isinstance(node, list):
        for item in node:
            _walk_playlist_videos(item, out_list, seen_ids)


def fetch_playlist_items_from_innertube(plist_id, max_items=25):
    items = []
    try:
        api_url = "https://www.youtube.com/youtubei/v1/browse?prettyPrint=false"
        body = json.dumps({
            "context": {
                "client": {
                    "clientName": "WEB",
                    "clientVersion": "2.20241126.01.00",
                    "hl": "en",
                    "gl": "IN"
                }
            },
            "browseId": f"VL{plist_id}"
        }).encode("utf-8")
        req = urllib.request.Request(
            api_url,
            data=body,
            headers={
                "Content-Type": "application/json",
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
            }
        )
        with urlopen_yt(req, timeout=6.0) as resp:
            yt_data = json.loads(resp.read().decode("utf-8", errors="ignore"))
            raw_items = []
            _walk_playlist_videos(yt_data, raw_items, set())
            for it in raw_items[:max_items]:
                vid = it["id"]
                orig_t = it["title"]
                disp_t = devanagari_to_roman(orig_t) or orig_t
                META_CACHE[vid] = {
                    "title": orig_t,
                    "author": it.get("author", ""),
                    "chapters": [],
                    "checked_full": True
                }
                items.append({"id": vid, "title": disp_t})
        if items:
            _save_cache()
    except Exception as e:
        print("Playlist Innertube warning:", e)
    return items


# --- १. समांतर (Parallel) पद्धतीने २ सेकंदांत थेट YouTube ऑडिओ URL मिळवणे ---
def _resolve_worker_task(tag, yt_args):
    cmd = [
        *get_ytdlp_cmd(),
        "--force-ipv4",
        "--no-playlist",
        "--no-warnings",
        "--no-check-certificates",
        "--socket-timeout", "6",
        "-g",
        "-f", "bestaudio[ext=m4a]/bestaudio/best",
        *yt_args
    ]
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=7.5)
        if res.returncode == 0 and res.stdout.strip():
            lines = [ln.strip() for ln in res.stdout.splitlines() if ln.strip().startswith("http")]
            if lines:
                chosen = lines[-1]
                for ln in lines:
                    if "mime=audio" in ln:
                        chosen = ln
                        break
                return tag, chosen, ""
        err = (res.stderr or "").strip().splitlines()
        last_err = err[-1] if err else "no url returned"
        return tag, "", last_err[-180:]
    except subprocess.TimeoutExpired:
        return tag, "", "timeout (7.5s)"
    except Exception as e:
        return tag, "", str(e)[:150]


def resolve_youtube_audio_url_fast(vid, force_refresh=False):
    now = time.time()
    if not force_refresh:
        cached = STREAM_URL_CACHE.get(vid)
        if cached and cached.get("url") and (now - cached.get("ts", 0) < 7200):
            return cached["url"], cached.get("use_proxy", True), cached.get("tag", "cache")

    video_url = f"https://www.youtube.com/watch?v={vid}"
    proxy_args = get_proxy_args()
    cookie_args = get_cookie_args()

    candidates = []
    if proxy_args:
        candidates.append((
            "proxy_android_vr",
            ["--extractor-args", "youtube:player_client=android_vr", *proxy_args, video_url],
            True
        ))
        if cookie_args:
            candidates.append((
                "proxy_cookies_tv",
                ["--extractor-args", "youtube:player_client=tv", *proxy_args, *cookie_args, video_url],
                True
            ))
            candidates.append((
                "proxy_cookies_mweb",
                ["--extractor-args", "youtube:player_client=mweb", *proxy_args, *cookie_args, video_url],
                True
            ))

    candidates.append((
        "direct_android_vr",
        ["--extractor-args", "youtube:player_client=android_vr", video_url],
        False
    ))

    proxy_map = {tag: use_p for tag, _, use_p in candidates}
    errors = []

    executor = ThreadPoolExecutor(max_workers=len(candidates))
    futures = [executor.submit(_resolve_worker_task, tag, args) for tag, args, _ in candidates]
    try:
        for fut in as_completed(futures, timeout=8.5):
            tag, url, err = fut.result()
            if url:
                use_p = proxy_map.get(tag, True)
                STREAM_URL_CACHE[vid] = {"url": url, "use_proxy": use_p, "tag": tag, "ts": now}
                _save_cache()
                return url, use_p, tag
            elif err:
                errors.append(f"[{tag}] {err}")
    except Exception:
        errors.append("parallel resolver timeout")
    finally:
        executor.shutdown(wait=False)

    LAST_LOG["error"] = " | ".join(errors)
    return "", True, ""


# --- २. थेट Python Proxy द्वारे ऑडिओ चंक्स ffmpeg ला पाठवणे (झटपट प्लेबॅक) ---
def stream_audio_pipeline(audio_url, use_proxy, vid, ch_start, ch_end, abort_ev):
    # जर Jukebox मधील मधले गाणे (ch_start > 0) असेल तर yt-dlp --download-sections वापरा
    if ch_start > 0 or ch_end > 0:
        sec_args = ["--download-sections", f"*{ch_start}-{ch_end}"] if ch_end > ch_start else ["--download-sections", f"*{ch_start}-inf"]
        proxy_args = get_proxy_args() if use_proxy else []
        cookie_args = get_cookie_args()
        yt_cmd = [
            *get_ytdlp_cmd(),
            "--force-ipv4",
            "--no-progress",
            "--no-playlist",
            "--no-warnings",
            "--no-check-certificates",
            "--extractor-args", "youtube:player_client=android_vr,tv",
            *proxy_args,
            *cookie_args,
            "-f", "bestaudio/best",
            *sec_args,
            "-o", "-",
            f"https://www.youtube.com/watch?v={vid}"
        ]
        ff_cmd = [
            "ffmpeg", "-loglevel", "error",
            "-probesize", "32768", "-analyzeduration", "500000", "-fflags", "+nobuffer",
            "-i", "pipe:0", "-vn", "-ar", "44100", "-ac", "2", "-b:a", "64k",
            "-write_xing", "0", "-id3v2_version", "0", "-f", "mp3", "pipe:1"
        ]
        yt_proc = subprocess.Popen(yt_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        ff_proc = subprocess.Popen(ff_cmd, stdin=yt_proc.stdout, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        yt_proc.stdout.close()

        def cleanup_sec():
            for p in (ff_proc, yt_proc):
                try:
                    p.kill()
                    p.wait(timeout=1)
                except Exception:
                    pass

        return ff_proc.stdout, cleanup_sec

    # सामान्य सिंगल गाणी आणि प्लेलिस्टमधील गाण्यांसाठी: Python Proxy -> ffmpeg थेट पाईप (१ सेकंदात सुरू)
    ff_cmd = [
        "ffmpeg", "-loglevel", "error",
        "-probesize", "32768", "-analyzeduration", "500000", "-fflags", "+nobuffer",
        "-i", "pipe:0", "-vn", "-ar", "44100", "-ac", "2", "-b:a", "64k",
        "-write_xing", "0", "-id3v2_version", "0", "-f", "mp3", "pipe:1"
    ]
    ff_proc = subprocess.Popen(ff_cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def feed_ffmpeg():
        try:
            req = urllib.request.Request(
                audio_url,
                headers={
                    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
                    "Accept": "*/*"
                }
            )
            with urlopen_yt(req, timeout=10.0, use_proxy=use_proxy) as resp:
                while not abort_ev.is_set():
                    data = resp.read(16384)
                    if not data:
                        break
                    ff_proc.stdin.write(data)
                    ff_proc.stdin.flush()
        except Exception as e:
            if not abort_ev.is_set():
                LAST_LOG["error"] = f"Stream feed error: {str(e)[:150]}"
        finally:
            try:
                ff_proc.stdin.close()
            except Exception:
                pass

    threading.Thread(target=feed_ffmpeg, daemon=True).start()

    def cleanup_direct():
        try:
            ff_proc.kill()
            ff_proc.wait(timeout=1)
        except Exception:
            pass

    return ff_proc.stdout, cleanup_direct


# --- वेब रूट्स ---
@app.route("/")
def home():
    _, ck_count = _sanitize_netscape_cookies(os.environ.get("YT_COOKIES", ""))
    return jsonify({
        "status": "running",
        "service": "Shiva Pure YouTube Audio & Streaming TTS Bridge",
        "mode": "youtube_only_parallel",
        "tts_ready": edge_tts is not None,
        "tts_voice": "mr-IN-ManoharNeural",
        "proxy_configured": bool(get_proxy()),
        "cookies_configured": ck_count > 0,
        "cookie_lines_valid": ck_count,
        "cached_tracks": len(META_CACHE),
        "cached_streams": len(STREAM_URL_CACHE)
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


def build_single_video_items(vid):
    title, author = fetch_video_meta(vid, need_chapters=True)
    chapters = META_CACHE.get(vid, {}).get("chapters", [])
    LAST_LOG["chapters_found"] = len(chapters)
    LAST_LOG["extracted_songs"] = [c["title"] for c in chapters[:15]]

    # गाण्याची लिंक आधीच बॅकग्राउंडमध्ये तयार ठेवा
    threading.Thread(target=resolve_youtube_audio_url_fast, args=(vid,), daemon=True).start()

    if len(chapters) >= 2:
        items = _store_chapter_entries(vid, author, chapters)
        _save_cache()
        return items

    final_title = title if not is_invalid_yt_title(title) else f"YouTube ({vid})"
    disp_title = devanagari_to_roman(final_title) or final_title
    META_CACHE[vid] = {
        "title": final_title,
        "author": author,
        "chapters": chapters,
        "checked_full": True
    }
    _save_cache()
    return [{"id": vid, "title": disp_title}]


@app.route("/yt_search")
def yt_search():
    q = request.args.get("q", "").strip()
    if not q:
        return jsonify([])

    q_lower = q.lower()
    is_url = q_lower.startswith("http://") or q_lower.startswith("https://")
    vid_from_url, plist_from_url = extract_youtube_ids(q) if is_url else ("", "")

    if is_url and vid_from_url and not plist_from_url:
        return jsonify(build_single_video_items(vid_from_url))

    if is_url and plist_from_url:
        rss_items = fetch_playlist_items_from_rss(plist_from_url, max_items=25)
        if rss_items:
            LAST_LOG["playlist_items_found"] = len(rss_items)
            LAST_LOG["playlist_source"] = "youtube_rss"
            threading.Thread(target=resolve_youtube_audio_url_fast, args=(rss_items[0]["id"],), daemon=True).start()
            return jsonify(rss_items)

        it_items = fetch_playlist_items_from_innertube(plist_from_url, max_items=25)
        if it_items:
            LAST_LOG["playlist_items_found"] = len(it_items)
            LAST_LOG["playlist_source"] = "youtube_innertube"
            threading.Thread(target=resolve_youtube_audio_url_fast, args=(it_items[0]["id"],), daemon=True).start()
            return jsonify(it_items)

    target = f"https://www.youtube.com/playlist?list={plist_from_url}" if (is_url and plist_from_url) else (q if is_url else f"ytsearch10:{q}")
    max_items = 25 if is_url else 10

    cmd = [
        *get_ytdlp_cmd(),
        "--force-ipv4",
        "--flat-playlist",
        "--dump-single-json",
        "--no-warnings",
        "--no-check-certificates",
        "--extractor-args", "youtube:player_client=android_vr",
        *get_proxy_args(),
        "--playlist-end", str(max_items),
        target
    ]

    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
        items = []

        if res.returncode == 0 and res.stdout.strip():
            data = json.loads(res.stdout)
            if "entries" in data and data["entries"]:
                for entry in data["entries"]:
                    if not entry:
                        continue
                    vid = (entry.get("id") or "").strip()
                    title = (entry.get("title") or "YouTube Audio").strip()
                    author = entry.get("uploader", "") or entry.get("channel", "")
                    if vid and len(vid) == 11 and not is_invalid_yt_title(title):
                        disp_t = devanagari_to_roman(title) or title
                        META_CACHE[vid] = {"title": title, "author": author, "chapters": []}
                        items.append({"id": vid, "title": disp_t})
            elif data.get("id") and data.get("_type") != "playlist" and len(str(data.get("id"))) == 11:
                vid = str(data.get("id")).strip()
                title = (data.get("title") or "YouTube Audio").strip()
                disp_t = devanagari_to_roman(title) or title
                META_CACHE[vid] = {"title": title, "author": "", "chapters": []}
                items.append({"id": vid, "title": disp_t})

        if items:
            _save_cache()
            LAST_LOG["playlist_items_found"] = len(items)
            LAST_LOG["playlist_source"] = "ytdlp_flat"
            threading.Thread(target=resolve_youtube_audio_url_fast, args=(items[0]["id"],), daemon=True).start()
            return jsonify(items[:max_items])

        if is_url and vid_from_url:
            return jsonify(build_single_video_items(vid_from_url))

        return jsonify([])
    except Exception as e:
        print("Search Exception:", e)
        if is_url and vid_from_url:
            return jsonify(build_single_video_items(vid_from_url))
        return jsonify([])


@app.route("/yt_stream")
def yt_stream():
    raw_id = request.args.get("id", "").strip()
    if not raw_id:
        return "Missing video ID", 400

    is_chapter = "__ch__" in raw_id
    base_vid = raw_id.split("__ch__")[0] if is_chapter else raw_id
    ch_start = 0
    ch_end = 0
    raw_title = ""

    if is_chapter:
        if raw_id not in META_CACHE:
            m_disk, s_disk = _load_cache()
            META_CACHE.update(m_disk)
            STREAM_URL_CACHE.update(s_disk)
        if raw_id not in META_CACHE:
            fetch_video_meta(base_vid, need_chapters=True)

        cached = META_CACHE.get(raw_id)
        if cached:
            raw_title = cached.get("title", "")
            ch_start = cached.get("start", 0)
            ch_end = cached.get("end", 0)
        else:
            try:
                ch_idx = int(raw_id.split("__ch__")[1])
                ch_list = META_CACHE.get(base_vid, {}).get("chapters", [])
                if 0 <= ch_idx < len(ch_list):
                    raw_title = ch_list[ch_idx].get("title", "")
                    ch_start = ch_list[ch_idx].get("start", 0)
                    ch_end = ch_list[ch_idx].get("end", 0)
            except Exception:
                pass
    else:
        if raw_id not in META_CACHE:
            m_disk, s_disk = _load_cache()
            META_CACHE.update(m_disk)
            STREAM_URL_CACHE.update(s_disk)
        raw_title, _ = fetch_video_meta(base_vid, need_chapters=False)

    _, ck_count = _sanitize_netscape_cookies(os.environ.get("YT_COOKIES", ""))

    LAST_LOG.update({
        "vid": raw_id,
        "song_title": raw_title,
        "cookies_configured": ck_count > 0,
        "cookie_lines_valid": ck_count,
        "status": "resolving_url",
        "source_used": "",
        "real_audio_started": False,
        "real_bytes_sent": 0,
        "wait_seconds": 0.0,
        "error": ""
    })

    out_q = queue.Queue(maxsize=64)
    abort_ev = threading.Event()

    def resolver_worker():
        t0 = time.time()
        try:
            if is_chapter and not raw_title:
                LAST_LOG["status"] = "chapter_not_found"
                LAST_LOG["error"] = f"Chapter metadata missing for {raw_id}"
                return

            for attempt in range(2):
                if abort_ev.is_set():
                    return
                audio_url, use_proxy, tag = resolve_youtube_audio_url_fast(base_vid, force_refresh=(attempt == 1))
                LAST_LOG["wait_seconds"] = round(time.time() - t0, 1)
                if not audio_url:
                    LAST_LOG["status"] = "url_resolve_failed"
                    return

                LAST_LOG["source_used"] = tag
                LAST_LOG["status"] = "opening_stream"
                stdout_pipe, cleanup = stream_audio_pipeline(audio_url, use_proxy, base_vid, ch_start, ch_end, abort_ev)
                try:
                    first_chunk = stdout_pipe.read(2048)
                    if first_chunk:
                        LAST_LOG["real_audio_started"] = True
                        LAST_LOG["status"] = "streaming_audio"
                        LAST_LOG["wait_seconds"] = round(time.time() - t0, 1)
                        LAST_LOG["real_bytes_sent"] += len(first_chunk)
                        out_q.put(first_chunk)

                        while not abort_ev.is_set():
                            chunk = stdout_pipe.read(2048)
                            if not chunk:
                                LAST_LOG["status"] = "finished"
                                break
                            LAST_LOG["real_bytes_sent"] += len(chunk)
                            out_q.put(chunk)
                        return
                    else:
                        if not LAST_LOG["error"]:
                            LAST_LOG["error"] = f"[{tag}] empty audio stream"
                finally:
                    cleanup()

            LAST_LOG["status"] = "stream_failed"
        except Exception as e:
            LAST_LOG["status"] = "server_exception"
            LAST_LOG["error"] = f"{e} | {traceback.format_exc()[-250:]}"
        finally:
            out_q.put(None)

    threading.Thread(target=resolver_worker, daemon=True).start()

    def generate():
        keepalive_count = 0
        try:
            if VALID_SILENT_MP3:
                yield VALID_SILENT_MP3

            while True:
                try:
                    chunk = out_q.get(timeout=1.2)
                    if chunk is None:
                        break
                    yield chunk
                except queue.Empty:
                    if not LAST_LOG["real_audio_started"] and VALID_SILENT_MP3 and keepalive_count < 8:
                        keepalive_count += 1
                        yield VALID_SILENT_MP3
        finally:
            abort_ev.set()

    headers = {
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
        "icy-name": "Shiva Pure YouTube Audio"
    }
    return Response(stream_with_context(generate()), mimetype="audio/mpeg", headers=headers)


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    app.run(host="0.0.0.0", port=port, threaded=True)
