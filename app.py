import os
import sys
import re
import html
import base64
import hashlib
import uuid
import asyncio
import subprocess
import json
import threading
import time
import shutil
import urllib.request
import urllib.parse
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed
from flask import Flask, request, jsonify, Response, stream_with_context

try:
    import edge_tts
except ImportError:
    edge_tts = None

try:
    import yt_dlp
except ImportError:
    yt_dlp = None

app = Flask(__name__)

# Termux किंवा Linux सर्व्हरचा तात्पुरता फोल्डर आपोआप ओळखा
TMP_DIR = "/data/data/com.termux/files/usr/tmp" if os.path.isdir("/data/data/com.termux/files/usr/tmp") else "/tmp"
CACHE_FILE = os.path.join(TMP_DIR, "shiva_yt_only_cache.json")
COOKIE_FILE = os.path.join(TMP_DIR, "shiva_yt_cookies.txt")
PREBUF_DIR = os.path.join(TMP_DIR, "shiva_prebuf")
os.makedirs(PREBUF_DIR, exist_ok=True)

CACHE_LOCK = threading.Lock()
RESOLVE_LOCK = threading.Lock()
COOKIE_LOCK = threading.Lock()
PREBUF_LOCK = threading.Lock()
TTS_JOBS = {}
TTS_LOCK = threading.Lock()

PREBUF_STATE = {
    "target_id": "",
    "status": "idle",   # idle | building | ready | failed
    "proc": None,
    "cancel_ev": threading.Event(),
    "job_ts": 0.0,
    "log_active": False
}

_WRITTEN_COOKIE_HASH = ""
_MARATHI_DIGITS = str.maketrans("०१२३४५६७८९", "0123456789")
_AUTH_COOKIE_NAMES = {
    "LOGIN_INFO", "SAPISID", "SID", "HSID", "SSID", "APISID",
    "__Secure-1PSID", "__Secure-3PSID", "__Secure-1PAPISID", "__Secure-3PAPISID"
}


def _load_cache():
    try:
        if os.path.exists(CACHE_FILE):
            with open(CACHE_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    return (
                        data.get("meta", {}),
                        data.get("streams", {}),
                        data.get("queue", []),
                        data.get("full_items", []),
                        str(data.get("last_source_url", "") or ""),
                        int(data.get("last_batch_start", 1) or 1)
                    )
    except Exception as e:
        print("Cache load warning:", e)
    return {}, {}, [], [], "", 1


def _save_cache():
    try:
        with CACHE_LOCK:
            tmp_path = CACHE_FILE + ".tmp"
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(
                    {
                        "meta": META_CACHE,
                        "streams": STREAM_URL_CACHE,
                        "queue": LAST_QUEUE,
                        "full_items": LAST_FULL_ITEMS,
                        "last_source_url": LAST_SOURCE_URL,
                        "last_batch_start": LAST_BATCH_START
                    },
                    f,
                    ensure_ascii=False
                )
            os.replace(tmp_path, CACHE_FILE)
    except Exception as e:
        print("Cache save warning:", e)


META_CACHE, STREAM_URL_CACHE, LAST_QUEUE, LAST_FULL_ITEMS, LAST_SOURCE_URL, LAST_BATCH_START = _load_cache()


def detect_js_runtimes():
    deno_path = shutil.which("deno")
    if not deno_path:
        cand = os.path.join(os.path.dirname(sys.executable), "deno")
        if os.path.isfile(cand) and os.access(cand, os.X_OK):
            deno_path = cand
    if not deno_path:
        try:
            import deno as deno_pkg
            finder = getattr(deno_pkg, "find_deno_bin", None)
            if callable(finder):
                found = finder()
                if found and os.path.isfile(found):
                    deno_path = found
        except Exception:
            pass

    node_path = shutil.which("node")
    runtimes = {}
    if deno_path:
        runtimes["deno"] = {"path": deno_path}
    if node_path:
        runtimes["node"] = {"path": node_path}
    return runtimes, deno_path or "", node_path or ""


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
    has_auth = False

    for raw_ln in content.splitlines():
        ln = raw_ln.strip()
        if not ln:
            continue
        if ln.startswith("#") and not ln.startswith("#HttpOnly_"):
            continue
        if "\t" in ln:
            parts = ln.split("\t")
            if len(parts) >= 7:
                if parts[5] in _AUTH_COOKIE_NAMES:
                    has_auth = True
                out_lines.append("\t".join(parts[:6]) + "\t" + "\t".join(parts[6:]))
                valid_count += 1
                continue
        parts = ln.split()
        if len(parts) >= 7:
            if parts[5] in _AUTH_COOKIE_NAMES:
                has_auth = True
            out_lines.append("\t".join(parts[:6]) + "\t" + " ".join(parts[6:]))
            valid_count += 1

    return "\n".join(out_lines) + "\n", valid_count, has_auth


def ensure_cookie_file():
    global _WRITTEN_COOKIE_HASH
    raw_ck = os.environ.get("YT_COOKIES", "").strip()
    if not raw_ck:
        return ""
    with COOKIE_LOCK:
        try:
            clean_content, count, _ = _sanitize_netscape_cookies(raw_ck)
            if count == 0:
                return ""
            ck_hash = hashlib.sha256(clean_content.encode("utf-8")).hexdigest()
            if (not os.path.exists(COOKIE_FILE)) or (_WRITTEN_COOKIE_HASH != ck_hash):
                with open(COOKIE_FILE, "w", encoding="utf-8") as f:
                    f.write(clean_content)
                _WRITTEN_COOKIE_HASH = ck_hash
            return COOKIE_FILE
        except Exception as e:
            print("Cookie write warning:", e)
            return ""


LAST_LOG = {
    "vid": "",
    "song_title": "",
    "chapters_found": 0,
    "extracted_songs": [],
    "playlist_items_found": 0,
    "playlist_source": "",
    "last_source_url": LAST_SOURCE_URL,
    "total_songs_available": 0,
    "batch_start": LAST_BATCH_START,
    "cookies_configured": False,
    "cookie_lines_valid": 0,
    "has_auth_cookies": False,
    "status": "idle",
    "source_used": "",
    "pipeline_mode": "",
    "content_length": 0,
    "prefetched_next": "",
    "real_audio_started": False,
    "real_bytes_sent": 0,
    "resolve_sec": 0.0,
    "ffmpeg_sec": 0.0,
    "wait_seconds": 0.0,
    "error": ""
}


def build_keepalive_mp3():
    try:
        cmd = [
            "ffmpeg", "-loglevel", "error",
            "-f", "lavfi", "-i", "anullsrc=r=44100:cl=stereo",
            "-t", "0.4",
            "-ar", "44100", "-ac", "2", "-b:a", "64k",
            "-write_xing", "0", "-id3v2_version", "0",
            "-f", "mp3", "pipe:1"
        ]
        res = subprocess.run(cmd, capture_output=True, timeout=8)
        if res.returncode == 0 and len(res.stdout) > 500:
            return res.stdout
    except Exception as e:
        print("Keepalive MP3 gen warning:", e)
    return b""


KEEPALIVE_MP3 = build_keepalive_mp3()


def get_proxy():
    return os.environ.get("YT_PROXY", "").strip()


def get_proxy_scheme():
    p = get_proxy()
    if not p:
        return "none"
    if "://" in p:
        return p.split("://", 1)[0].lower()
    return "http"


def urlopen_yt(req, timeout=7.0, use_proxy=True):
    proxy = get_proxy() if use_proxy else ""
    if proxy:
        opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({"http": proxy, "https": proxy})
        )
        return opener.open(req, timeout=timeout)
    return urllib.request.urlopen(req, timeout=timeout)


# YouTube व YouTube Music (music.youtube.com) दोन्ही लिंक्स ओळखण्यासाठी अपडेट केलेले फंक्शन
def extract_youtube_ids(url):
    vid_match = re.search(
        r"(?:youtu\.be/|(?:music\.)?youtube(?:-nocookie)?\.com/(?:watch\?(?:.*&)?v=|shorts/|live/|embed/|v/))([A-Za-z0-9_-]{11})",
        url,
        flags=re.I
    )
    list_match = re.search(r"[?&]list=([A-Za-z0-9_-]+)", url, flags=re.I)
    vid = vid_match.group(1) if vid_match else ""
    plist = list_match.group(1) if list_match else ""
    return vid, plist


def normalize_yt_music_url(url):
    if not url:
        return ""
    return re.sub(r"https?://music\.youtube\.com", "https://www.youtube.com", url.strip(), flags=re.I)


def extract_spotify_playlist_id(url):
    m = re.search(r"open\.spotify\.com/(?:intl-[a-z]{2}/)?playlist/([A-Za-z0-9]+)", url or "", flags=re.I)
    return m.group(1) if m else ""


def parse_query_and_offset(raw_q, start_arg=""):
    start_num = 1
    clean_start = (start_arg or "").translate(_MARATHI_DIGITS).strip()
    if clean_start.isdigit():
        start_num = max(1, int(clean_start))

    q = (raw_q or "").strip()
    q_norm = q.translate(_MARATHI_DIGITS).strip()

    m_only = re.match(r"^[@#]\s*(\d+)$", q_norm)
    if m_only:
        return "", max(1, int(m_only.group(1))), True

    if q_norm.lower() in ("next 10", "next", "next batch", "पुढचे 10", "पुढचे", "पुढील 10", "पुढील गाणी"):
        next_start = (LAST_BATCH_START + 10) if (LAST_FULL_ITEMS or LAST_SOURCE_URL) else 1
        return "", max(1, next_start), True

    m_suffix = re.search(r"(?:\s*[@#]\s*(\d+))$", q_norm)
    if m_suffix:
        start_num = max(1, int(m_suffix.group(1)))
        m_orig_suf = re.search(r"(?:\s*[@#]\s*[\d०-९]+)$", q)
        if m_orig_suf:
            q = q[:m_orig_suf.start()].strip()
        else:
            q = q_norm[:m_suffix.start()].strip()

    return q, start_num, False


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


# --- OLED स्क्रीनवर स्वच्छ इंग्रजी अक्षरे दिसण्यासाठी देवनागरी ते रोमन रूपांतरण ---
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


# --- YouTube Chapters आणि मोठ्या व्हिडिओचे स्वयंचलित ४-मिनिटांचे भाग ---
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
            chapters[i]["end"] = chapters[i].get("start", 0) + 240
    return chapters


def _store_chapter_entries(vid, author, chapters):
    items = []
    for idx, ch in enumerate(chapters[:100]):
        ch_id = f"{vid}__ch__{idx}"
        ch_title = ch["title"]
        disp_title = devanagari_to_roman(ch_title) or ch_title
        META_CACHE[ch_id] = {
            "title": ch_title,
            "author": author,
            "base_vid": vid,
            "start": ch.get("start", 0),
            "end": ch.get("end", 240)
        }
        items.append({"id": ch_id, "title": disp_title})
    return items


def _make_virtual_parts(vid, title, author, total_duration, chunk_sec=240):
    base_title = (devanagari_to_roman(title) or title or f"YouTube {vid}").strip()
    if len(base_title) > 34:
        base_title = base_title[:34].strip()
    parts = []
    start = 0
    idx = 0
    while start < total_duration and idx < 80:
        end = min(start + chunk_sec, total_duration)
        if 0 < (total_duration - end) < 35:
            end = total_duration
        mm, ss = divmod(start, 60)
        part_title = f"Part {idx + 1} ({mm:02d}:{ss:02d}) {base_title}"
        parts.append({"title": part_title, "start": start, "end": end})
        start = end
        idx += 1
    return _store_chapter_entries(vid, author, parts), parts


# --- जलद समांतर मेटाडेटा व Chapters शोध ---
def _meta_task_watch_html(vid, use_proxy=False):
    title, author, chapters, duration, got_full = "", "", [], 0, False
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
        with urlopen_yt(req, timeout=6.0, use_proxy=use_proxy) as resp:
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
                            got_full = True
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

            if len(chapters) < 2:
                for d_txt in desc_texts:
                    parsed = _parse_timestamps_from_text(d_txt)
                    if len(parsed) > len(chapters):
                        chapters = parsed
                    if len(chapters) >= 2:
                        break
    except Exception as e:
        print(f"Watch HTML meta warning (proxy={use_proxy}):", e)
    return title, author, _finalize_chapters(chapters, duration), duration, got_full or (len(chapters) >= 2)


def _meta_task_innertube_player(vid, use_proxy=True):
    try:
        api_url = "https://www.youtube.com/youtubei/v1/player?prettyPrint=false"
        body = json.dumps({
            "context": {
                "client": {
                    "clientName": "WEB",
                    "clientVersion": "2.20250301.00.00",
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
        with urlopen_yt(req, timeout=7.0, use_proxy=use_proxy) as resp:
            data = json.loads(resp.read().decode("utf-8", errors="ignore"))
            vd = data.get("videoDetails") or {}
            t = html.unescape(vd.get("title") or "").strip()
            auth = html.unescape(vd.get("author") or "").strip()
            dur = int(vd.get("lengthSeconds") or 0)
            desc = vd.get("shortDescription") or ""
            ch = _finalize_chapters(_parse_timestamps_from_text(desc), dur) if desc else []
            got_full = bool(desc or ch or dur)
            return (t if not is_invalid_yt_title(t) else ""), auth, ch, dur, got_full
    except Exception as e:
        print(f"Innertube player meta warning (proxy={use_proxy}):", e)
        return "", "", [], 0, False


def _meta_task_innertube_next(vid, use_proxy=True):
    chapters, seen, desc_texts = [], set(), []
    try:
        api_url = "https://www.youtube.com/youtubei/v1/next?prettyPrint=false"
        body = json.dumps({
            "context": {
                "client": {
                    "clientName": "WEB",
                    "clientVersion": "2.20250301.00.00",
                    "hl": "en",
                    "gl": "IN"
                }
            },
            "videoId": vid
        }).encode("utf-8")
        req = urllib.request.Request(
            api_url,
            data=body,
            headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"}
        )
        with urlopen_yt(req, timeout=7.0, use_proxy=use_proxy) as resp:
            yt_data = json.loads(resp.read().decode("utf-8", errors="ignore"))
            _walk_yt_initial_data(yt_data, chapters, seen, desc_texts)
            if len(chapters) < 2:
                for d_txt in desc_texts:
                    parsed = _parse_timestamps_from_text(d_txt)
                    if len(parsed) > len(chapters):
                        chapters = parsed
                    if len(chapters) >= 2:
                        break
            return "", "", _finalize_chapters(chapters, 0), 0, bool(chapters or desc_texts)
    except Exception as e:
        print(f"Innertube next meta warning (proxy={use_proxy}):", e)
        return "", "", [], 0, False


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

    tasks = [
        (_meta_task_watch_html, (vid, False)),
        (_meta_task_innertube_player, (vid, True)),
    ]
    if need_chapters:
        tasks.append((_meta_task_innertube_next, (vid, False)))
        tasks.append((_meta_task_innertube_next, (vid, True)))

    got_full_meta = False
    executor = ThreadPoolExecutor(max_workers=len(tasks))
    futures = [executor.submit(fn, *args) for fn, args in tasks]
    try:
        for fut in as_completed(futures, timeout=7.5):
            try:
                t_res, a_res, ch_res, dur_res, full_res = fut.result()
                if t_res and not title:
                    title = t_res
                if a_res and not author:
                    author = a_res
                if dur_res and not duration:
                    duration = dur_res
                if len(ch_res) > len(chapters):
                    chapters = ch_res
                if full_res:
                    got_full_meta = True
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

    if not title:
        try:
            oembed_url = f"https://www.youtube.com/oembed?url=https://www.youtube.com/watch?v={urllib.parse.quote(vid)}&format=json"
            req = urllib.request.Request(oembed_url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=3.0) as resp:
                data = json.loads(resp.read().decode("utf-8", errors="ignore"))
                cand = html.unescape(data.get("title", "")).strip()
                if not is_invalid_yt_title(cand):
                    title = cand
                    author = html.unescape(data.get("author_name", "")).strip()
        except Exception:
            pass

    if title and not is_invalid_yt_title(title):
        META_CACHE[vid] = {
            "title": title,
            "author": author,
            "duration": duration,
            "chapters": chapters,
            "checked_full": got_full_meta or checked_full or (len(chapters) >= 2)
        }
        if len(chapters) >= 2:
            _store_chapter_entries(vid, author, chapters)
        _save_cache()

    return title, author


# --- YouTube / YouTube Music प्लेलिस्ट मधील १०० पर्यंत व्हिडिओ काढण्याचे मार्ग ---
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
                        dur_s = int(pvr.get("lengthSeconds") or 0)
                        out_list.append({"id": vid, "title": raw_t, "author": author, "duration": dur_s})
                return
        for val in node.values():
            _walk_playlist_videos(val, out_list, seen_ids)
    elif isinstance(node, list):
        for item in node:
            _walk_playlist_videos(item, out_list, seen_ids)


def fetch_playlist_items_from_innertube(plist_id, max_items=100):
    items = []
    try:
        api_url = "https://www.youtube.com/youtubei/v1/browse?prettyPrint=false"
        body = json.dumps({
            "context": {
                "client": {
                    "clientName": "WEB",
                    "clientVersion": "2.20250301.00.00",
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
        with urlopen_yt(req, timeout=7.0) as resp:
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
                    "duration": it.get("duration", 0),
                    "chapters": [],
                    "checked_full": True
                }
                items.append({"id": vid, "title": disp_t})
        if items:
            _save_cache()
    except Exception as e:
        print("Playlist Innertube warning:", e)
    return items


# --- Spotify प्लेलिस्ट लिंक वरून गाणी काढून YouTube सोर्सशी मॅप करणे ---
def fetch_spotify_tracks_from_link(sp_url, max_tracks=25):
    plist_id = extract_spotify_playlist_id(sp_url)
    if not plist_id:
        return []

    tracks = []
    seen = set()
    page_html = ""
    embed_url = f"https://open.spotify.com/embed/playlist/{plist_id}"
    req = urllib.request.Request(
        embed_url,
        headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
            "Accept-Language": "en-US,en;q=0.9"
        }
    )

    try:
        with urllib.request.urlopen(req, timeout=10.0) as resp:
            page_html = resp.read().decode("utf-8", errors="ignore")

        m_nd = re.search(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', page_html, flags=re.S)
        if m_nd:
            try:
                nd = json.loads(m_nd.group(1))

                def _walk_sp(node):
                    if len(tracks) >= max_tracks:
                        return
                    if isinstance(node, dict):
                        title = node.get("name") or node.get("title")
                        artists = node.get("artists")
                        if isinstance(title, str) and isinstance(artists, list) and len(artists) > 0:
                            a_names = ", ".join(
                                str(a.get("name", "")).strip()
                                for a in artists if isinstance(a, dict) and a.get("name")
                            )
                            q_str = f"{title.strip()} {a_names}".strip()
                            key = q_str.lower()
                            if len(title.strip()) >= 2 and key not in seen:
                                seen.add(key)
                                tracks.append(q_str)
                        for v in node.values():
                            _walk_sp(v)
                    elif isinstance(node, list):
                        for it in node:
                            _walk_sp(it)

                _walk_sp(nd)
            except Exception:
                pass

        if not tracks:
            for m_tr in re.finditer(r'"name"\s*:\s*"([^"]{2,100})".{0,250}?"artists"\s*:\s*\[\s*\{[^}]*"name"\s*:\s*"([^"]{1,80})"', page_html):
                t_raw = html.unescape(m_tr.group(1)).strip()
                a_raw = html.unescape(m_tr.group(2)).strip()
                q_str = f"{t_raw} {a_raw}".strip()
                key = q_str.lower()
                if key not in seen:
                    seen.add(key)
                    tracks.append(q_str)
                    if len(tracks) >= max_tracks:
                        break
    except Exception as e:
        print("Spotify embed fetch warning:", e)

    # Fallback 2: meta description / oEmbed मधून नाव काढणे
    if not tracks and page_html:
        m_desc = re.search(
            r'<meta[^>]+name=["\']description["\'][^>]+content=["\']([^"\']+)["\']',
            page_html,
            flags=re.I
        )
        if m_desc:
            desc_q = html.unescape(m_desc.group(1)).strip()
            for part in re.split(r'[·|•\n]+', desc_q):
                part = part.strip()
                if len(part) >= 3 and "spotify" not in part.lower() and part.lower() not in seen:
                    seen.add(part.lower())
                    tracks.append(part)
                    if len(tracks) >= max_tracks:
                        break

    if not tracks:
        try:
            oe_url = f"https://open.spotify.com/oembed?url=https://open.spotify.com/playlist/{plist_id}"
            with urllib.request.urlopen(oe_url, timeout=6.0) as oe_resp:
                oe_data = json.loads(oe_resp.read().decode("utf-8", errors="ignore"))
                oe_title = (oe_data.get("title") or "").strip()
                if oe_title:
                    tracks.append(oe_title)
        except Exception:
            pass

    return tracks


def _resolve_single_yt_query(q_str):
    if yt_dlp is None:
        return None
    try:
        opts = {
            "extract_flat": True,
            "quiet": True,
            "no_warnings": True,
            "retries": 0,
            "playlistend": 1,
        }
        if get_proxy():
            opts["proxy"] = get_proxy()
        with yt_dlp.YoutubeDL(opts) as ydl:
            data = ydl.extract_info(f"ytsearch1:{q_str}", download=False)
            entries = (data or {}).get("entries") or []
            for entry in entries:
                if not entry:
                    continue
                vid = (entry.get("id") or "").strip()
                title = (entry.get("title") or q_str).strip()
                author = entry.get("uploader", "") or entry.get("channel", "")
                dur_s = int(entry.get("duration") or 0)
                if vid and len(vid) == 11 and not is_invalid_yt_title(title):
                    disp_t = devanagari_to_roman(title) or title
                    META_CACHE[vid] = {"title": title, "author": author, "duration": dur_s, "chapters": []}
                    return {"id": vid, "title": disp_t}
    except Exception as e:
        print(f"Spotify->YT map warning ({q_str}):", e)
    return None


def _build_spotify_playlist_items(sp_url, start_num=1):
    sp_queries = fetch_spotify_tracks_from_link(sp_url, max_tracks=25)
    if not sp_queries:
        return []

    mapped = []
    with ThreadPoolExecutor(max_workers=4) as ex:
        futs = [ex.submit(_resolve_single_yt_query, s_q) for s_q in sp_queries[:15]]
        for fut in as_completed(futs, timeout=20.0):
            try:
                res = fut.result()
                if res:
                    mapped.append(res)
            except Exception:
                pass

    if not mapped:
        return []

    LAST_LOG["playlist_items_found"] = len(mapped)
    LAST_LOG["playlist_source"] = "spotify_link_yt_mapped"
    return _finalize_batch(mapped, start_num=start_num)


# --- १. ऑडिओ लिंक व yt-dlp मधून Chapters काढणे ---
def _merge_ydl_meta(vid, info):
    if not isinstance(info, dict):
        return
    cached = META_CACHE.get(vid, {})
    title = cached.get("title") or (info.get("title") or "").strip()
    author = cached.get("author") or (info.get("uploader") or info.get("channel") or "").strip()
    dur = cached.get("duration") or int(info.get("duration") or 0)
    chapters = cached.get("chapters") or []

    if len(chapters) < 2:
        raw_ch = info.get("chapters") or []
        parsed = []
        for ch in raw_ch:
            if not isinstance(ch, dict):
                continue
            t = _clean_chapter_song_title(str(ch.get("title") or "").strip())
            st = int(ch.get("start_time") or 0)
            en = int(ch.get("end_time") or 0)
            if t and len(t) >= 3:
                item = {"title": t, "start": st}
                if en > st:
                    item["end"] = en
                parsed.append(item)
        if len(parsed) < 2 and info.get("description"):
            parsed = _parse_timestamps_from_text(str(info.get("description") or ""))
        if len(parsed) >= 2:
            chapters = _finalize_chapters(parsed, dur)

    if title and not is_invalid_yt_title(title):
        META_CACHE[vid] = {
            "title": title,
            "author": author,
            "duration": dur,
            "chapters": chapters,
            "checked_full": True
        }
        if len(chapters) >= 2:
            _store_chapter_entries(vid, author, chapters)
        _save_cache()


def _pick_audio_from_ydl_info(info):
    if not isinstance(info, dict):
        return "", {}

    base_headers = info.get("http_headers") or {}
    fmts = info.get("formats") or []
    audio_only = []
    combined_with_audio = []

    for fmt in fmts:
        u = fmt.get("url") or ""
        if not u.startswith("http"):
            continue
        acodec = (fmt.get("acodec") or "none").lower()
        vcodec = (fmt.get("vcodec") or "none").lower()
        ext = (fmt.get("ext") or "").lower()
        if ext == "mhtml" or (acodec == "none" and vcodec == "none"):
            continue

        hdrs = fmt.get("http_headers") or base_headers
        tbr = fmt.get("abr") or fmt.get("tbr") or 9999

        if vcodec == "none" and acodec != "none":
            audio_only.append((tbr, u, hdrs))
        elif acodec != "none":
            combined_with_audio.append((tbr, u, hdrs))

    for pool in (audio_only, combined_with_audio):
        if pool:
            pool.sort(key=lambda x: x[0])
            for tbr, u, hdrs in pool:
                if tbr >= 48:
                    return u, hdrs
            return pool[0][1], pool[0][2]

    if isinstance(info.get("url"), str) and info["url"].startswith("http"):
        return info["url"], base_headers

    return "", {}


def _fetch_inprocess_ytdlp_audio(vid, skip_tags=None, update_last_log=True):
    if yt_dlp is None:
        return "", True, "", {}, "yt_dlp module missing", []

    skip_tags = skip_tags or set()
    video_url = f"https://www.youtube.com/watch?v={vid}"
    proxy = get_proxy()
    ck_path = ensure_cookie_file()
    js_runtimes, _, _ = detect_js_runtimes()

    attempts = []
    if proxy and ck_path:
        attempts.append(("proxy_cookies_default", proxy, ck_path, None))
        attempts.append(("proxy_cookies_tv_safari", proxy, ck_path, ["tv_samsung", "web_safari"]))
    elif ck_path:
        attempts.append(("direct_cookies_default", None, ck_path, None))
        attempts.append(("direct_cookies_tv_safari", None, ck_path, ["tv_samsung", "web_safari"]))
    elif proxy:
        attempts.append(("proxy_visionos", proxy, None, ["visionos"]))
        attempts.append(("proxy_default", proxy, None, None))
    else:
        attempts.append(("direct_android_mweb", None, None, ["android", "mweb"]))
        attempts.append(("direct_tv_safari", None, None, ["tv_samsung", "web_safari"]))
        attempts.append(("direct_visionos", None, None, ["visionos"]))
        attempts.append(("direct_default", None, None, None))

    errs = []
    attempt_logs = []

    for idx, (tag, prx, ck, clients) in enumerate(attempts):
        if tag in skip_tags:
            continue
        if idx > 0:
            time.sleep(0.3)
        if update_last_log:
            LAST_LOG["source_used"] = f"trying:{tag}"
        st_t0 = time.time()

        opts = {
            "format": "bestaudio[acodec^=mp4a]/bestaudio*/best*/best",
            "quiet": True,
            "no_warnings": True,
            "noplaylist": True,
            "nocheckcertificate": True,
            "socket_timeout": 8,
            "retries": 0,
            "extractor_retries": 0,
            "fragment_retries": 0,
            "file_access_retries": 0,
        }
        if clients:
            opts["extractor_args"] = {"youtube": {"player_client": clients}}
        if js_runtimes:
            opts["js_runtimes"] = js_runtimes
        if prx:
            opts["proxy"] = prx
        if ck:
            opts["cookiefile"] = ck

        try:
            with yt_dlp.YoutubeDL(opts) as ydl:
                info = ydl.extract_info(video_url, download=False)
                _merge_ydl_meta(vid, info)
                u, hdrs = _pick_audio_from_ydl_info(info)
                elapsed = round(time.time() - st_t0, 2)
                if u:
                    attempt_logs.append({"client": tag, "ok": True, "sec": elapsed})
                    return u, bool(prx), tag, hdrs, "", attempt_logs
                err_msg = "no audio formats returned"
                errs.append(f"[{tag}] {err_msg}")
                attempt_logs.append({"client": tag, "ok": False, "sec": elapsed, "error": err_msg})
        except Exception as e:
            elapsed = round(time.time() - st_t0, 2)
            err_msg = str(e).replace("\n", " ")[:180]
            errs.append(f"[{tag}] {err_msg}")
            attempt_logs.append({"client": tag, "ok": False, "sec": elapsed, "error": err_msg})

        if update_last_log:
            LAST_LOG["error"] = " | ".join(errs)

    return "", True, "", {}, " | ".join(errs), attempt_logs


def resolve_youtube_audio_url_fast(vid, force_refresh=False, skip_tags=None, update_last_log=True):
    now = time.time()
    skip_tags = skip_tags or set()
    if not force_refresh:
        cached = STREAM_URL_CACHE.get(vid)
        if cached and cached.get("url") and cached.get("tag") not in skip_tags and (now - cached.get("ts", 0) < 7200):
            return cached["url"], cached.get("use_proxy", True), cached.get("tag", "cache"), cached.get("headers", {}), True

    acquired = RESOLVE_LOCK.acquire(timeout=22.0)
    if not acquired:
        if update_last_log:
            LAST_LOG["error"] = "resolver busy timeout (22s)"
        return "", True, "", {}, False

    try:
        if not force_refresh:
            cached = STREAM_URL_CACHE.get(vid)
            if cached and cached.get("url") and cached.get("tag") not in skip_tags and (time.time() - cached.get("ts", 0) < 7200):
                return cached["url"], cached.get("use_proxy", True), cached.get("tag", "cache"), cached.get("headers", {}), True

        u, use_p, tag, hdrs, err, _ = _fetch_inprocess_ytdlp_audio(
            vid, skip_tags=skip_tags, update_last_log=update_last_log
        )
        if u:
            STREAM_URL_CACHE[vid] = {
                "url": u,
                "use_proxy": use_p,
                "tag": tag,
                "headers": {"User-Agent": hdrs.get("User-Agent", "")} if isinstance(hdrs, dict) else {},
                "ts": time.time()
            }
            _save_cache()
            return u, use_p, tag, hdrs, False

        if update_last_log:
            LAST_LOG["error"] = err
        return "", True, "", {}, False
    finally:
        RESOLVE_LOCK.release()


# --- २. अर्धवट फाईल रोखून सुरक्षित प्री-बफरिंग ---
def _prebuf_path(track_id):
    safe = re.sub(r"[^A-Za-z0-9_-]", "_", track_id)
    return os.path.join(PREBUF_DIR, f"pre_{safe}.mp3")


def _prebuf_part_path(track_id):
    return _prebuf_path(track_id) + ".part"


def _cleanup_prebuf_files(keep_ids):
    keep_paths = set()
    for k in keep_ids:
        if k:
            keep_paths.add(_prebuf_path(k))
            keep_paths.add(_prebuf_part_path(k))
    try:
        for fn in os.listdir(PREBUF_DIR):
            fp = os.path.join(PREBUF_DIR, fn)
            if fp not in keep_paths:
                try:
                    os.remove(fp)
                except Exception:
                    pass
    except Exception:
        pass


def _is_prebuf_active_locked(track_id):
    if PREBUF_STATE["target_id"] != track_id or PREBUF_STATE["status"] != "building":
        return False
    proc = PREBUF_STATE.get("proc")
    if proc is not None and proc.poll() is None:
        return True
    return (time.time() - PREBUF_STATE.get("job_ts", 0.0)) < 30.0


def _should_log_for(cancel_ev):
    return PREBUF_STATE["cancel_ev"] is cancel_ev and PREBUF_STATE["log_active"]


def _get_track_segment(raw_id):
    is_ch = "__ch__" in raw_id
    base_vid = raw_id.split("__ch__")[0] if is_ch else raw_id
    if not is_ch:
        dur = META_CACHE.get(base_vid, {}).get("duration", 0)
        return base_vid, 0, dur
    cached = META_CACHE.get(raw_id)
    if cached:
        return base_vid, cached.get("start", 0), cached.get("end", 0)
    try:
        ch_idx = int(raw_id.split("__ch__")[1])
        ch_list = META_CACHE.get(base_vid, {}).get("chapters", [])
        if 0 <= ch_idx < len(ch_list):
            return base_vid, ch_list[ch_idx].get("start", 0), ch_list[ch_idx].get("end", 0)
    except Exception:
        pass
    return base_vid, 0, 0


def _min_valid_mp3_bytes(seg_dur):
    if seg_dur > 25:
        return max(16384, int(min(seg_dur, 1800) * 6000))
    return 12288


def _is_complete_disk_mp3(track_id):
    final_mp3 = _prebuf_path(track_id)
    if not os.path.isfile(final_mp3):
        return False
    _, ch_start, ch_end = _get_track_segment(track_id)
    seg_dur = (ch_end - ch_start) if (ch_end > ch_start) else 0
    min_b = _min_valid_mp3_bytes(seg_dur)
    sz = os.path.getsize(final_mp3)
    if sz >= min_b:
        return True
    try:
        os.remove(final_mp3)
    except Exception:
        pass
    return False


def _run_prebuf_download(track_id, cancel_ev):
    final_mp3 = _prebuf_path(track_id)
    part_mp3 = _prebuf_part_path(track_id)
    for p in (final_mp3, part_mp3):
        try:
            if os.path.exists(p):
                os.remove(p)
        except Exception:
            pass

    base_vid, ch_start, ch_end = _get_track_segment(track_id)
    seg_dur = (ch_end - ch_start) if (ch_end > ch_start) else 0
    failed_tags = set()

    for attempt in range(3):
        if cancel_ev.is_set():
            return False
        force_ref = (attempt > 0)

        res_t0 = time.time()
        audio_url, use_proxy, tag, hdrs, _ = resolve_youtube_audio_url_fast(
            base_vid, force_refresh=force_ref, skip_tags=failed_tags, update_last_log=_should_log_for(cancel_ev)
        )
        if _should_log_for(cancel_ev):
            LAST_LOG["resolve_sec"] = round(time.time() - res_t0, 2)
            if tag:
                LAST_LOG["source_used"] = tag

        if not audio_url or cancel_ev.is_set():
            with PREBUF_LOCK:
                if PREBUF_STATE["cancel_ev"] is cancel_ev:
                    PREBUF_STATE["status"] = "failed"
            return False

        _, ch_start, ch_end = _get_track_segment(track_id)
        seg_dur = (ch_end - ch_start) if (ch_end > ch_start) else 0
        min_bytes = _min_valid_mp3_bytes(seg_dur)

        proxy = get_proxy() if use_proxy else ""
        if proxy and not proxy.startswith("http://"):
            with PREBUF_LOCK:
                if PREBUF_STATE["cancel_ev"] is cancel_ev:
                    PREBUF_STATE["status"] = "idle"
            return False

        is_hls = ("m3u8" in audio_url.lower()) or ("manifest" in audio_url.lower())
        ua = (hdrs or {}).get("User-Agent") or "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        cmd = []
        if shutil.which("nice"):
            cmd.extend(["nice", "-n", "10"])
        cmd.extend([
            "ffmpeg", "-y", "-loglevel", "error",
            "-probesize", "32768",
            "-analyzeduration", "500000",
            "-rw_timeout", "15000000",
            "-user_agent", ua,
        ])
        if not is_hls:
            cmd.extend([
                "-reconnect", "1",
                "-reconnect_streamed", "1",
                "-reconnect_on_network_error", "1",
                "-reconnect_on_http_error", "4xx,5xx",
                "-reconnect_delay_max", "5",
            ])
        if proxy.startswith("http://"):
            cmd.extend(["-http_proxy", proxy])
        if ch_start > 0:
            cmd.extend(["-ss", str(ch_start)])
        cmd.extend(["-vn", "-sn", "-dn", "-i", audio_url])
        if seg_dur > 0:
            cmd.extend(["-t", str(seg_dur)])
        cmd.extend([
            "-vn", "-sn", "-dn",
            "-threads", "1",
            "-ar", "44100", "-ac", "2", "-b:a", "64k",
            "-write_xing", "0", "-id3v2_version", "0",
            "-flush_packets", "1",
            "-f", "mp3", part_mp3
        ])

        ff_t0 = time.time()
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        with PREBUF_LOCK:
            if cancel_ev.is_set() or PREBUF_STATE["cancel_ev"] is cancel_ev:
                proc.kill()
                return False
            PREBUF_STATE["proc"] = proc

        stalled = False
        first_byte_logged = False
        while not cancel_ev.is_set():
            if proc.poll() is not None:
                break
            cur_sz = os.path.getsize(part_mp3) if os.path.isfile(part_mp3) else 0
            elapsed_ff = time.time() - ff_t0
            if not first_byte_logged and cur_sz >= 12288:
                first_byte_logged = True
                if _should_log_for(cancel_ev):
                    LAST_LOG["ffmpeg_sec"] = round(elapsed_ff, 2)
            if cur_sz == 0 and elapsed_ff > 14.0:
                stalled = True
                try:
                    proc.kill()
                except Exception:
                    pass
                break
            if elapsed_ff > 900.0:
                try:
                    proc.kill()
                except Exception:
                    pass
                break
            time.sleep(0.2)

        err_txt = ""
        try:
            if proc.stderr:
                err_txt = proc.stderr.read().decode("utf-8", errors="ignore").strip()[:160]
        except Exception:
            pass

        with PREBUF_LOCK:
            if PREBUF_STATE["cancel_ev"] is cancel_ev:
                PREBUF_STATE["proc"] = None

        got_size = os.path.getsize(part_mp3) if os.path.isfile(part_mp3) else 0
        rc = proc.returncode
        is_complete = (
            not cancel_ev.is_set()
            and got_size >= min_bytes
            and (rc == 0 or (seg_dur > 0 and got_size >= int(seg_dur * 7200)))
        )

        if is_complete:
            try:
                os.replace(part_mp3, final_mp3)
                if _should_log_for(cancel_ev) and not first_byte_logged:
                    LAST_LOG["ffmpeg_sec"] = round(time.time() - ff_t0, 2)
                with PREBUF_LOCK:
                    if PREBUF_STATE["cancel_ev"] is cancel_ev:
                        PREBUF_STATE["status"] = "ready"
                return True
            except Exception:
                pass

        if _should_log_for(cancel_ev):
            if stalled:
                LAST_LOG["error"] = f"ffmpeg stalled on {tag} (0 bytes in 14s)"
            elif got_size < min_bytes:
                LAST_LOG["error"] = f"truncated on {tag} ({got_size}B < {min_bytes}B, rc={rc}) {err_txt}".strip()
            elif err_txt:
                LAST_LOG["error"] = f"ffmpeg ({tag}): {err_txt}"

        if tag:
            failed_tags.add(tag)
        STREAM_URL_CACHE.pop(base_vid, None)
        try:
            if os.path.exists(part_mp3):
                os.remove(part_mp3)
        except Exception:
            pass

        with PREBUF_LOCK:
            if PREBUF_STATE["cancel_ev"] is cancel_ev:
                PREBUF_STATE["status"] = "failed"

    return False


def _start_prebuf_worker(track_id, keep_ids=None, update_last_log=False):
    if not track_id:
        return False
    if _is_complete_disk_mp3(track_id):
        return True

    with PREBUF_LOCK:
        if _is_prebuf_active_locked(track_id):
            if update_last_log:
                PREBUF_STATE["log_active"] = True
            return True

        PREBUF_STATE["cancel_ev"].set()
        old_proc = PREBUF_STATE.get("proc")
        if old_proc:
            try:
                old_proc.kill()
                old_proc.wait(timeout=1)
            except Exception:
                pass

        cancel_ev = threading.Event()
        PREBUF_STATE["target_id"] = track_id
        PREBUF_STATE["status"] = "building"
        PREBUF_STATE["proc"] = None
        PREBUF_STATE["cancel_ev"] = cancel_ev
        PREBUF_STATE["job_ts"] = time.time()
        PREBUF_STATE["log_active"] = bool(update_last_log)
        _cleanup_prebuf_files(keep_ids or {track_id})

    def _worker():
        try:
            _run_prebuf_download(track_id, cancel_ev)
        except Exception as e:
            print("Prebuf worker warning:", e)
            with PREBUF_LOCK:
                if PREBUF_STATE["cancel_ev"] is cancel_ev:
                    PREBUF_STATE["status"] = "failed"

    threading.Thread(target=_worker, daemon=True).start()
    return True


def _schedule_prebuffer_next(current_id):
    def _worker():
        time.sleep(2.0)
        for _ in range(1200):
            with PREBUF_LOCK:
                same_active = _is_prebuf_active_locked(current_id)
            if not same_active:
                break
            time.sleep(0.5)

        time.sleep(5.0)

        try:
            if LAST_LOG.get("vid") != current_id:
                return
            if current_id not in LAST_QUEUE:
                return
            idx = LAST_QUEUE.index(current_id)
            if idx + 1 >= len(LAST_QUEUE):
                LAST_LOG["prefetched_next"] = "end_of_queue"
                return
            next_id = LAST_QUEUE[idx + 1]
            LAST_LOG["prefetched_next"] = f"building:{next_id}"
            _start_prebuf_worker(next_id, keep_ids={current_id, next_id}, update_last_log=False)
            for _ in range(1200):
                with PREBUF_LOCK:
                    busy = _is_prebuf_active_locked(next_id)
                if not busy:
                    break
                time.sleep(0.5)
            ok = _is_complete_disk_mp3(next_id)
            LAST_LOG["prefetched_next"] = f"ready_mp3:{next_id}" if ok else f"failed:{next_id}"
        except Exception as e:
            print("Prebuffer worker warning:", e)

    threading.Thread(target=_worker, daemon=True).start()


# --- वेब रूट्स ---
@app.route("/")
def home():
    _, ck_count, has_auth = _sanitize_netscape_cookies(os.environ.get("YT_COOKIES", ""))
    _, deno_p, node_p = detect_js_runtimes()
    ydl_ver = getattr(getattr(yt_dlp, "version", None), "__version__", "missing") if yt_dlp else "missing"
    return jsonify({
        "status": "running",
        "service": "Shiva YouTube, YouTube Music, Spotify Playlist & Streaming TTS Bridge",
        "mode": "youtube_ytm_spotify_bridge_v12_3",
        "tmp_dir": TMP_DIR,
        "yt_dlp_version": ydl_ver,
        "deno_path": deno_p,
        "node_path": node_p,
        "tts_ready": edge_tts is not None,
        "tts_voice": "mr-IN-ManoharNeural",
        "proxy_configured": bool(get_proxy()),
        "proxy_scheme": get_proxy_scheme(),
        "cookies_configured": ck_count > 0,
        "cookie_lines_valid": ck_count,
        "has_auth_cookies": has_auth,
        "cached_tracks": len(META_CACHE),
        "cached_streams": len(STREAM_URL_CACHE),
        "last_source_url": LAST_SOURCE_URL,
        "last_batch_start": LAST_BATCH_START,
        "queue_size": len(LAST_QUEUE),
        "full_queue_size": len(LAST_FULL_ITEMS),
        "prebuf_target": PREBUF_STATE["target_id"],
        "prebuf_status": PREBUF_STATE["status"]
    })


@app.route("/sp_playlist")
def sp_playlist():
    raw_q = request.args.get("q", "").strip()
    start_arg = request.args.get("start", "").strip()
    if not raw_q:
        return jsonify([])

    q, start_num, _ = parse_query_and_offset(raw_q, start_arg)
    _remember_source_url(q)
    return jsonify(_build_spotify_playlist_items(q, start_num=start_num))


@app.route("/yt_test")
def yt_test():
    vid = request.args.get("v", "Jd70KwvL0Po").strip()
    if "http" in vid:
        parsed_v, _ = extract_youtube_ids(vid)
        if parsed_v:
            vid = parsed_v
    t0 = time.time()
    _, ck_count, has_auth = _sanitize_netscape_cookies(os.environ.get("YT_COOKIES", ""))
    _, deno_p, node_p = detect_js_runtimes()
    ydl_ver = getattr(getattr(yt_dlp, "version", None), "__version__", "missing") if yt_dlp else "missing"

    fetch_video_meta(vid, need_chapters=True)
    u, use_p, tag, hdrs, err, attempt_logs = _fetch_inprocess_ytdlp_audio(vid, update_last_log=False)
    if u:
        STREAM_URL_CACHE[vid] = {
            "url": u,
            "use_proxy": use_p,
            "tag": tag,
            "headers": {"User-Agent": hdrs.get("User-Agent", "")} if isinstance(hdrs, dict) else {},
            "ts": time.time()
        }
        _save_cache()

    chapters = META_CACHE.get(vid, {}).get("chapters", [])
    return jsonify({
        "vid": vid,
        "yt_dlp_version": ydl_ver,
        "deno_path": deno_p,
        "node_path": node_p,
        "proxy_configured": bool(get_proxy()),
        "proxy_scheme": get_proxy_scheme(),
        "cookie_lines_valid": ck_count,
        "has_auth_cookies": has_auth,
        "duration_sec": META_CACHE.get(vid, {}).get("duration", 0),
        "chapters_found": len(chapters),
        "extracted_songs": [c["title"] for c in chapters[:25]],
        "audio_url_found": bool(u),
        "winner_client": tag,
        "used_proxy": use_p,
        "is_hls": ("m3u8" in u.lower() or "manifest" in u.lower()) if u else False,
        "elapsed_sec": round(time.time() - t0, 2),
        "attempts": attempt_logs,
        "error": err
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
    LAST_LOG["last_source_url"] = LAST_SOURCE_URL
    LAST_LOG["batch_start"] = LAST_BATCH_START
    return jsonify(LAST_LOG)


def _remember_source_url(url):
    global LAST_SOURCE_URL
    if url:
        LAST_SOURCE_URL = url.strip()
        LAST_LOG["last_source_url"] = LAST_SOURCE_URL


def _finalize_batch(full_items, start_num=1, save_full=True):
    global LAST_BATCH_START
    if not full_items:
        return []
    if save_full:
        LAST_FULL_ITEMS[:] = full_items
    total = len(full_items)
    LAST_LOG["total_songs_available"] = total

    offset = max(0, start_num - 1)
    if offset >= total:
        offset = max(0, total - 10)

    LAST_BATCH_START = offset + 1
    LAST_LOG["batch_start"] = LAST_BATCH_START

    sliced = []
    for idx, it in enumerate(full_items[offset:], start=offset + 1):
        title_txt = it["title"]
        if offset > 0 and not title_txt.startswith(f"{idx}."):
            title_txt = f"{idx}. {title_txt}"
        sliced.append({"id": it["id"], "title": title_txt})

    LAST_QUEUE[:] = [it["id"] for it in sliced]
    _save_cache()
    _start_prebuf_worker(sliced[0]["id"], keep_ids={sliced[0]["id"]}, update_last_log=False)
    return sliced


def build_single_video_items(vid, start_num=1):
    title, author = fetch_video_meta(vid, need_chapters=True)
    chapters = META_CACHE.get(vid, {}).get("chapters", [])
    duration = META_CACHE.get(vid, {}).get("duration", 0)

    if (len(chapters) < 2 or duration == 0) and yt_dlp is not None:
        resolve_youtube_audio_url_fast(vid, force_refresh=False, update_last_log=False)
        chapters = META_CACHE.get(vid, {}).get("chapters", [])
        title = META_CACHE.get(vid, {}).get("title", "") or title
        author = META_CACHE.get(vid, {}).get("author", "") or author
        duration = META_CACHE.get(vid, {}).get("duration", 0) or duration

    LAST_LOG["playlist_items_found"] = 0
    LAST_LOG["playlist_source"] = ""

    if len(chapters) >= 2:
        LAST_LOG["chapters_found"] = len(chapters)
        LAST_LOG["extracted_songs"] = [c["title"] for c in chapters[:25]]
        items = _store_chapter_entries(vid, author, chapters)
        return _finalize_batch(items, start_num=start_num)

    if duration > 360:
        items, v_parts = _make_virtual_parts(vid, title, author, duration, chunk_sec=240)
        META_CACHE.setdefault(vid, {})["chapters"] = v_parts
        _save_cache()
        LAST_LOG["chapters_found"] = len(v_parts)
        LAST_LOG["extracted_songs"] = [c["title"] for c in v_parts[:25]]
        return _finalize_batch(items, start_num=start_num)

    LAST_LOG["chapters_found"] = len(chapters)
    LAST_LOG["extracted_songs"] = [c["title"] for c in chapters[:25]]
    final_title = title if not is_invalid_yt_title(title) else f"YouTube ({vid})"
    disp_title = devanagari_to_roman(final_title) or final_title
    META_CACHE[vid] = {
        "title": final_title,
        "author": author,
        "duration": duration,
        "chapters": chapters,
        "checked_full": META_CACHE.get(vid, {}).get("checked_full", False)
    }
    items = [{"id": vid, "title": disp_title}]
    return _finalize_batch(items, start_num=1)


def _search_url_internal(q, start_num=1):
    _remember_source_url(q)

    if "open.spotify.com/playlist/" in q.lower():
        return _build_spotify_playlist_items(q, start_num=start_num)

    norm_q = normalize_yt_music_url(q)
    vid_from_url, plist_from_url = extract_youtube_ids(norm_q)

    if vid_from_url and not plist_from_url:
        return build_single_video_items(vid_from_url, start_num=start_num)

    if plist_from_url:
        it_items = fetch_playlist_items_from_innertube(plist_from_url, max_items=100)
        if it_items and (start_num <= len(it_items) or yt_dlp is None):
            LAST_LOG["playlist_items_found"] = len(it_items)
            LAST_LOG["playlist_source"] = "youtube_music_innertube" if "music.youtube.com" in q.lower() else "youtube_innertube"
            return _finalize_batch(it_items, start_num=start_num)

    max_items = 100
    target = (
        f"https://www.youtube.com/playlist?list={plist_from_url}"
        if plist_from_url
        else norm_q
    )

    if yt_dlp is not None:
        try:
            opts = {
                "extract_flat": True,
                "quiet": True,
                "no_warnings": True,
                "retries": 0,
                "playlistend": max_items,
            }
            if get_proxy():
                opts["proxy"] = get_proxy()
            with yt_dlp.YoutubeDL(opts) as ydl:
                data = ydl.extract_info(target, download=False)
                items = []
                entries = (data or {}).get("entries") or []
                for entry in entries:
                    if not entry:
                        continue
                    vid = (entry.get("id") or "").strip()
                    title = (entry.get("title") or "YouTube Audio").strip()
                    author = entry.get("uploader", "") or entry.get("channel", "")
                    dur_s = int(entry.get("duration") or 0)
                    if vid and len(vid) == 11 and not is_invalid_yt_title(title):
                        disp_t = devanagari_to_roman(title) or title
                        META_CACHE[vid] = {"title": title, "author": author, "duration": dur_s, "chapters": []}
                        items.append({"id": vid, "title": disp_t})
                if items:
                    LAST_LOG["playlist_items_found"] = len(items)
                    LAST_LOG["playlist_source"] = "ydl_inprocess_flat"
                    return _finalize_batch(items[:max_items], start_num=start_num)
        except Exception as e:
            print("Inprocess URL search warning:", e)

    if plist_from_url:
        rss_items = fetch_playlist_items_from_rss(plist_from_url, max_items=25)
        if rss_items:
            LAST_LOG["playlist_items_found"] = len(rss_items)
            LAST_LOG["playlist_source"] = "youtube_rss"
            return _finalize_batch(rss_items, start_num=start_num)

    if vid_from_url:
        return build_single_video_items(vid_from_url, start_num=start_num)
    return []


@app.route("/yt_search")
def yt_search():
    global LAST_SOURCE_URL, LAST_BATCH_START
    raw_q = request.args.get("q", "").strip()
    start_arg = request.args.get("start", "").strip()
    if not raw_q:
        return jsonify([])

    q, start_num, use_last_only = parse_query_and_offset(raw_q, start_arg)

    if use_last_only:
        if not LAST_FULL_ITEMS:
            m_disk, s_disk, q_disk, f_disk, url_disk, bs_disk = _load_cache()
            META_CACHE.update(m_disk)
            STREAM_URL_CACHE.update(s_disk)
            if q_disk and not LAST_QUEUE:
                LAST_QUEUE[:] = q_disk
            if f_disk:
                LAST_FULL_ITEMS[:] = f_disk
            if url_disk and not LAST_SOURCE_URL:
                LAST_SOURCE_URL = url_disk
            if bs_disk and LAST_BATCH_START == 1:
                LAST_BATCH_START = bs_disk
        if LAST_FULL_ITEMS:
            return jsonify(_finalize_batch(list(LAST_FULL_ITEMS), start_num=start_num, save_full=False))
        if LAST_SOURCE_URL:
            return jsonify(_search_url_internal(LAST_SOURCE_URL, start_num=start_num))
        return jsonify([])

    q_lower = q.lower()
    is_url = q_lower.startswith("http://") or q_lower.startswith("https://")
    if is_url:
        return jsonify(_search_url_internal(q, start_num=start_num))

    max_items = max(15, start_num + 10)
    target = f"ytsearch{min(30, max_items)}:{q}"

    if yt_dlp is not None:
        try:
            opts = {
                "extract_flat": True,
                "quiet": True,
                "no_warnings": True,
                "retries": 0,
                "playlistend": max_items,
            }
            if get_proxy():
                opts["proxy"] = get_proxy()
            with yt_dlp.YoutubeDL(opts) as ydl:
                data = ydl.extract_info(target, download=False)
                items = []
                entries = (data or {}).get("entries") or []
                for entry in entries:
                    if not entry:
                        continue
                    vid = (entry.get("id") or "").strip()
                    title = (entry.get("title") or "YouTube Audio").strip()
                    author = entry.get("uploader", "") or entry.get("channel", "")
                    dur_s = int(entry.get("duration") or 0)
                    if vid and len(vid) == 11 and not is_invalid_yt_title(title):
                        disp_t = devanagari_to_roman(title) or title
                        META_CACHE[vid] = {"title": title, "author": author, "duration": dur_s, "chapters": []}
                        items.append({"id": vid, "title": disp_t})
                if items:
                    LAST_LOG["playlist_items_found"] = len(items)
                    LAST_LOG["playlist_source"] = "ydl_inprocess_flat"
                    return jsonify(_finalize_batch(items[:max_items], start_num=start_num))
        except Exception as e:
            print("Inprocess search warning:", e)

    return jsonify([])


@app.route("/yt_stream")
def yt_stream():
    global LAST_SOURCE_URL, LAST_BATCH_START
    raw_id = request.args.get("id", "").strip()
    if not raw_id:
        return "Missing video ID", 400

    t0 = time.time()
    is_chapter = "__ch__" in raw_id
    base_vid = raw_id.split("__ch__")[0] if is_chapter else raw_id
    raw_title = ""

    if is_chapter:
        if raw_id not in META_CACHE:
            m_disk, s_disk, q_disk, f_disk, url_disk, bs_disk = _load_cache()
            META_CACHE.update(m_disk)
            STREAM_URL_CACHE.update(s_disk)
            if q_disk and not LAST_QUEUE:
                LAST_QUEUE[:] = q_disk
            if f_disk and not LAST_FULL_ITEMS:
                LAST_FULL_ITEMS[:] = f_disk
            if url_disk and not LAST_SOURCE_URL:
                LAST_SOURCE_URL = url_disk
            if bs_disk and LAST_BATCH_START == 1:
                LAST_BATCH_START = bs_disk
        if raw_id not in META_CACHE:
            fetch_video_meta(base_vid, need_chapters=True)

        cached = META_CACHE.get(raw_id)
        if cached:
            raw_title = cached.get("title", "")
        else:
            try:
                ch_idx = int(raw_id.split("__ch__")[1])
                ch_list = META_CACHE.get(base_vid, {}).get("chapters", [])
                if 0 <= ch_idx < len(ch_list):
                    raw_title = ch_list[ch_idx].get("title", "")
            except Exception:
                pass
    else:
        if raw_id not in META_CACHE:
            m_disk, s_disk, q_disk, f_disk, url_disk, bs_disk = _load_cache()
            META_CACHE.update(m_disk)
            STREAM_URL_CACHE.update(s_disk)
            if q_disk and not LAST_QUEUE:
                LAST_QUEUE[:] = q_disk
            if f_disk and not LAST_FULL_ITEMS:
                LAST_FULL_ITEMS[:] = f_disk
            if url_disk and not LAST_SOURCE_URL:
                LAST_SOURCE_URL = url_disk
            if bs_disk and LAST_BATCH_START == 1:
                LAST_BATCH_START = bs_disk
        raw_title, _ = fetch_video_meta(base_vid, need_chapters=False)

    _, ck_count, has_auth = _sanitize_netscape_cookies(os.environ.get("YT_COOKIES", ""))

    LAST_LOG.update({
        "vid": raw_id,
        "song_title": raw_title,
        "cookies_configured": ck_count > 0,
        "cookie_lines_valid": ck_count,
        "has_auth_cookies": has_auth,
        "status": "preparing_track",
        "source_used": "",
        "pipeline_mode": "",
        "content_length": 0,
        "prefetched_next": "",
        "real_audio_started": False,
        "real_bytes_sent": 0,
        "resolve_sec": 0.0,
        "ffmpeg_sec": 0.0,
        "wait_seconds": 0.0,
        "error": ""
    })

    final_mp3 = _prebuf_path(raw_id)
    part_mp3 = _prebuf_part_path(raw_id)

    has_complete_disk = _is_complete_disk_mp3(raw_id)
    if not has_complete_disk:
        _start_prebuf_worker(raw_id, keep_ids={raw_id}, update_last_log=True)

    _, ch_start, ch_end = _get_track_segment(raw_id)
    seg_dur = (ch_end - ch_start) if (ch_end > ch_start) else 0
    if has_complete_disk:
        exact_len = os.path.getsize(final_mp3)
        pipe_mode = "disk_exact_mp3"
    elif 0 < seg_dur <= 1200:
        exact_len = int(seg_dur * 8000) + 24000
        pipe_mode = "cbr_exact_length_mp3"
    else:
        exact_len = 0
        pipe_mode = "paced_stream_mp3"

    LAST_LOG["content_length"] = exact_len
    LAST_LOG["pipeline_mode"] = pipe_mode

    def _silent_pad(n_bytes):
        if n_bytes <= 0:
            return b""
        if KEEPALIVE_MP3:
            reps = (n_bytes // len(KEEPALIVE_MP3)) + 1
            return (KEEPALIVE_MP3 * reps)[:n_bytes]
        return b"\x00" * n_bytes

    def generate():
        sent_total = 0
        try:
            wait_start = time.time()
            while time.time() - wait_start < 24.0:
                if _is_complete_disk_mp3(raw_id):
                    break
                if os.path.isfile(part_mp3) and os.path.getsize(part_mp3) >= 4096:
                    break
                with PREBUF_LOCK:
                    if PREBUF_STATE["target_id"] == raw_id and PREBUF_STATE["status"] == "failed":
                        break
                if KEEPALIVE_MP3:
                    ka = KEEPALIVE_MP3
                    if exact_len > 0 and sent_total + len(ka) > exact_len:
                        ka = ka[:max(0, exact_len - sent_total)]
                    if ka:
                        sent_total += len(ka)
                        LAST_LOG["real_bytes_sent"] = sent_total
                        yield ka
                LAST_LOG["wait_seconds"] = round(time.time() - t0, 1)
                time.sleep(0.35)

            cur_path = final_mp3 if _is_complete_disk_mp3(raw_id) else part_mp3
            if not (os.path.isfile(cur_path) and os.path.getsize(cur_path) >= 4096):
                LAST_LOG["status"] = "stream_failed"
                return

            LAST_LOG.update({
                "source_used": LAST_LOG.get("source_used") or "local_disk",
                "real_audio_started": True,
                "status": "streaming_audio",
                "wait_seconds": round(time.time() - t0, 1)
            })
            _schedule_prebuffer_next(raw_id)

            file_pos = 0
            empty_waits = 0
            f = open(cur_path, "rb")
            try:
                while True:
                    if exact_len > 0 and sent_total >= exact_len:
                        break
                    max_read = 4096 if exact_len == 0 else min(4096, exact_len - sent_total)
                    chunk = f.read(max_read)
                    if chunk:
                        empty_waits = 0
                        file_pos += len(chunk)
                        sent_total += len(chunk)
                        LAST_LOG["real_bytes_sent"] = sent_total
                        yield chunk
                        if sent_total > 24576:
                            time.sleep(0.08)
                    else:
                        if os.path.isfile(final_mp3) and cur_path != final_mp3:
                            f.close()
                            cur_path = final_mp3
                            f = open(cur_path, "rb")
                            f.seek(file_pos)
                            continue
                        if cur_path == part_mp3 and os.path.isfile(part_mp3):
                            try:
                                if os.stat(part_mp3).st_ino != os.fstat(f.fileno()).st_ino and os.path.getsize(part_mp3) > file_pos:
                                    f.close()
                                    f = open(part_mp3, "rb")
                                    f.seek(file_pos)
                                    continue
                            except Exception:
                                pass
                        with PREBUF_LOCK:
                            still_writing = _is_prebuf_active_locked(raw_id)
                        if still_writing and empty_waits < 240:
                            empty_waits += 1
                            time.sleep(0.25)
                            continue
                        break
            finally:
                f.close()

            if exact_len > 0 and sent_total < exact_len:
                rem = exact_len - sent_total
                while rem > 0:
                    step = min(4096, rem)
                    sent_total += step
                    LAST_LOG["real_bytes_sent"] = sent_total
                    yield _silent_pad(step)
                    rem -= step

            LAST_LOG["status"] = "finished"
        except Exception as e:
            LAST_LOG["error"] = f"Stream read error: {str(e)[:150]}"

    headers = {
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
        "Connection": "close",
        "X-Audio-Type": "track"
    }
    if exact_len > 0:
        headers["Content-Length"] = str(exact_len)

    return Response(stream_with_context(generate()), mimetype="audio/mpeg", headers=headers)


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    app.run(host="0.0.0.0", port=port, threaded=True)
