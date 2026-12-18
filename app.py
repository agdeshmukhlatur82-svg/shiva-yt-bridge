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


def is_yt_music_url(url):
    return bool(re.search(r"https?://music\.youtube\.com/", (url or "").strip(), flags=re.I))


def normalize_yt_music_url(url):
    return re.sub(r"https?://music\.youtube\.com", "https://www.youtube.com", (url or "").strip(), flags=re.I)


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
        "before you continue", "sign in", "consent",
        "video unavailable", "private video", "members-only", "deleted video"
    ]
    if t in ("youtube", "- youtube"):
        return True
    for bp in bad_phrases:
        if bp in t and len(t) < 50:
            return True
    if re.match(r"^youtube\s*\([a-z0-9_-]{11}\)$", t):
        return True
    return False


# --- OLED वर स्वच्छ रोमन अक्षरे ---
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
    converted = [_transliterate_word(t) if re.search(r"[\u0900-\u097F]", t) else t for t in tokens]
    return re.sub(r"\s+", " ", " ".join(converted)).strip().title()


# --- TTS (ManoharNeural) ---
def clean_tts_text(raw_text):
    if not raw_text:
        return ""
    t = raw_text.replace("\r\n", "\n").replace("\r", "\n")
    t = re.sub(r"[*#`_~]+", " ", t)
    lines = [ln.strip() for ln in t.split("\n") if ln.strip()]
    processed = [(ln + "।" if ln[-1] not in "।.?!,;:-—" else ln) for ln in lines]
    t = re.sub(r"[^\w\s\u0900-\u097F.,?!:;\"'()\-—/]", " ", " ".join(processed))
    return re.sub(r"\s+", " ", t).strip()[:3500]


def split_into_natural_sentences(text):
    raw_parts = re.split(r'(?<=[।?!])\s*|(?<=\.)\s+', text)
    sentences = []
    for part in raw_parts:
        part = part.strip()
        if not part:
            continue
        if len(part) > 250:
            buf = ""
            for sp in re.split(r'(?<=[,;—])\s*', part):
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
        for k in [k for k, v in TTS_JOBS.items() if now - v["ts"] > 180]:
            del TTS_JOBS[k]


# --- YouTube Chapters & Metadata ---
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
    chapters, seen = [], set()
    for line in desc_text.splitlines():
        ln = line.translate(_MARATHI_DIGITS).strip()
        if not ln:
            continue
        m0 = re.match(r'^(?:[^\w\u0900-\u097F]*\d+[\.\)\-]\s*)?(?:\[|\()?\s*(\d{1,2}[:\.]\d{2}(?:[:\.]\d{2})?)\s*[\-\–\—to]+\s*(\d{1,2}[:\.]\d{2}(?:[:\.]\d{2})?)\s*(?:\]|\))?\s*[\-\–\—\:\|\.]*\s*(.+)$', ln, flags=re.I)
        m1 = re.match(r'^(?:[^\w\u0900-\u097F]*\d+[\.\)\-]\s*)?(?:\[|\()?\s*(\d{1,2}[:\.]\d{2}(?:[:\.]\d{2})?)\s*(?:\]|\))?\s*[\-\–\—\:\|\.]*\s*(.+)$', ln)
        m2 = re.match(r'^(?:[^\w\u0900-\u097F]*\d+[\.\)\-]\s*)?(.+?)\s*[\-\–\—\:\|]*\s*(?:\[|\()?\s*(\d{1,2}[:\.]\d{2}(?:[:\.]\d{2})?)\s*(?:\]|\))?\s*$', ln)
        cand, start_s, end_s = "", 0, None
        if m0 and len(m0.group(3).strip()) >= 3:
            start_s, end_s, cand = _parse_ts_to_sec(m0.group(1)), _parse_ts_to_sec(m0.group(2)), m0.group(3).strip()
        elif m1 and len(m1.group(2).strip()) >= 3:
            start_s, cand = _parse_ts_to_sec(m1.group(1)), m1.group(2).strip()
        elif m2 and len(m2.group(1).strip()) >= 3:
            cand, start_s = m2.group(1).strip(), _parse_ts_to_sec(m2.group(2))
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
            "title": ch_title, "author": author, "base_vid": vid,
            "start": ch.get("start", 0), "end": ch.get("end", 240)
        }
        items.append({"id": ch_id, "title": disp_title})
    return items


def _meta_task_watch_html(vid, use_proxy=False):
    title, author, chapters, duration, got_full = "", "", [], 0, False
    seen, desc_texts = set(), []
    try:
        watch_url = f"https://www.youtube.com/watch?v={urllib.parse.quote(vid)}&hl=en"
        req = urllib.request.Request(watch_url, headers={"User-Agent": "Mozilla/5.0"})
        with urlopen_yt(req, timeout=6.0, use_proxy=use_proxy) as resp:
            page_html = resp.read().decode("utf-8", errors="ignore")
            for var_pat in (
                r'(?:var\s+ytInitialPlayerResponse|window\["ytInitialPlayerResponse"\])\s*=\s*\{',
                r'(?:var\s+ytInitialData|window\["ytInitialData"\])\s*=\s*\{'
            ):
                m_json = re.search(var_pat, page_html)
                if m_json:
                    try:
                        obj, _ = json.JSONDecoder().raw_decode(page_html, m_json.end() - 1)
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
            "context": {"client": {"clientName": "WEB", "clientVersion": "2.20250301.00.00", "hl": "en", "gl": "IN"}},
            "videoId": vid
        }).encode("utf-8")
        req = urllib.request.Request(api_url, data=body, headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"})
        with urlopen_yt(req, timeout=7.0, use_proxy=use_proxy) as resp:
            data = json.loads(resp.read().decode("utf-8", errors="ignore"))
            vd = data.get("videoDetails") or {}
            t = html.unescape(vd.get("title") or "").strip()
            auth = html.unescape(vd.get("author") or "").strip()
            dur = int(vd.get("lengthSeconds") or 0)
            desc = vd.get("shortDescription") or ""
            ch = _finalize_chapters(_parse_timestamps_from_text(desc), dur) if desc else []
            return (t if not is_invalid_yt_title(t) else ""), auth, ch, dur, bool(desc or ch or dur)
    except Exception:
        return "", "", [], 0, False


def _meta_task_innertube_next(vid, use_proxy=True):
    chapters, seen, desc_texts = [], set(), []
    try:
        api_url = "https://www.youtube.com/youtubei/v1/next?prettyPrint=false"
        body = json.dumps({
            "context": {"client": {"clientName": "WEB", "clientVersion": "2.20250301.00.00", "hl": "en", "gl": "IN"}},
            "videoId": vid
        }).encode("utf-8")
        req = urllib.request.Request(api_url, data=body, headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"})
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
    except Exception:
        return "", "", [], 0, False


def fetch_video_meta(vid, need_chapters=False):
    cached = META_CACHE.get(vid, {})
    title = "" if is_invalid_yt_title(cached.get("title", "")) else cached.get("title", "")
    author = cached.get("author", "")
    chapters = cached.get("chapters", [])
    duration = cached.get("duration", 0)
    checked_full = cached.get("checked_full", False)
    if title and (not need_chapters or checked_full or len(chapters) >= 2):
        return title, author

    tasks = [(_meta_task_watch_html, (vid, False)), (_meta_task_innertube_player, (vid, True))]
    if need_chapters:
        tasks.extend([(_meta_task_innertube_next, (vid, False)), (_meta_task_innertube_next, (vid, True))])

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
    finally:
        executor.shutdown(wait=False)

    if chapters:
        chapters = _finalize_chapters(chapters, duration)
    if title and not is_invalid_yt_title(title):
        META_CACHE[vid] = {
            "title": title, "author": author, "duration": duration,
            "chapters": chapters, "checked_full": got_full_meta or checked_full or (len(chapters) >= 2)
        }
        if len(chapters) >= 2:
            _store_chapter_entries(vid, author, chapters)
        _save_cache()
    return title, author


# --- JioSaavn & Apple Podcasts सोपे रूट्स ---
def _extract_saavn_download_url(dl):
    if not isinstance(dl, list) or not dl:
        return ""
    for item in reversed(dl):
        if isinstance(item, dict):
            u = str(item.get("url") or item.get("link") or "").strip()
            if u.startswith("http"):
                return u
    return ""


@app.route("/saavn_search")
def saavn_search():
    q = (request.args.get("q") or "").strip()
    if not q:
        return jsonify([])
    try:
        u = f"https://jiosaavn-api-privatecvc2.vercel.app/search/songs?query={urllib.parse.quote(q)}&limit=10"
        req = urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=8.0) as resp:
            data = json.loads(resp.read().decode("utf-8", errors="ignore"))
        results = (data.get("data") or {}).get("results") or []
        out = []
        for r in results[:10]:
            sid = str(r.get("id") or "").strip()
            name = html.unescape(str(r.get("name") or r.get("title") or "JioSaavn"))
            stream_url = _extract_saavn_download_url(r.get("downloadUrl"))
            if sid:
                key = f"saavn_{sid}"
                STREAM_URL_CACHE[key] = {"url": stream_url, "ts": time.time()}
                out.append({"id": key, "title": name})
        _save_cache()
        return jsonify(out)
    except Exception as e:
        return jsonify({"error": str(e)}), 502


@app.route("/saavn_stream")
def saavn_stream():
    sid = (request.args.get("id") or "").strip()
    cached = STREAM_URL_CACHE.get(sid) or {}
    url = str(cached.get("url") or "").strip()
    raw_id = sid.replace("saavn_", "", 1) if sid.startswith("saavn_") else sid
    if not url and raw_id:
        try:
            u = f"https://jiosaavn-api-privatecvc2.vercel.app/songs?id={urllib.parse.quote(raw_id)}"
            req = urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=8.0) as resp:
                data = json.loads(resp.read().decode("utf-8", errors="ignore"))
            rows = data.get("data") or []
            if isinstance(rows, list) and rows:
                url = _extract_saavn_download_url(rows[0].get("downloadUrl"))
                if url:
                    STREAM_URL_CACHE[sid] = {"url": url, "ts": time.time()}
                    _save_cache()
        except Exception:
            pass
    if not url:
        return "Saavn stream not found", 404
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    return Response(
        stream_with_context(urllib.request.urlopen(req, timeout=15.0)),
        mimetype="audio/mpeg",
        headers={"Cache-Control": "no-cache", "Connection": "close"}
    )


@app.route("/podcast_search")
def podcast_search():
    q = (request.args.get("q") or "").strip()
    if not q:
        return jsonify([])
    try:
        u = f"https://itunes.apple.com/search?media=podcast&entity=podcast&limit=10&term={urllib.parse.quote(q)}"
        req = urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=8.0) as resp:
            data = json.loads(resp.read().decode("utf-8", errors="ignore"))
        out = []
        for r in (data.get("results") or [])[:10]:
            cid = str(r.get("collectionId") or "")
            name = str(r.get("collectionName") or "Podcast")
            feed = str(r.get("feedUrl") or "")
            if cid and feed:
                META_CACHE[f"pod_{cid}"] = {"title": name, "feed": feed}
                out.append({"id": f"pod_{cid}", "title": name})
        _save_cache()
        return jsonify(out)
    except Exception as e:
        return jsonify({"error": str(e)}), 502


# --- yt-dlp ऑडिओ व YouTube Music (fallback) ---
def _merge_ydl_meta(vid, info):
    if not isinstance(info, dict):
        return
    cached = META_CACHE.get(vid, {})
    title = cached.get("title") or (info.get("title") or "").strip()
    author = cached.get("author") or (info.get("uploader") or info.get("channel") or "").strip()
    dur = cached.get("duration") or int(info.get("duration") or 0)
    chapters = cached.get("chapters") or []
    if title and not is_invalid_yt_title(title):
        META_CACHE[vid] = {"title": title, "author": author, "duration": dur, "chapters": chapters, "checked_full": True}
        _save_cache()


def _pick_audio_from_ydl_info(info):
    if not isinstance(info, dict):
        return "", {}
    base_headers = info.get("http_headers") or {}
    audio_only, combined = [], []
    for fmt in (info.get("formats") or []):
        u = fmt.get("url") or ""
        if not u.startswith("http"):
            continue
        acodec = (fmt.get("acodec") or "none").lower()
        vcodec = (fmt.get("vcodec") or "none").lower()
        if (fmt.get("ext") or "").lower() == "mhtml" or (acodec == "none" and vcodec == "none"):
            continue
        tbr = fmt.get("abr") or fmt.get("tbr") or 9999
        hdrs = fmt.get("http_headers") or base_headers
        if vcodec == "none" and acodec != "none":
            audio_only.append((tbr, u, hdrs))
        elif acodec != "none":
            combined.append((tbr, u, hdrs))
    for pool in (audio_only, combined):
        if pool:
            pool.sort(key=lambda x: x[0])
            for tbr, u, hdrs in pool:
                if tbr >= 48:
                    return u, hdrs
            return pool[0][1], pool[0][2]
    return (info.get("url") if isinstance(info.get("url"), str) else ""), base_headers


def _fetch_inprocess_ytdlp_audio(vid, skip_tags=None, update_last_log=True, include_yt_music_fallback=True):
    if yt_dlp is None:
        return "", True, "", {}, "yt_dlp module missing", []
    skip_tags = skip_tags or set()
    proxy = get_proxy()
    ck_path = ensure_cookie_file()
    js_runtimes, _, _ = detect_js_runtimes()

    attempts = [
        ("direct_android_mweb", f"https://www.youtube.com/watch?v={vid}", None, None, ["android", "mweb"]),
        ("direct_tv_safari", f"https://www.youtube.com/watch?v={vid}", None, None, ["tv_samsung", "web_safari"]),
        ("direct_default", f"https://www.youtube.com/watch?v={vid}", None, None, None),
    ]
    if include_yt_music_fallback:
        attempts.append(("ytm_fallback", f"https://music.youtube.com/watch?v={vid}", None, ck_path or None, ["web_safari"]))

    errs, attempt_logs = [], []
    for idx, (tag, video_url, prx, ck, clients) in enumerate(attempts):
        if tag in skip_tags:
            continue
        if idx > 0:
            time.sleep(0.25)
        if update_last_log:
            LAST_LOG["source_used"] = f"trying:{tag}"
        st_t0 = time.time()
        opts = {
            "format": "bestaudio[acodec^=mp4a]/bestaudio*/best*/best",
            "quiet": True, "no_warnings": True, "noplaylist": True,
            "nocheckcertificate": True, "socket_timeout": 8, "retries": 0
        }
        if clients:
            opts["extractor_args"] = {"youtube": {"player_client": clients}}
        if js_runtimes:
            opts["js_runtimes"] = js_runtimes
        if prx or proxy:
            opts["proxy"] = prx or proxy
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
                    return u, bool(prx or proxy), tag, hdrs, "", attempt_logs
                errs.append(f"[{tag}] no audio formats")
        except Exception as e:
            elapsed = round(time.time() - st_t0, 2)
            errs.append(f"[{tag}] {str(e)[:140]}")
            attempt_logs.append({"client": tag, "ok": False, "sec": elapsed})
        if update_last_log:
            LAST_LOG["error"] = " | ".join(errs)
    return "", True, "", {}, " | ".join(errs), attempt_logs


def resolve_youtube_audio_url_fast(vid, force_refresh=False, skip_tags=None, update_last_log=True):
    now = time.time()
    skip_tags = skip_tags or set()
    if not force_refresh:
        cached = STREAM_URL_CACHE.get(vid)
        if cached and cached.get("url") and cached.get("tag") not in skip_tags and (now - cached.get("ts", 0) < 7200):
            return cached["url"], cached.get("use_proxy", False), cached.get("tag", "cache"), cached.get("headers", {}), True
    if not RESOLVE_LOCK.acquire(timeout=22.0):
        return "", True, "", {}, False
    try:
        u, use_p, tag, hdrs, err, _ = _fetch_inprocess_ytdlp_audio(vid, skip_tags=skip_tags, update_last_log=update_last_log)
        if u:
            STREAM_URL_CACHE[vid] = {"url": u, "use_proxy": use_p, "tag": tag, "headers": {}, "ts": time.time()}
            _save_cache()
            return u, use_p, tag, hdrs, False
        return "", True, "", {}, False
    finally:
        RESOLVE_LOCK.release()


# --- प्री-बफरिंग ---
def _prebuf_path(track_id):
    return os.path.join(PREBUF_DIR, f"pre_{re.sub(r'[^A-Za-z0-9_-]', '_', track_id)}.mp3")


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
                os.remove(fp)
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
        return base_vid, 0, META_CACHE.get(base_vid, {}).get("duration", 0)
    cached = META_CACHE.get(raw_id) or {}
    return base_vid, cached.get("start", 0), cached.get("end", 0)


def _min_valid_mp3_bytes(seg_dur):
    return max(16384, int(min(seg_dur, 1800) * 6000)) if seg_dur > 25 else 12288


def _is_complete_disk_mp3(track_id):
    final_mp3 = _prebuf_path(track_id)
    if not os.path.isfile(final_mp3):
        return False
    _, ch_start, ch_end = _get_track_segment(track_id)
    seg_dur = (ch_end - ch_start) if (ch_end > ch_start) else 0
    if os.path.getsize(final_mp3) >= _min_valid_mp3_bytes(seg_dur):
        return True
    try:
        os.remove(final_mp3)
    except Exception:
        pass
    return False


def _run_prebuf_download(track_id, cancel_ev):
    final_mp3, part_mp3 = _prebuf_path(track_id), _prebuf_part_path(track_id)
    for p in (final_mp3, part_mp3):
        if os.path.exists(p):
            try:
                os.remove(p)
            except Exception:
                pass
    base_vid, ch_start, ch_end = _get_track_segment(track_id)
    seg_dur = (ch_end - ch_start) if (ch_end > ch_start) else 0
    failed_tags = set()

    for attempt in range(3):
        if cancel_ev.is_set():
            return False
        res_t0 = time.time()
        audio_url, use_proxy, tag, hdrs, _ = resolve_youtube_audio_url_fast(
            base_vid, force_refresh=(attempt > 0), skip_tags=failed_tags, update_last_log=_should_log_for(cancel_ev)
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

        min_bytes = _min_valid_mp3_bytes(seg_dur)
        ua = (hdrs or {}).get("User-Agent") or "Mozilla/5.0"
        cmd = ["ffmpeg", "-y", "-loglevel", "error", "-user_agent", ua]
        if ch_start > 0:
            cmd.extend(["-ss", str(ch_start)])
        cmd.extend(["-vn", "-sn", "-dn", "-i", audio_url])
        if seg_dur > 0:
            cmd.extend(["-t", str(seg_dur)])
        cmd.extend(["-vn", "-sn", "-dn", "-threads", "1", "-ar", "44100", "-ac", "2", "-b:a", "64k", "-f", "mp3", part_mp3])

        ff_t0 = time.time()
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        with PREBUF_LOCK:
            if cancel_ev.is_set() or PREBUF_STATE["cancel_ev"] is cancel_ev:
                proc.kill()
                return False
            PREBUF_STATE["proc"] = proc

        while not cancel_ev.is_set() and proc.poll() is None:
            cur_sz = os.path.getsize(part_mp3) if os.path.isfile(part_mp3) else 0
            if cur_sz == 0 and (time.time() - ff_t0) > 14.0:
                proc.kill()
                break
            time.sleep(0.25)

        with PREBUF_LOCK:
            if PREBUF_STATE["cancel_ev"] is cancel_ev:
                PREBUF_STATE["proc"] = None

        got_size = os.path.getsize(part_mp3) if os.path.isfile(part_mp3) else 0
        if not cancel_ev.is_set() and got_size >= min_bytes:
            os.replace(part_mp3, final_mp3)
            with PREBUF_LOCK:
                if PREBUF_STATE["cancel_ev"] is cancel_ev:
                    PREBUF_STATE["status"] = "ready"
            return True

        if tag:
            failed_tags.add(tag)
        STREAM_URL_CACHE.pop(base_vid, None)
        with PREBUF_LOCK:
            if PREBUF_STATE["cancel_ev"] is cancel_ev:
                PREBUF_STATE["status"] = "failed"
    return False


def _start_prebuf_worker(track_id, keep_ids=None, update_last_log=False):
    if not track_id or _is_complete_disk_mp3(track_id):
        return True
    with PREBUF_LOCK:
        if _is_prebuf_active_locked(track_id):
            if update_last_log:
                PREBUF_STATE["log_active"] = True
            return True
        PREBUF_STATE["cancel_ev"].set()
        cancel_ev = threading.Event()
        PREBUF_STATE.update({
            "target_id": track_id, "status": "building", "proc": None,
            "cancel_ev": cancel_ev, "job_ts": time.time(), "log_active": bool(update_last_log)
        })
        _cleanup_prebuf_files(keep_ids or {track_id})
    threading.Thread(target=lambda: _run_prebuf_download(track_id, cancel_ev), daemon=True).start()
    return True


@app.route("/")
def home():
    return jsonify({
        "status": "running",
        "priority": ["youtube", "jiosaavn", "apple_podcasts", "youtube_music_fallback"],
        "prebuf_target": PREBUF_STATE["target_id"],
        "prebuf_status": PREBUF_STATE["status"]
    })


@app.route("/yt_test")
def yt_test():
    vid = request.args.get("v", "80ddNdIt62U").strip()
    if "http" in vid:
        vid = extract_youtube_ids(vid)[0] or vid
    t0 = time.time()
    u, use_p, tag, hdrs, err, logs = _fetch_inprocess_ytdlp_audio(vid, update_last_log=False)
    if u:
        STREAM_URL_CACHE[vid] = {"url": u, "use_proxy": use_p, "tag": tag, "headers": {}, "ts": time.time()}
        _save_cache()
    return jsonify({"vid": vid, "audio_url_found": bool(u), "winner_client": tag, "elapsed_sec": round(time.time() - t0, 2), "attempts": logs, "error": err})


@app.route("/yt_last_log")
def yt_last_log():
    LAST_LOG["last_source_url"] = LAST_SOURCE_URL
    LAST_LOG["batch_start"] = LAST_BATCH_START
    return jsonify(LAST_LOG)


@app.route("/yt_search")
def yt_search():
    raw_q = (request.args.get("q") or "").strip()
    if not raw_q:
        return jsonify([])
    q = normalize_yt_music_url(raw_q) if is_yt_music_url(raw_q) else raw_q
    vid, plist = extract_youtube_ids(q)
    if vid and not plist:
        title, _ = fetch_video_meta(vid, need_chapters=False)
        return jsonify([{"id": vid, "title": title or vid}])
    if yt_dlp is None:
        return jsonify([])
    target = f"https://www.youtube.com/playlist?list={plist}" if plist else f"ytsearch10:{q}"
    with yt_dlp.YoutubeDL({"extract_flat": True, "quiet": True, "no_warnings": True, "playlistend": 15}) as ydl:
        data = ydl.extract_info(target, download=False) or {}
    items = []
    for e in (data.get("entries") or []):
        eid = (e.get("id") or "").strip()
        if len(eid) == 11:
            items.append({"id": eid, "title": devanagari_to_roman(e.get("title") or "") or (e.get("title") or eid)})
    return jsonify(items)


@app.route("/yt_stream")
def yt_stream():
    raw_id = (request.args.get("id") or "").strip()
    if not raw_id:
        return "Missing video ID", 400
    t0 = time.time()
    base_vid = raw_id.split("__ch__")[0]
    raw_title, _ = fetch_video_meta(base_vid, need_chapters=False)

    LAST_LOG.update({
        "vid": raw_id, "song_title": raw_title, "status": "preparing_track",
        "source_used": "", "real_audio_started": False, "real_bytes_sent": 0,
        "resolve_sec": 0.0, "ffmpeg_sec": 0.0, "wait_seconds": 0.0, "error": ""
    })

    final_mp3, part_mp3 = _prebuf_path(raw_id), _prebuf_part_path(raw_id)
    has_complete_disk = _is_complete_disk_mp3(raw_id)
    if not has_complete_disk:
        _start_prebuf_worker(raw_id, keep_ids={raw_id}, update_last_log=True)

    def generate():
        sent_total = 0
        wait_start = time.time()
        while time.time() - wait_start < 60.0:
            if _is_complete_disk_mp3(raw_id):
                break
            if os.path.isfile(part_mp3) and os.path.getsize(part_mp3) >= 1024:
                break
            with PREBUF_LOCK:
                if PREBUF_STATE["target_id"] == raw_id and PREBUF_STATE["status"] == "failed":
                    break
            if KEEPALIVE_MP3:
                sent_total += len(KEEPALIVE_MP3)
                LAST_LOG["real_bytes_sent"] = sent_total
                yield KEEPALIVE_MP3
            LAST_LOG["wait_seconds"] = round(time.time() - t0, 1)
            time.sleep(0.35)

        cur_path = final_mp3 if _is_complete_disk_mp3(raw_id) else part_mp3
        if not (os.path.isfile(cur_path) and os.path.getsize(cur_path) >= 1024):
            LAST_LOG["status"] = "stream_failed"
            return

        LAST_LOG.update({
            "source_used": LAST_LOG.get("source_used") or "local_disk",
            "real_audio_started": True, "status": "streaming_audio",
            "wait_seconds": round(time.time() - t0, 1)
        })
        with open(cur_path, "rb") as f:
            while True:
                chunk = f.read(4096)
                if chunk:
                    sent_total += len(chunk)
                    LAST_LOG["real_bytes_sent"] = sent_total
                    yield chunk
                else:
                    with PREBUF_LOCK:
                        still_writing = _is_prebuf_active_locked(raw_id)
                    if still_writing:
                        time.sleep(0.25)
                        continue
                    break
        LAST_LOG["status"] = "finished"

    return Response(stream_with_context(generate()), mimetype="audio/mpeg", headers={"Cache-Control": "no-cache", "Connection": "close"})


@app.route("/tts", methods=["GET", "POST"])
def tts_endpoint():
    if edge_tts is None:
        return "edge-tts not installed", 500
    raw_text = (request.get_json(silent=True) or {}).get("text") if request.method == "POST" else request.args.get("text", "")
    clean_text = clean_tts_text(raw_text or "")
    if not clean_text:
        return "Empty text", 400
    def gen():
        for s in split_into_natural_sentences(clean_text):
            mp3 = synthesize_edge_tts(s)
            if mp3:
                yield mp3
    return Response(stream_with_context(gen()), mimetype="audio/mpeg")


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    app.run(host="0.0.0.0", port=port, threaded=True)
