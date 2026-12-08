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

CACHE_FILE = "/tmp/shiva_meta_cache.json"
CACHE_LOCK = threading.Lock()
TTS_JOBS = {}
TTS_LOCK = threading.Lock()

_MARATHI_DIGITS = str.maketrans("०१२३४५६७८९", "0123456789")


def _load_meta_cache():
    try:
        if os.path.exists(CACHE_FILE):
            with open(CACHE_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    return data
    except Exception as e:
        print("Cache load warning:", e)
    return {}


def _save_meta_cache():
    try:
        with CACHE_LOCK:
            tmp_path = CACHE_FILE + ".tmp"
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(META_CACHE, f, ensure_ascii=False)
            os.replace(tmp_path, CACHE_FILE)
    except Exception as e:
        print("Cache save warning:", e)


META_CACHE = _load_meta_cache()


def get_ytdlp_cmd():
    yt_bin = shutil.which("yt-dlp")
    if yt_bin:
        return [yt_bin]
    return [sys.executable, "-m", "yt_dlp"]


LAST_LOG = {
    "vid": "",
    "song_title": "",
    "clean_query": "",
    "roman_query": "",
    "matched_title": "",
    "chapters_found": 0,
    "extracted_songs": [],
    "playlist_items_found": 0,
    "playlist_source": "",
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


def get_proxy_args():
    proxy = os.environ.get("YT_PROXY", "").strip()
    return ["--proxy", proxy] if proxy else []


def urlopen_yt(req, timeout=6.0):
    proxy = os.environ.get("YT_PROXY", "").strip()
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


# --- मराठी/हिंदी देवनागरी ते अचूक रोमन (Schwa-deletion सह) रूपांतरण ---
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
            converted.append(tok.lower())
    res = " ".join(converted)
    return re.sub(r"\s+", " ", res).strip().lower()


def phonetic_norm(word):
    w = word.lower()
    w = w.replace("w", "v").replace("ee", "i").replace("oo", "u").replace("aa", "a")
    w = w.replace("sh", "s").replace("chh", "ch").replace("ph", "f")
    w = w.replace("th", "t").replace("dh", "d").replace("bh", "b").replace("gh", "g").replace("kh", "k")
    return w


# --- JioSaavn इनबिल्ट DES-ECB डिक्रिप्शन आणि काटेकोर जुळणी शोध ---
_DES_IP = [
    58,50,42,34,26,18,10,2, 60,52,44,36,28,20,12,4,
    62,54,46,38,30,22,14,6, 64,56,48,40,32,24,16,8,
    57,49,41,33,25,17,9,1,  59,51,43,35,27,19,11,3,
    61,53,45,37,29,21,13,5, 63,55,47,39,31,23,15,7
]
_DES_FP = [
    40,8,48,16,56,24,64,32, 39,7,47,15,55,23,63,31,
    38,6,46,14,54,22,62,30, 37,5,45,13,53,21,61,29,
    36,4,44,12,52,20,60,28, 35,3,43,11,51,19,59,27,
    34,2,42,10,50,18,58,26, 33,1,41,9,49,17,57,25
]
_DES_E = [
    32,1,2,3,4,5, 4,5,6,7,8,9, 8,9,10,11,12,13, 12,13,14,15,16,17,
    16,17,18,19,20,21, 20,21,22,23,24,25, 24,25,26,27,28,29, 28,29,30,31,32,1
]
_DES_P = [
    16,7,20,21,29,12,28,17, 1,15,23,26,5,18,31,10,
    2,8,24,14,32,27,3,9,    19,13,30,6,22,11,4,25
]
_DES_PC1 = [
    57,49,41,33,25,17,9, 1,58,50,42,34,26,18, 10,2,59,51,43,35,27, 19,11,3,60,52,44,36,
    63,55,47,39,31,23,15, 7,62,54,46,38,30,22, 14,6,61,53,45,37,29, 21,13,5,28,20,12,4
]
_DES_PC2 = [
    14,17,11,24,1,5, 3,28,15,6,21,10, 23,19,12,4,26,8, 16,7,27,20,13,2,
    41,52,31,37,47,55, 30,40,51,45,33,48, 44,49,39,56,34,53, 46,42,50,36,29,32
]
_DES_SHIFTS = [1,1,2,2,2,2,2,2,1,2,2,2,2,2,2,1]
_DES_S = [
    [14,4,13,1,2,15,11,8,3,10,6,12,5,9,0,7, 0,15,7,4,14,2,13,1,10,6,12,11,9,5,3,8,
     4,1,14,8,13,6,2,11,15,12,9,7,3,10,5,0, 15,12,8,2,4,9,1,7,5,11,3,14,10,0,6,13],
    [15,1,8,14,6,11,3,4,9,7,2,13,12,0,5,10, 3,13,4,7,15,2,8,14,12,0,1,10,6,9,11,5,
     0,14,7,11,10,4,13,1,5,8,12,6,9,3,2,15, 13,8,10,1,3,15,4,2,11,6,7,12,0,5,14,9],
    [10,0,9,14,6,3,15,5,1,13,12,7,11,4,2,8, 13,7,0,9,3,4,6,10,2,8,5,14,12,11,15,1,
     13,6,4,9,8,15,3,0,11,1,2,12,5,10,14,7, 1,10,13,0,6,9,8,7,4,15,14,3,11,5,2,12],
    [7,13,14,3,0,6,9,10,1,2,8,5,11,12,4,15, 13,8,11,5,6,15,0,3,4,7,2,12,1,10,14,9,
     10,6,9,0,12,11,7,13,15,1,3,14,5,2,8,4, 3,15,0,6,10,1,13,8,9,4,5,11,12,7,2,14],
    [2,12,4,1,7,10,11,6,8,5,3,15,13,0,14,9, 14,11,2,12,4,7,13,1,5,0,15,10,3,9,8,6,
     4,2,1,11,10,13,7,8,15,9,12,5,6,3,0,14, 11,8,12,7,1,14,2,13,6,15,0,9,10,4,5,3],
    [12,1,10,15,9,2,6,8,0,13,3,4,14,7,5,11, 10,15,4,2,7,12,9,5,6,1,13,14,0,11,3,8,
     9,14,15,5,2,8,12,3,7,0,4,10,1,13,11,6, 4,3,2,12,9,5,15,10,11,14,1,7,6,0,8,13],
    [4,11,2,14,15,0,8,13,3,12,9,7,5,10,6,1, 13,0,11,7,4,9,1,10,14,3,5,12,2,15,8,6,
     1,4,11,13,12,3,7,14,10,15,6,8,0,5,9,2, 6,11,13,8,1,4,10,7,9,5,0,15,14,2,3,12],
    [13,2,8,4,6,15,11,1,10,9,3,14,5,0,12,7, 1,15,13,8,10,3,7,4,12,5,6,11,0,14,9,2,
     7,11,4,1,9,12,14,2,0,6,10,13,15,3,5,8, 2,1,14,7,4,10,8,13,15,12,9,0,3,5,6,11]
]


def _des_permute(val, tbl, in_bits):
    out = 0
    for bit in tbl:
        out = (out << 1) | ((val >> (in_bits - bit)) & 1)
    return out


def decrypt_saavn_url(enc_url):
    try:
        cipher = base64.b64decode(enc_url)
        if not cipher or len(cipher) % 8 != 0:
            return ""
        key64 = int.from_bytes(b"38346591", "big")
        key56 = _des_permute(key64, _DES_PC1, 64)
        c = (key56 >> 28) & 0x0FFFFFFF
        d = key56 & 0x0FFFFFFF
        subkeys = []
        for s in _DES_SHIFTS:
            c = ((c << s) | (c >> (28 - s))) & 0x0FFFFFFF
            d = ((d << s) | (d >> (28 - s))) & 0x0FFFFFFF
            subkeys.append(_des_permute((c << 28) | d, _DES_PC2, 56))

        out = bytearray()
        for offset in range(0, len(cipher), 8):
            block = int.from_bytes(cipher[offset:offset + 8], "big")
            block = _des_permute(block, _DES_IP, 64)
            l_val = (block >> 32) & 0xFFFFFFFF
            r_val = block & 0xFFFFFFFF
            for r in range(15, -1, -1):
                exp_r = _des_permute(r_val, _DES_E, 32) ^ subkeys[r]
                s_out = 0
                for i in range(8):
                    b6 = (exp_r >> (42 - i * 6)) & 0x3F
                    row = ((b6 & 0x20) >> 4) | (b6 & 0x01)
                    col = (b6 >> 1) & 0x0F
                    s_out = (s_out << 4) | _DES_S[i][row * 16 + col]
                f = _des_permute(s_out, _DES_P, 32)
                l_val, r_val = r_val, (l_val ^ f) & 0xFFFFFFFF
            pre = (r_val << 32) | l_val
            final_b = _des_permute(pre, _DES_FP, 64)
            out.extend(final_b.to_bytes(8, "big"))

        pad = out[-1]
        if 1 <= pad <= 8:
            out = out[:-pad]
        url = out.decode("utf-8", errors="ignore").strip()
        return url if url.startswith("http") else ""
    except Exception:
        return ""


_STOPWORDS = {
    "song", "songs", "marathi", "hindi", "video", "audio", "official", "full",
    "lyrical", "lyrics", "hd", "4k", "status", "from", "the", "a", "an", "of",
    "and", "in", "on", "to", "by", "with", "new", "old", "hit", "hits", "superhit",
    "ft", "feat", "title", "track", "movie", "film", "album", "zee", "saregama",
    "duet", "duets", "special", "part", "vol", "episode", "best", "top", "evergreen"
}

_WEAK_FILLERS = {
    "ka", "ki", "ke", "ko", "se", "me", "mein", "pe", "par", "hai", "hain", "ho", "hoon",
    "tha", "thi", "the", "na", "ne", "ni", "re", "ri", "o", "aa", "ye", "wo", "jo", "so",
    "tu", "tum", "hum", "main", "mera", "meri", "mere", "tera", "teri", "tere",
    "dil", "pyar", "pyaar", "ishq", "mohabbat", "zindagi", "jaana", "jana", "sanam"
}


def extract_keywords(text, strict_distinctive=False):
    clean = re.sub(r"[^\w\s\u0900-\u097F]", " ", (text or "").lower())
    words = [w for w in clean.split() if len(w) > 1 and w not in _STOPWORDS]
    if strict_distinctive:
        distinct = [w for w in words if phonetic_norm(w) not in _WEAK_FILLERS]
        return distinct if distinct else words
    return words


def _single_lang_score(q_text, t_low, e_low):
    q_all = extract_keywords(q_text, strict_distinctive=False)
    q_distinct = extract_keywords(q_text, strict_distinctive=True)
    if not q_all or not q_distinct:
        return 0

    t_words = extract_keywords(t_low, strict_distinctive=False)
    e_words = extract_keywords(e_low, strict_distinctive=False)
    t_phon = {phonetic_norm(w) for w in t_words}
    all_phon = t_phon | {phonetic_norm(w) for w in e_words}

    q_dist_phon = [phonetic_norm(w) for w in q_distinct]
    q_all_phon = [phonetic_norm(w) for w in q_all]

    dist_title_hits = sum(1 for pw in q_dist_phon if pw in t_phon)
    all_title_hits = sum(1 for pw in q_all_phon if pw in t_phon)
    any_hits = sum(1 for pw in q_all_phon if pw in all_phon)

    if dist_title_hits == 0:
        return 0
    if (dist_title_hits / len(q_dist_phon)) < 0.75:
        return 0

    if len(q_all_phon) == 1 and len(t_phon) > 3:
        return 0

    ratio = (all_title_hits * 1.0 + (any_hits - all_title_hits) * 0.25) / len(q_all_phon)
    score = int(ratio * 100) + (dist_title_hits * 15)
    if len(q_all) >= 2 and " ".join(q_all[:2]) in t_low:
        score += 25
    return score


def score_track_match(query, cand_title, cand_extra=""):
    t_low = html.unescape(cand_title or "").lower()
    e_low = html.unescape(cand_extra or "").lower()

    s1 = _single_lang_score(query, t_low, e_low)
    roman_q = devanagari_to_roman(query)
    s2 = _single_lang_score(roman_q, t_low, e_low) if roman_q else 0
    score = max(s1, s2)

    if score <= 0:
        return 0

    for bad in ("remix", "lofi", "lo-fi", "slowed", "reverb", "8d", "karaoke", "ringtone", "instrumental", "cover"):
        if bad in t_low and bad not in query.lower():
            score -= 45

    if "jhankar" in t_low and "jhankar" not in query.lower():
        score -= 15

    return max(score, 0)


def _query_saavn_api(search_term):
    if not search_term or len(search_term.strip()) < 2:
        return []
    try:
        api_url = (
            "https://www.jiosaavn.com/api.php?__call=search.getResults"
            "&_format=json&_marker=0&ctx=web6dot0&api_version=4&n=8&p=1&q="
            + urllib.parse.quote(search_term.strip())
        )
        req = urllib.request.Request(
            api_url,
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
        )
        with urllib.request.urlopen(req, timeout=4.5) as resp:
            data = json.loads(resp.read().decode("utf-8", errors="ignore"))
            return data.get("results") or []
    except Exception as e:
        print("JioSaavn API error:", e)
        return []


def search_jiosaavn_track(query):
    if not query or len(query.strip()) < 2:
        return "", ""

    roman_q = devanagari_to_roman(query)
    search_terms = []
    if roman_q:
        search_terms.append(roman_q)
    if query.strip() not in search_terms:
        search_terms.append(query.strip())

    best_score = 0
    best_url = ""
    best_title = ""

    for term in search_terms:
        results = _query_saavn_api(term)
        for item in results:
            enc = (item.get("more_info") or {}).get("encrypted_media_url", "")
            if not enc:
                enc = item.get("encrypted_media_url", "")
            if not enc:
                continue

            cand_title = html.unescape(item.get("title") or item.get("song") or "")
            cand_sub = html.unescape(item.get("subtitle") or (item.get("more_info") or {}).get("album", ""))
            sc = score_track_match(query, cand_title, cand_sub)
            if sc > best_score:
                dec = decrypt_saavn_url(enc)
                if dec:
                    best_score = sc
                    best_url = dec
                    best_title = cand_title
        if best_score >= 90:
            break

    if best_score >= 70 and best_url:
        return best_url, best_title
    return "", ""


def search_soundcloud_best(query):
    if not query or len(query.strip()) < 2:
        return "", ""
    search_term = devanagari_to_roman(query) or query.strip()
    cmd = [
        *get_ytdlp_cmd(),
        "--force-ipv4",
        "--flat-playlist",
        "--dump-single-json",
        "--no-warnings",
        f"scsearch5:{search_term}"
    ]
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=6.0)
        if res.returncode != 0 or not res.stdout.strip():
            return "", ""
        data = json.loads(res.stdout)
        entries = data.get("entries") or []

        best_score = 0
        best_url = ""
        best_title = ""

        for entry in entries:
            if not entry:
                continue
            cand_title = entry.get("title") or ""
            cand_url = entry.get("url") or entry.get("webpage_url") or ""
            dur = entry.get("duration") or 0
            if not cand_url.startswith("http"):
                continue

            sc = score_track_match(query, cand_title)
            if dur and dur > 60:
                sc += 5
            if sc > best_score:
                best_score = sc
                best_url = cand_url
                best_title = cand_title

        if best_score >= 70 and best_url:
            return best_url, best_title
    except Exception as e:
        print("SoundCloud search error:", e)
    return "", ""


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

    if len(chapters) < 2:
        song_tags = []
        seen_tags = set()
        for line in desc_text.splitlines():
            ln = line.strip()
            m_tag = re.match(r'^(?:song|track|गाणे|गीत)\s*[:\-\–]\s*(.+)$', ln, flags=re.I)
            if m_tag:
                cand = _clean_chapter_song_title(m_tag.group(1))
                if len(cand) >= 3 and cand not in seen_tags and "http" not in cand.lower():
                    seen_tags.add(cand)
                    song_tags.append({"title": cand, "start": len(song_tags) * 240})
        if len(song_tags) >= 2:
            chapters = song_tags

    if len(chapters) < 2:
        numbered = []
        seen_num = set()
        for line in desc_text.splitlines():
            ln = line.translate(_MARATHI_DIGITS).strip()
            m_num = re.match(r'^0?([1-9]|[12]\d)[\.\)\-]\s+(.+)$', ln)
            if m_num:
                cand = _clean_chapter_song_title(m_num.group(2))
                if len(cand) >= 3 and cand not in seen_num and "http" not in cand.lower():
                    seen_num.add(cand)
                    numbered.append({"title": cand, "start": len(numbered) * 240})
        if len(numbered) >= 2:
            chapters = numbered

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


def _finalize_chapters(chapters):
    for i in range(len(chapters)):
        if chapters[i].get("end"):
            continue
        if i + 1 < len(chapters) and chapters[i + 1].get("start", 0) > chapters[i].get("start", 0):
            chapters[i]["end"] = chapters[i + 1]["start"]
        else:
            chapters[i]["end"] = chapters[i].get("start", 0) + 420
    return chapters


def _task_watch_html(vid):
    title, author, chapters = "", "", []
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
    return title, author, _finalize_chapters(chapters)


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
            desc = vd.get("shortDescription") or ""
            ch = _finalize_chapters(_parse_timestamps_from_text(desc)) if desc else []
            return (t if not is_invalid_yt_title(t) else ""), auth, ch
    except Exception as e:
        print("Innertube player task warning:", e)
        return "", "", []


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
    return "", "", _finalize_chapters(chapters)


def _task_ytdlp_meta(vid):
    title, author, chapters = "", "", []
    try:
        cmd = [
            *get_ytdlp_cmd(),
            "--force-ipv4",
            "--no-playlist",
            "--no-warnings",
            "--skip-download",
            "--extractor-args", "youtube:player_client=web,mweb,tv_simply",
            "--dump-single-json",
            *get_proxy_args(),
            f"https://www.youtube.com/watch?v={vid}"
        ]
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=8.0)
        if res.returncode == 0 and res.stdout.strip():
            info = json.loads(res.stdout)
            cand = (info.get("title") or "").strip()
            if not is_invalid_yt_title(cand):
                title = cand
            author = (info.get("uploader") or info.get("channel") or "").strip()
            if info.get("chapters"):
                for ch in info["chapters"]:
                    ch_t = _clean_chapter_song_title((ch.get("title") or "").strip())
                    if ch_t:
                        chapters.append({
                            "title": ch_t,
                            "start": int(ch.get("start_time") or 0),
                            "end": int(ch.get("end_time") or (int(ch.get("start_time") or 0) + 420))
                        })
            if len(chapters) < 2 and info.get("description"):
                parsed = _parse_timestamps_from_text(info["description"])
                if len(parsed) > len(chapters):
                    chapters = parsed
    except Exception as e:
        print("yt-dlp meta task warning:", e)
    return title, author, _finalize_chapters(chapters)


def _task_oembed(vid):
    for meta_api in (
        f"https://www.youtube.com/oembed?url=https://www.youtube.com/watch?v={urllib.parse.quote(vid)}&format=json",
        f"https://noembed.com/embed?url=https://www.youtube.com/watch?v={urllib.parse.quote(vid)}"
    ):
        try:
            req = urllib.request.Request(meta_api, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=3.5) as resp:
                data = json.loads(resp.read().decode("utf-8", errors="ignore"))
                cand = html.unescape(data.get("title", "")).strip()
                if not is_invalid_yt_title(cand):
                    return cand, html.unescape(data.get("author_name", "")).strip(), []
        except Exception:
            pass
    return "", "", []


def _store_chapter_entries(vid, author, chapters):
    items = []
    for idx, ch in enumerate(chapters[:25]):
        ch_id = f"{vid}__ch__{idx}"
        ch_title = ch["title"]
        disp_title = devanagari_to_roman(ch_title) or ch_title
        META_CACHE[ch_id] = {
            "title": ch_title,
            "author": author,
            "query": ch_title,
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
    orig_query = cached.get("query", "")
    chapters = cached.get("chapters", [])
    checked_full = cached.get("checked_full", False)

    if is_invalid_yt_title(title):
        title = ""

    if title and (not need_chapters or checked_full or len(chapters) >= 2):
        return title, author, orig_query

    tasks = [_task_watch_html, _task_innertube_player, _task_oembed]
    if need_chapters:
        tasks.extend([_task_innertube_next, _task_ytdlp_meta])

    wait_budget = 8.5 if need_chapters else 5.0
    executor = ThreadPoolExecutor(max_workers=len(tasks))
    futures = [executor.submit(fn, vid) for fn in tasks]
    try:
        for fut in as_completed(futures, timeout=wait_budget):
            try:
                t_res, a_res, ch_res = fut.result()
                if t_res and not title:
                    title = t_res
                if a_res and not author:
                    author = a_res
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

    if title and not is_invalid_yt_title(title):
        META_CACHE[vid] = {
            "title": title,
            "author": author,
            "query": orig_query or title,
            "chapters": chapters,
            "checked_full": need_chapters or checked_full or (len(chapters) >= 2)
        }
        if len(chapters) >= 2:
            _store_chapter_entries(vid, author, chapters)
        _save_meta_cache()

    return title, author, orig_query


# --- YouTube प्लेलिस्ट मधील सर्व गाणी काढण्याचे मार्ग ---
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
                        "query": orig_t,
                        "chapters": [],
                        "checked_full": True
                    }
                    items.append({"id": vid, "title": disp_t})
        if items:
            _save_meta_cache()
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
                    "query": orig_t,
                    "chapters": [],
                    "checked_full": True
                }
                items.append({"id": vid, "title": disp_t})
        if items:
            _save_meta_cache()
    except Exception as e:
        print("Playlist Innertube warning:", e)
    return items


def clean_search_title(title):
    if is_invalid_yt_title(title):
        return ""

    noise_pattern = re.compile(
        r"\b(official|video|audio|lyrical|lyrics|full\s*song|hd|4k|1080p|720p|status|from|"
        r"old\s*marathi\s*songs?|marathi\s*songs?|hindi\s*songs?|jukebox|nonstop|superhit|hits|collection|all|songs?)\b",
        flags=re.I
    )
    generic_seg_pattern = re.compile(
        r"(\b\d{2,4}'?s\b|vintage|retro|golden|evergreen|classic|melodies|best\s+of|top\s+\d+|"
        r"vol\.?\s*\d+|part\s*\d+|marathi\s*songs?|hindi\s*songs?|old\s*songs?|nonstop|superhit|"
        r"duets?\b|saregama|everest|t-series|rajshri|tips|ultra|shemaroo|venus|"
        r"चित्रपट\s*गीते|भावगीते|जुनी\s*गाणी|सदाबहार|भक्तिगीते|अभंगवाणी|लोकगीते)",
        flags=re.I
    )

    segments = [s.strip() for s in re.split(r"[\|\-\–\—\[\]\(\)]", title) if s.strip()]

    for seg in segments:
        if generic_seg_pattern.search(seg):
            continue
        cleaned_seg = re.sub(r"\s*&\s*other.*$", "", seg, flags=re.I)
        cleaned_seg = re.sub(r"\b(?:ft|feat)\.?\s+.*$", "", cleaned_seg, flags=re.I)

        ascii_seg = re.sub(r"[^\x20-\x7E]", " ", cleaned_seg)
        ascii_seg = noise_pattern.sub(" ", ascii_seg)
        ascii_words = re.sub(r"\s+", " ", ascii_seg).strip().split()
        if len(ascii_words) >= 2:
            return " ".join(ascii_words[:5])

        deva_seg = re.sub(r"[^\w\s\u0900-\u097F]", " ", cleaned_seg)
        deva_words = re.sub(r"\s+", " ", deva_seg).strip().split()
        if len(deva_words) >= 2:
            return " ".join(deva_words[:5])

    fallback_clean = re.sub(r"\s*&\s*other.*$", "", title, flags=re.I)
    fallback_clean = re.sub(r"\b\d{2,4}'?s\b", " ", fallback_clean)
    fallback_clean = re.sub(r"[^\w\s\u0900-\u097F]", " ", fallback_clean)
    fallback_clean = noise_pattern.sub(" ", fallback_clean)
    fb_words = re.sub(r"\s+", " ", fallback_clean).strip().split()
    return " ".join(fb_words[:4])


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


def build_single_video_items(vid):
    title, author, _ = fetch_video_meta(vid, need_chapters=True)
    chapters = META_CACHE.get(vid, {}).get("chapters", [])
    LAST_LOG["chapters_found"] = len(chapters)
    LAST_LOG["extracted_songs"] = [c["title"] for c in chapters[:15]]

    if len(chapters) >= 2:
        items = _store_chapter_entries(vid, author, chapters)
        _save_meta_cache()
        return items

    final_title = title if not is_invalid_yt_title(title) else f"YouTube ({vid})"
    disp_title = devanagari_to_roman(final_title) or final_title
    META_CACHE[vid] = {
        "title": final_title,
        "author": author,
        "query": title,
        "chapters": chapters,
        "checked_full": True
    }
    _save_meta_cache()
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
            return jsonify(rss_items)

        it_items = fetch_playlist_items_from_innertube(plist_from_url, max_items=25)
        if it_items:
            LAST_LOG["playlist_items_found"] = len(it_items)
            LAST_LOG["playlist_source"] = "youtube_innertube"
            return jsonify(it_items)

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
        "--extractor-args", "youtube:player_client=mweb,web,tv_simply",
        *get_proxy_args(),
        "--playlist-end", str(max_items),
        target
    ]

    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=14)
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
                        META_CACHE[vid] = {"title": title, "author": author, "query": "" if is_url else q}
                        items.append({"id": vid, "title": disp_t})
            elif data.get("id") and data.get("_type") != "playlist" and len(str(data.get("id"))) == 11:
                vid = str(data.get("id")).strip()
                title = (data.get("title") or "YouTube Audio").strip()
                disp_t = devanagari_to_roman(title) or title
                META_CACHE[vid] = {"title": title, "author": "", "query": "" if is_url else q}
                items.append({"id": vid, "title": disp_t})

        if items:
            _save_meta_cache()
            LAST_LOG["playlist_items_found"] = len(items)
            LAST_LOG["playlist_source"] = "ytdlp_flat"
            return jsonify(items[:max_items])

        if is_url and vid_from_url:
            return jsonify(build_single_video_items(vid_from_url))

        return jsonify([])
    except Exception as e:
        print("Search Exception:", e)
        if is_url and vid_from_url:
            return jsonify(build_single_video_items(vid_from_url))
        return jsonify([])


def launch_audio_pipeline(yt_args):
    yt_cmd = [
        *get_ytdlp_cmd(),
        "--force-ipv4",
        "--no-progress",
        "--no-playlist",
        "--no-warnings",
        "--socket-timeout", "10",
        "--retries", "2",
        "--fragment-retries", "2",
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


def launch_direct_url_pipeline(direct_url):
    ffmpeg_cmd = [
        "ffmpeg",
        "-loglevel", "error",
        "-user_agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "-i", direct_url,
        "-vn",
        "-ar", "44100",
        "-ac", "2",
        "-b:a", "64k",
        "-write_xing", "0",
        "-id3v2_version", "0",
        "-f", "mp3",
        "pipe:1"
    ]

    ff_proc = subprocess.Popen(ffmpeg_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    q = queue.Queue(maxsize=64)
    stop_ev = threading.Event()
    err_lines = []

    def stderr_drain():
        try:
            for line in iter(ff_proc.stderr.readline, b""):
                if stop_ev.is_set():
                    break
                txt = line.decode("utf-8", errors="ignore").strip()
                if txt:
                    err_lines.append(txt)
                    if len(err_lines) > 4:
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
        try:
            ff_proc.kill()
            ff_proc.wait(timeout=2)
        except Exception:
            pass

    return q, err_lines, cleanup


@app.route("/yt_stream")
def yt_stream():
    raw_id = request.args.get("id", "").strip()
    if not raw_id:
        return "Missing video ID", 400

    is_chapter = "__ch__" in raw_id
    base_vid = raw_id.split("__ch__")[0] if is_chapter else raw_id
    ch_start = 0
    ch_end = 420
    raw_title = ""
    author = ""
    orig_query = ""

    if is_chapter:
        if raw_id not in META_CACHE:
            META_CACHE.update(_load_meta_cache())
        if raw_id not in META_CACHE:
            fetch_video_meta(base_vid, need_chapters=True)

        cached = META_CACHE.get(raw_id)
        if cached:
            raw_title = cached.get("title", "")
            author = cached.get("author", "")
            orig_query = cached.get("query", raw_title)
            ch_start = cached.get("start", 0)
            ch_end = cached.get("end", ch_start + 420)
        else:
            try:
                ch_idx = int(raw_id.split("__ch__")[1])
                ch_list = META_CACHE.get(base_vid, {}).get("chapters", [])
                if 0 <= ch_idx < len(ch_list):
                    raw_title = ch_list[ch_idx].get("title", "")
                    orig_query = raw_title
                    ch_start = ch_list[ch_idx].get("start", 0)
                    ch_end = ch_list[ch_idx].get("end", ch_start + 420)
            except Exception:
                pass
    else:
        if raw_id not in META_CACHE:
            META_CACHE.update(_load_meta_cache())
        raw_title, author, orig_query = fetch_video_meta(base_vid, need_chapters=False)

    video_url = f"https://www.youtube.com/watch?v={base_vid}"
    clean_title = clean_search_title(raw_title)
    roman_title = devanagari_to_roman(clean_title)

    LAST_LOG.update({
        "vid": raw_id,
        "song_title": raw_title,
        "clean_query": clean_title,
        "roman_query": roman_title,
        "matched_title": "",
        "status": "connecting",
        "source_used": "",
        "real_audio_started": False,
        "real_bytes_sent": 0,
        "wait_seconds": 0.0,
        "error": ""
    })

    out_q = queue.Queue(maxsize=64)
    abort_ev = threading.Event()

    def resolver_worker():
        global_start = time.time()
        all_errors = []

        if is_chapter and not raw_title:
            LAST_LOG["status"] = "chapter_not_found"
            LAST_LOG["error"] = f"Chapter metadata missing for {raw_id}"
            out_q.put(None)
            return

        yt_args = [
            "--extractor-args", "youtube:player_client=tv_simply,web_embedded,mweb",
            *get_proxy_args(),
            "-f", "bestaudio/best",
        ]
        if is_chapter and ch_end > ch_start:
            yt_args.extend(["--download-sections", f"*{ch_start}-{ch_end}"])
        yt_args.append(video_url)

        stages = []
        search_q = clean_title or clean_search_title(orig_query)

        if search_q:
            stages.append(("jiosaavn_exact", "jiosaavn", search_q, 4.5))

        stages.append(("youtube_direct", "ytdlp", yt_args, 9.5))

        if search_q:
            stages.append(("soundcloud_exact", "soundcloud", search_q, 6.5))

        try:
            for stage_name, mode, arg_data, max_wait in stages:
                if abort_ev.is_set():
                    return
                LAST_LOG["source_used"] = stage_name
                LAST_LOG["wait_seconds"] = round(time.time() - global_start, 1)

                if mode == "jiosaavn":
                    saavn_url, matched_name = search_jiosaavn_track(arg_data)
                    if not saavn_url:
                        all_errors.append(f"[{stage_name}] no strict match for '{arg_data}'")
                        continue
                    LAST_LOG["matched_title"] = matched_name
                    q, err_lines, cleanup = launch_direct_url_pipeline(saavn_url)
                elif mode == "soundcloud":
                    sc_url, matched_name = search_soundcloud_best(arg_data)
                    if not sc_url:
                        all_errors.append(f"[{stage_name}] no strict match for '{arg_data}'")
                        continue
                    LAST_LOG["matched_title"] = matched_name
                    q, err_lines, cleanup = launch_audio_pipeline(["-f", "bestaudio/best", sc_url])
                else:
                    LAST_LOG["matched_title"] = raw_title
                    q, err_lines, cleanup = launch_audio_pipeline(arg_data)

                stage_start = time.time()
                started = False

                try:
                    while not started and not abort_ev.is_set():
                        LAST_LOG["wait_seconds"] = round(time.time() - global_start, 1)
                        if time.time() - stage_start > max_wait:
                            all_errors.append(f"[{stage_name}] timeout")
                            break
                        try:
                            item = q.get(timeout=0.35)
                            if item is None:
                                all_errors.append(f"[{stage_name}] " + " | ".join(err_lines))
                                break
                            started = True
                            LAST_LOG["real_audio_started"] = True
                            LAST_LOG["status"] = "streaming_audio"
                            LAST_LOG["real_bytes_sent"] += len(item)
                            out_q.put(item)
                        except queue.Empty:
                            continue

                    if started:
                        while not abort_ev.is_set():
                            try:
                                item = q.get(timeout=30)
                            except queue.Empty:
                                LAST_LOG["status"] = "midstream_stall"
                                break
                            if item is None:
                                LAST_LOG["status"] = "finished"
                                break
                            LAST_LOG["real_bytes_sent"] += len(item)
                            out_q.put(item)
                        return
                finally:
                    cleanup()

            LAST_LOG["status"] = "all_sources_failed"
            LAST_LOG["error"] = " || ".join(all_errors)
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
                    chunk = out_q.get(timeout=0.85)
                    if chunk is None:
                        break
                    yield chunk
                except queue.Empty:
                    if not LAST_LOG["real_audio_started"] and VALID_SILENT_MP3 and keepalive_count < 14:
                        keepalive_count += 1
                        yield VALID_SILENT_MP3
        finally:
            abort_ev.set()

    headers = {
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
        "icy-name": "Shiva YouTube Audio"
    }
    return Response(stream_with_context(generate()), mimetype="audio/mpeg", headers=headers)


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    app.run(host="0.0.0.0", port=port, threaded=True)
