"""Music Me resolver backend (optional, self-hostable).

Run:  pip install -r requirements.txt && uvicorn main:app --port 8787
Endpoints: /health /search /match /playlist /spotify /stream/{video_id}
Audio only — video bytes are never downloaded. Results are TTL-cached to keep
request volume (and the chance of being rate-limited) low.
"""
import asyncio
import urllib.parse
import json
import re
import time
from typing import Any

import httpx
import yt_dlp
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse

app = FastAPI(title="Music Me resolver")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"],
                   expose_headers=["Content-Range", "Accept-Ranges", "Content-Length"])

_cache: dict[str, tuple[float, Any]] = {}


def cached(key: str, ttl: float, fn):
    hit = _cache.get(key)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    val = fn()
    _cache[key] = (time.time(), val)
    return val


BAD = ["live", "remix", "karaoke", "cover", "1 hour", "10 hours", "loop", "slowed", "reverb", "nightcore", "sped up"]


def tokens(s: str) -> set[str]:
    noise = {"official", "audio", "video", "lyrics", "lyric", "hd", "hq", "music", "feat", "ft", "the", "a"}
    return {t for t in re.split(r"[^a-z0-9]+", s.lower()) if t and t not in noise}


def score(title: str, artist: str, dur_ms: int, c: dict) -> float:
    wt, ct = tokens(title), tokens(f"{c['title']} {c['artist']}")
    s = 5 * len(wt & ct) / len(wt) if wt else 0
    wa = tokens(artist)
    s += 3 * len(wa & ct) / len(wa) if wa else 0
    if dur_ms and c["durationMs"]:
        d = abs(dur_ms - c["durationMs"]) / 1000
        s += 3 if d <= 3 else 2 if d <= 5 else 0.5 if d <= 15 else -3
    low = c["title"].lower()
    s -= sum(3 for b in BAD if b in low and b not in f"{title} {artist}".lower())
    if "official audio" in low or c["artist"].lower().endswith("- topic"):
        s += 1.5
    return s


def entry_to_track(e: dict) -> dict:
    thumbs = e.get("thumbnails") or []
    return {
        "id": e.get("id"),
        "title": e.get("title") or "",
        "artist": e.get("channel") or e.get("uploader") or "",
        "durationMs": int((e.get("duration") or 0) * 1000),
        "coverUrl": thumbs[-1]["url"] if thumbs else None,
    }


def yt_search(q: str, n: int = 15) -> list[dict]:
    def run():
        with yt_dlp.YoutubeDL({"quiet": True, "extract_flat": True, "skip_download": True}) as y:
            info = y.extract_info(f"ytsearch{n}:{q}", download=False)
        return [entry_to_track(e) for e in info.get("entries", []) if e and e.get("id")]
    return cached(f"s:{q}", 1800, run)


_inflight: dict[str, asyncio.Future] = {}


async def stream_url_async(video_id: str) -> dict:
    """Resolve off the event loop; concurrent callers share one yt-dlp run."""
    hit = _cache.get(f"u:{video_id}")
    if hit and time.time() - hit[0] < 5 * 3600:
        return hit[1]
    fut = _inflight.get(video_id)
    if fut is None:
        fut = asyncio.ensure_future(asyncio.to_thread(stream_url, video_id))
        _inflight[video_id] = fut
        fut.add_done_callback(lambda _: _inflight.pop(video_id, None))
    return await asyncio.shield(fut)


def stream_url(video_id: str) -> dict:
    def run():
        opts = {"quiet": True, "format": "bestaudio[ext=m4a]/bestaudio/best", "skip_download": True}
        with yt_dlp.YoutubeDL(opts) as y:
            info = y.extract_info(f"https://www.youtube.com/watch?v={video_id}", download=False)
        return {"url": info["url"], "ext": info.get("ext"), "headers": info.get("http_headers", {})}
    return cached(f"u:{video_id}", 5 * 3600, run)  # stream URLs live ~6h


@app.get("/health")
def health():
    return {"ok": True}


@app.get("/search")
def search(q: str):
    try:
        return yt_search(q)
    except Exception as e:
        raise HTTPException(502, f"search failed: {e}")


_SP = {"playlist": "EgIQAw%3D%3D", "channel": "EgIQAg%3D%3D"}


def _https(u):
    return "https:" + u if u and u.startswith("//") else u


@app.get("/collections")
def collections(q: str, kind: str = "playlist"):
    """Albums / playlists / artists for a query, using YouTube's own result filters."""
    if kind not in ("album", "playlist", "artist"):
        raise HTTPException(400, "kind must be album, playlist or artist")
    sp = _SP["channel" if kind == "artist" else "playlist"]
    query = f"{q} album" if kind == "album" else q

    def run():
        url = f"https://www.youtube.com/results?search_query={urllib.parse.quote(query)}&sp={sp}"
        with yt_dlp.YoutubeDL({"quiet": True, "extract_flat": True, "skip_download": True, "playlistend": 15}) as y:
            info = y.extract_info(url, download=False)
        out = []
        for e in info.get("entries", []):
            if not e or not e.get("id"):
                continue
            thumbs = e.get("thumbnails") or []
            out.append({
                "id": e["id"],
                "title": e.get("title") or "",
                "subtitle": e.get("channel") or e.get("uploader") or "",
                "coverUrl": _https(thumbs[-1]["url"]) if thumbs else None,
                "count": e.get("playlist_count") or 0,
                "kind": kind,
            })
        return out

    try:
        return cached(f"c:{kind}:{q}", 1800, run)
    except Exception as e:
        raise HTTPException(502, f"collections failed: {e}")


@app.get("/match")
def match(title: str, artist: str = "", durationMs: int = 0):
    """Best YouTube audio match for a song (used for Spotify-imported tracks)."""
    key = f"m:{artist}|{title}|{durationMs}"
    def run():
        res = yt_search(f"{artist} {title} audio")
        if not res:
            return {"id": None}
        best = max(res, key=lambda c: score(title, artist, durationMs, c))
        return {"id": best["id"]}
    out = cached(key, 7 * 24 * 3600, run)
    if not out["id"]:
        raise HTTPException(404, "no match")
    return out


@app.get("/playlist")
def playlist(url: str):
    def run():
        with yt_dlp.YoutubeDL({"quiet": True, "extract_flat": True, "skip_download": True, "playlistend": 200}) as y:
            info = y.extract_info(url, download=False)
        return {"title": info.get("title") or "YouTube playlist",
                "tracks": [entry_to_track(e) for e in info.get("entries", []) if e and e.get("id")]}
    try:
        return cached(f"p:{url}", 1800, run)
    except Exception as e:
        raise HTTPException(502, f"playlist failed: {e}")


@app.get("/spotify")
def spotify(url: str):
    """Public Spotify playlist/album metadata via the embed page (no API key).
    Best effort: Spotify can change this page at any time."""
    m = re.search(r"open\.spotify\.com/(?:intl-\w+/)?(playlist|album)/(\w+)", url)
    if not m:
        raise HTTPException(400, "Not a Spotify playlist/album link")
    kind, sid = m.groups()

    def run():
        r = httpx.get(f"https://open.spotify.com/embed/{kind}/{sid}", headers={"User-Agent": "Mozilla/5.0"}, timeout=20, follow_redirects=True)
        r.raise_for_status()
        nd = re.search(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', r.text, re.S)
        if not nd:
            raise ValueError("embed data not found")
        ent = json.loads(nd.group(1))["props"]["pageProps"]["state"]["data"]["entity"]
        tracks = []
        for t in ent.get("trackList", []):
            tracks.append({"id": None, "title": t.get("title", ""),
                           "artist": t.get("subtitle", "").replace("\xa0", " "),
                           "durationMs": t.get("duration", 0), "coverUrl": None})
        return {"title": ent.get("name") or ent.get("title") or "Spotify playlist", "tracks": tracks}
    try:
        return cached(f"sp:{url}", 3600, run)
    except Exception as e:
        raise HTTPException(502, f"spotify import failed: {e}")


@app.get("/warm/{video_id}")
async def warm(video_id: str):
    """Pre-resolves the stream URL so playback starts instantly."""
    try:
        await stream_url_async(video_id)
    except Exception as e:
        raise HTTPException(502, f"resolve failed: {e}")
    return {"ok": True}


FIRST_CHUNK = 256 * 1024   # tiny first chunk => playback starts almost instantly
CHUNK = 1024 * 1024        # then 1 MiB pieces (avoids YouTube throttling full-file reads)


@app.get("/stream/{video_id}")
async def stream(video_id: str, request: Request):
    """Chunked, Range-aware audio proxy (CORS-safe). Playback can begin after the
    first small chunk; seeking jumps straight to the requested byte range."""
    try:
        info = await stream_url_async(video_id)
    except Exception as e:
        raise HTTPException(502, f"resolve failed: {e}")
    base = {k: v for k, v in info["headers"].items() if k.lower() in ("user-agent", "accept-language")}

    m = re.match(r"bytes=(\d*)-(\d*)", request.headers.get("range", ""))
    start = int(m.group(1)) if m and m.group(1) else 0
    req_end = int(m.group(2)) if m and m.group(2) else None

    client = httpx.AsyncClient(timeout=30, follow_redirects=True)

    async def fetch(a: int, b: int) -> httpx.Response:
        return await client.get(info["url"], headers={**base, "Range": f"bytes={a}-{b}"})

    try:
        first = await fetch(start, start + FIRST_CHUNK - 1 if req_end is None else min(req_end, start + FIRST_CHUNK - 1))
    except Exception as e:
        await client.aclose()
        raise HTTPException(502, f"upstream failed: {e}")
    if first.status_code >= 400:
        await client.aclose()
        _cache.pop(f"u:{video_id}", None)  # URL may have expired; re-resolve next time
        raise HTTPException(502, f"upstream returned {first.status_code}")

    cr = first.headers.get("content-range", "")
    total = int(cr.split("/")[-1]) if "/" in cr and cr.split("/")[-1].isdigit() else None
    end = total - 1 if total is not None else start + len(first.content) - 1
    if req_end is not None:
        end = min(end, req_end)

    headers = {
        "Content-Type": first.headers.get("content-type", "audio/mp4"),
        "Accept-Ranges": "bytes",
        "Content-Length": str(end - start + 1),
        "Content-Range": f"bytes {start}-{end}/{total if total is not None else '*'}",
    }

    async def body():
        try:
            yield first.content[: end - start + 1]
            pos = start + len(first.content)
            while pos <= end:
                if await request.is_disconnected():
                    return
                r = await fetch(pos, min(end, pos + CHUNK - 1))
                if r.status_code >= 400 or not r.content:
                    return
                yield r.content
                pos += len(r.content)
        finally:
            await client.aclose()

    return StreamingResponse(body(), status_code=206, headers=headers)
