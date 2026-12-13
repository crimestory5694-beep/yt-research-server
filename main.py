import asyncio
import json
import httpx
import os
import re
from datetime import datetime, timezone, timedelta
from typing import Any
from statistics import median
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse, JSONResponse
import uuid

from research import RESEARCH_TOOLS, RESEARCH_TOOL_NAMES, handle_research_tool

# ─── DEV-09: tolerant duration parsing (MT-05) ───────────────────────────────
# YouTube's contentDetails.duration is ISO 8601 (e.g. "PT1H2M3S", "PT45S").
# A handful of records (an in-progress livestream, a members-only or
# region-restricted video the API still lists in a playlist, a deleted video
# still referenced by a playlist item) come back with contentDetails missing
# `duration` entirely, or with a value regex doesn't expect. The old code did
# v["contentDetails"]["duration"] directly — one such record raised a
# KeyError and crashed the ENTIRE channel-videos call (a "catalogue duration
# error" taking down every other, perfectly valid video with it). This
# parser never raises: it returns (seconds_or_None, raw_value, warning_or_None).
_ISO8601_DURATION_RE = re.compile(
    r"^P(?:(?P<days>\d+)D)?T?(?:(?P<hours>\d+)H)?(?:(?P<minutes>\d+)M)?(?:(?P<seconds>\d+(?:\.\d+)?)S)?$"
)


def parse_duration_seconds(raw):
    """Returns (seconds: int|None, raw_value, warning: str|None).

    - Valid ISO 8601 (PT1H2M3S, PT45S, P0D, ...) -> (int_seconds, raw, None)
    - A bare numeric string/number, if the caller already knows this field is
      documented as plain seconds -> handled by parse_duration_seconds_numeric
    - None / empty / malformed / negative -> (None, raw, "<TYPED_WARNING>")
      — NEVER coerced to 0 (a 0 looks like a real zero-length video)."""
    if raw is None:
        return None, raw, "DURATION_MISSING"
    if not isinstance(raw, str) or not raw.strip():
        return None, raw, "DURATION_EMPTY_OR_NOT_STRING"
    m = _ISO8601_DURATION_RE.match(raw.strip())
    if not m:
        return None, raw, "DURATION_UNRECOGNIZED_FORMAT"
    parts = m.groupdict()
    if not any(parts.values()):
        # Matched the regex (e.g. bare "P" or "PT") but carries no components.
        return None, raw, "DURATION_UNRECOGNIZED_FORMAT"
    days = int(parts["days"] or 0)
    hours = int(parts["hours"] or 0)
    minutes = int(parts["minutes"] or 0)
    seconds = float(parts["seconds"] or 0)
    total = days * 86400 + hours * 3600 + minutes * 60 + seconds
    if total < 0:
        return None, raw, "DURATION_NEGATIVE"
    return int(total), raw, None


def safe_video_duration(content_details: dict):
    """content_details may legitimately lack 'duration' entirely (QA-27).
    Never raises."""
    raw = (content_details or {}).get("duration")
    return parse_duration_seconds(raw)

app = FastAPI(title="YouTube + Research MCP Server")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

from key_pool import YOUTUBE_KEYS, TRANSCRIPT_API_KEYS, SUPADATA_KEYS, all_pools

# NOTE: YOUTUBE_API_KEY / TRANSCRIPT_API_KEY / SUPADATA_API_KEY now each accept
# a COMMA-SEPARATED LIST of keys (e.g. "key1,key2,key3") — the pool rotates to
# the next live key automatically when one hits quota/rate limit. A single
# key still works exactly as before (a 1-item list).
YT_BASE = "https://www.googleapis.com/youtube/v3"
PROXY_URL = os.environ.get("PROXY_URL", "")
WEBSHARE_USER = os.environ.get("WEBSHARE_USER", "")
WEBSHARE_PASS = os.environ.get("WEBSHARE_PASS", "")

# ─── MCP TOOL DEFINITIONS ────────────────────────────────────────────────────

TOOLS = [
    {
        "name": "get_channel_stats",
        "description": "Get subscriber count, total views, video count and average views per video for a YouTube channel.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "channel_id": {"type": "string", "description": "YouTube channel ID"}
            },
            "required": ["channel_id"]
        }
    },
    {
        "name": "get_channel_videos",
        "description": "Get recent or popular videos from a channel (up to 100). Returns views, VHSP, outlier score, likes, comments, relative pace vs channel baseline, momentum band (STRONG/MODERATE/NORMAL/DECLINING), thumbnail URL, and 28-day flag. Includes channel subscriber count.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "channel_id": {"type": "string", "description": "YouTube channel ID"},
                "sort_by": {"type": "string", "enum": ["newest", "popular"], "default": "newest"},
                "max_results": {"type": "integer", "default": 50, "maximum": 100}
            },
            "required": ["channel_id"]
        }
    },
    {
        "name": "get_channel_outliers",
        "description": "Find videos that overperform relative to channel average. Returns outlier score, relative pace, momentum band, subscriber count. Use for Prompt A Bucket 1.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "channel_id": {"type": "string", "description": "YouTube channel ID"},
                "min_outlier_score": {"type": "number", "default": 2.0},
                "within_days": {"type": "integer", "default": 28},
                "max_videos": {"type": "integer", "default": 50, "maximum": 100}
            },
            "required": ["channel_id"]
        }
    },
    {
        "name": "search_youtube",
        "description": "Search YouTube for videos matching a query. Returns videos with view counts, VHSP, likes, thumbnail. Use for Buckets 2, 4, 5.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Search query"},
                "published_after_days": {"type": "integer", "default": 28},
                "max_results": {"type": "integer", "default": 25},
                "min_duration": {"type": "string", "enum": ["short", "medium", "long"], "default": "medium"}
            },
            "required": ["query"]
        }
    },
    {
        "name": "get_video_comments",
        "description": "Get high-engagement comments filtered by minimum likes. Use for Bucket 3 gap mining — find requests and frustrations with 10+ likes.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "video_id": {"type": "string", "description": "YouTube video ID"},
                "min_likes": {"type": "integer", "default": 10},
                "max_results": {"type": "integer", "default": 100}
            },
            "required": ["video_id"]
        }
    },
    {
        "name": "get_video_details",
        "description": "Get full stats for a specific video: views, likes, comments, duration, VHSP, tags, thumbnail.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "video_id": {"type": "string", "description": "YouTube video ID"}
            },
            "required": ["video_id"]
        }
    },
    {
        "name": "yt_keyword_research",
        "description": "Research a keyword for YouTube using YOUR OWN server (not vidIQ). Returns autocomplete suggestions, competition count (how many videos exist), top video views (demand proof), and a keyword score. FREE — no credits needed. Use before finalizing titles.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "keyword": {"type": "string", "description": "Keyword or phrase to research (e.g. 'cartel documentary', 'financial fraud')"},
                "max_suggestions": {"type": "integer", "default": 8, "description": "How many autocomplete suggestions to return"}
            },
            "required": ["keyword"]
        }
    },
    {
        "name": "yt_generate_titles",
        "description": "Generate optimized YouTube title variations for a topic. Analyzes top-performing videos on YouTube for that topic, extracts winning patterns, and generates 10 data-backed title options with scores. FREE — no credits needed.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "topic": {"type": "string", "description": "The subject/person/event to make a video about (e.g. 'Pablo Escobar', 'Baker Street Robbery', 'Viktor Bout')"},
                "niche": {"type": "string", "default": "documentary", "description": "Your channel niche for tone matching (e.g. 'crime documentary', 'psychology', 'horror', 'business')"},
                "max_titles": {"type": "integer", "default": 10, "description": "How many title variations to generate (max 15)"}
            },
            "required": ["topic"]
        }
    },
    {
        "name": "yt_get_video_transcript",
        "description": "Get the full transcript/captions of a YouTube video using YOUR OWN server (not NexLev). Returns the complete text. FREE — no credits or weekly limits. Useful for analyzing competitor scripts and content structure.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "video_id": {"type": "string", "description": "YouTube video ID"},
                "language": {"type": "string", "default": "en", "description": "Language code (default: en)"}
            },
            "required": ["video_id"]
        }
    }
]

# Add research tools to the unified TOOLS list
TOOLS.extend(RESEARCH_TOOLS)

# ─── YOUTUBE API HELPERS ─────────────────────────────────────────────────────

class YouTubeAPIError(Exception):
    """Raised with a message that never contains the API key, so it's safe
    to echo back to an MCP client (ChatGPT/Claude) or log."""
    def __init__(self, message: str, quota_exceeded: bool = False):
        super().__init__(message)
        self.quota_exceeded = quota_exceeded

async def yt_get(endpoint: str, params: dict) -> dict:
    """Rotates across every configured YOUTUBE_API_KEY (comma-separated) when
    one reports quotaExceeded/rateLimitExceeded, instead of failing the whole
    request the moment the first key's daily 10,000-unit quota is used up."""
    keys_to_try = YOUTUBE_KEYS.all_for_retry()
    if not keys_to_try:
        raise YouTubeAPIError("No YOUTUBE_API_KEY configured on the server.")

    last_error = None
    for key in keys_to_try:
        call_params = dict(params)
        call_params["key"] = key
        async with httpx.AsyncClient(timeout=30) as client:
            r = await client.get(f"{YT_BASE}/{endpoint}", params=call_params)
            if r.status_code >= 400:
                reason = ""
                detail = ""
                try:
                    err_body = r.json().get("error", {})
                    errors_list = err_body.get("errors", [])
                    reason = errors_list[0].get("reason", "") if errors_list else ""
                    detail = err_body.get("message", "")
                except Exception:
                    detail = r.text[:200]
                if r.status_code in (403, 429) and reason in ("quotaExceeded", "rateLimitExceeded", "userRateLimitExceeded"):
                    YOUTUBE_KEYS.mark_exhausted(key)
                    last_error = YouTubeAPIError(
                        f"YouTube Data API quota/rate limit hit ({reason}) on one of {YOUTUBE_KEYS.count()} configured key(s). "
                        "This is NOT a code bug — the daily 10,000-unit quota for that key is used up "
                        "(resets ~midnight Pacific Time), or too many requests hit at once. "
                        "Fix: wait for quota reset, add more comma-separated keys to YOUTUBE_API_KEY, "
                        "or request a quota increase in Google Cloud Console.",
                        quota_exceeded=True
                    )
                    continue  # try the next key in the pool
                raise YouTubeAPIError(f"YouTube Data API error {r.status_code}" + (f": {reason or detail}" if (reason or detail) else ""))
            return r.json()
    # Every configured key was exhausted.
    raise last_error

def calc_momentum_band(relative_pace: float) -> str:
    if relative_pace >= 3.0:
        return "STRONG MOMENTUM"
    elif relative_pace >= 1.5:
        return "MODERATE MOMENTUM"
    elif relative_pace >= 0.5:
        return "NORMAL"
    else:
        return "DECLINING"

def get_thumbnail(snippet: dict, video_id: str) -> str:
    thumbnails = snippet.get("thumbnails", {})
    return (
        thumbnails.get("maxres", {}).get("url") or
        thumbnails.get("high", {}).get("url") or
        thumbnails.get("medium", {}).get("url") or
        f"https://i.ytimg.com/vi/{video_id}/hqdefault.jpg"
    )

_CHANNEL_ID_RE = re.compile(r"UC[0-9A-Za-z_-]{22}")


async def resolve_channel(channel_ref: str, part: str = "contentDetails,statistics,snippet") -> dict | None:
    """Resolves a channel reference to its channels.list item.

    Fix (2026-12-13, smoke test P1: "Channel handle resolution fails for
    @MrBeast"): every caller here used to pass channel_id straight through
    to channels.list's `id` param, which ONLY accepts a real UC... id — an
    @handle (what every YouTube channel page actually shows today) just
    came back "Channel not found". This resolves, in order:
      1. a youtube.com/@handle or /channel/UC... URL (handle/id pulled out)
      2. a real UC... id, used as `id` directly
      3. an @handle or bare handle, via `forHandle` (1 quota unit, same
         call as #2/#4 — never search.list, which would cost 100 units)
      4. a legacy /user/<name> style username, via `forUsername`
    Returns the channels.list item dict, or None if nothing resolves.
    """
    ref = channel_ref.strip()
    m = re.search(r"youtube\.com/(channel/|@)([^/?&\s]+)", ref)
    if m:
        ref = ("@" + m.group(2)) if m.group(1) == "@" else m.group(2)

    if _CHANNEL_ID_RE.fullmatch(ref):
        data = await yt_get("channels", {"part": part, "id": ref})
        items = data.get("items", [])
        if items:
            return items[0]
        # An ID-shaped string YouTube doesn't recognize might still be a
        # handle that happens to start with "UC" — fall through below.

    handle = ref if ref.startswith("@") else ("@" + ref)
    data = await yt_get("channels", {"part": part, "forHandle": handle})
    items = data.get("items", [])
    if items:
        return items[0]

    data = await yt_get("channels", {"part": part, "forUsername": ref.lstrip("@")})
    items = data.get("items", [])
    if items:
        return items[0]

    return None


async def tool_get_channel_stats(channel_id: str) -> dict:
    item = await resolve_channel(channel_id, part="statistics,snippet")
    if not item:
        return {"error": "Channel not found"}
    stats = item["statistics"]
    return {
        "channel_id": item["id"],
        "title": item["snippet"]["title"],
        "subscribers": int(stats.get("subscriberCount", 0)),
        "total_views": int(stats.get("viewCount", 0)),
        "video_count": int(stats.get("videoCount", 0)),
        "avg_views_per_video": int(stats.get("viewCount", 0)) // max(int(stats.get("videoCount", 1)), 1)
    }

async def tool_get_channel_videos(channel_id: str, sort_by: str = "newest", max_results: int = 50) -> dict:
    # Fetch channel info — subscribers + uploads playlist
    ch_item = await resolve_channel(channel_id)
    if not ch_item:
        return {"error": "Channel not found"}
    ch_stats = ch_item["statistics"]
    channel_avg = int(ch_stats.get("viewCount", 0)) // max(int(ch_stats.get("videoCount", 1)), 1)
    subscribers = int(ch_stats.get("subscriberCount", 0))
    channel_title = ch_item["snippet"]["title"]
    uploads_id = ch_item["contentDetails"]["relatedPlaylists"]["uploads"]

    # Pagination — fetch up to 100 videos (2 pages of 50)
    first_page_size = min(max_results, 50)
    pl = await yt_get("playlistItems", {
        "part": "contentDetails,snippet",
        "playlistId": uploads_id,
        "maxResults": first_page_size
    })
    video_ids = [i["contentDetails"]["videoId"] for i in pl.get("items", [])]
    pagination_incomplete = False
    failed_page_token = None

    # Second page if needed (QA-31: dedup overlapping IDs across pages, and a
    # failed page must not crash the call or silently under-report coverage —
    # it is marked explicitly and the cursor is kept for recovery).
    next_token = pl.get("nextPageToken")
    if next_token and max_results > 50:
        second_page_size = min(max_results - 50, 50)
        try:
            pl2 = await yt_get("playlistItems", {
                "part": "contentDetails,snippet",
                "playlistId": uploads_id,
                "maxResults": second_page_size,
                "pageToken": next_token
            })
            video_ids += [i["contentDetails"]["videoId"] for i in pl2.get("items", [])]
        except Exception:
            pagination_incomplete = True
            failed_page_token = next_token

    video_ids = list(dict.fromkeys(video_ids))  # dedupe, keep order

    if not video_ids:
        return {"videos": [], "channel_avg_views": channel_avg, "subscribers": subscribers, "channel_title": channel_title}

    # Fetch video stats — YouTube API allows max 50 IDs per call
    all_vid_items = []
    for i in range(0, len(video_ids), 50):
        chunk = video_ids[i:i+50]
        vids = await yt_get("videos", {"part": "statistics,snippet,contentDetails", "id": ",".join(chunk)})
        all_vid_items.extend(vids.get("items", []))

    now = datetime.now(timezone.utc)
    results = []
    skipped_records = []  # DEV-10: isolate bad records instead of crashing the whole catalogue
    for v in all_vid_items:
        # One malformed record (a live-in-progress stream, a region/members
        # restricted video still listed in a playlist, a deleted video) used
        # to KeyError here and take down the ENTIRE channel's video list with
        # it — exactly the "catalogue duration error" this fixes (DEV-09/10).
        try:
            vid_id = v.get("id", "UNKNOWN")
            snippet = v.get("snippet") or {}
            stats = v.get("statistics") or {}
            content_details = v.get("contentDetails") or {}
            published_raw = snippet.get("publishedAt")
            if not published_raw:
                skipped_records.append({"video_id": vid_id, "reason": "MISSING_PUBLISHED_AT"})
                continue
            pub = datetime.fromisoformat(published_raw.replace("Z", "+00:00"))
            hours_old = max((now - pub).total_seconds() / 3600, 1)
            days_old = max(hours_old / 24, 0.1)
            views = int(stats.get("viewCount", 0))
            likes = int(stats.get("likeCount", 0))
            comment_count = int(stats.get("commentCount", 0))
            duration_seconds, duration_raw, duration_warning = safe_video_duration(content_details)
            results.append({
                "video_id": vid_id,
                "title": snippet.get("title", ""),
                "published_at": published_raw,
                "days_old": int(days_old),
                "views": views,
                "likes": likes,
                "comment_count": comment_count,
                "vhsp": round(views / hours_old, 1),
                "daily_views": int(views / days_old),
                "outlier_score": round(views / channel_avg, 2) if channel_avg > 0 else 0,
                # Raw ISO 8601 string preserved exactly as YouTube returned it
                # (never dropped/zeroed), plus a parsed seconds value that is
                # null — not 0 — when it could not be parsed.
                "duration": duration_raw,
                "duration_seconds": duration_seconds,
                "duration_warning": duration_warning,
                "within_28_days": int(days_old) <= 28,
                "thumbnail_url": get_thumbnail(snippet, vid_id),
                "video_url": f"https://www.youtube.com/watch?v={vid_id}"
            })
        except Exception as e:
            # Never let one bad record take the rest of the channel down with it.
            skipped_records.append({"video_id": v.get("id", "UNKNOWN"), "reason": f"PARSE_ERROR: {type(e).__name__}: {e}"})
            continue

    if sort_by == "popular":
        results.sort(key=lambda x: x["views"], reverse=True)

    # Calculate baseline pace — median daily_views of last 10 videos (by publish date)
    by_date = sorted(results, key=lambda x: x["published_at"], reverse=True)
    baseline_videos = by_date[:10]
    baseline_daily_views_list = [v["daily_views"] for v in baseline_videos if v["daily_views"] > 0]
    baseline_pace = median(baseline_daily_views_list) if baseline_daily_views_list else 0

    # Add relative_pace and momentum_band to each video
    for v in results:
        if baseline_pace > 0:
            v["relative_pace"] = round(v["daily_views"] / baseline_pace, 2)
        else:
            v["relative_pace"] = 0
        v["momentum_band"] = calc_momentum_band(v["relative_pace"])

    return {
        "channel_id": ch_item["id"],
        "channel_title": channel_title,
        "subscribers": subscribers,
        "channel_avg_views": channel_avg,
        "baseline_pace": int(baseline_pace),
        "baseline_note": "Median daily views of last 10 videos",
        "total_fetched": len(all_vid_items),
        "returned_count": len(results),
        "skipped_count": len(skipped_records),
        "skipped_records": skipped_records,
        "pagination_incomplete": pagination_incomplete,
        "failed_page_token": failed_page_token,
        "coverage_status": "complete" if not (skipped_records or pagination_incomplete) else "partial",
        "videos": results
    }

async def tool_get_channel_outliers(channel_id: str, min_outlier_score: float = 2.0, within_days: int = 28, max_videos: int = 50) -> dict:
    data = await tool_get_channel_videos(channel_id=channel_id, sort_by="newest", max_results=max_videos)
    if "error" in data:
        return data
    channel_avg = data.get("channel_avg_views", 0)
    subscribers = data.get("subscribers", 0)
    channel_title = data.get("channel_title", "")
    baseline_pace = data.get("baseline_pace", 0)
    cutoff = datetime.now(timezone.utc) - timedelta(days=within_days)
    outliers = []
    for v in data.get("videos", []):
        pub = datetime.fromisoformat(v["published_at"].replace("Z", "+00:00"))
        if pub >= cutoff and v["outlier_score"] >= min_outlier_score:
            outliers.append(v)
    outliers.sort(key=lambda x: x["outlier_score"], reverse=True)
    return {
        "channel_id": data.get("channel_id", channel_id),
        "channel_title": channel_title,
        "subscribers": subscribers,
        "channel_avg_views": channel_avg,
        "baseline_pace": baseline_pace,
        "outlier_threshold": min_outlier_score,
        "within_days": within_days,
        "outliers_found": len(outliers),
        "outliers": outliers
    }

async def tool_search_youtube(query: str, published_after_days: int = 28, max_results: int = 25, min_duration: str = "medium") -> dict:
    pub_after = (datetime.now(timezone.utc) - timedelta(days=published_after_days)).strftime("%Y-%m-%dT%H:%M:%SZ")
    results = await yt_get("search", {
        "part": "snippet",
        "q": query,
        "type": "video",
        "publishedAfter": pub_after,
        "maxResults": min(max_results, 50),
        "order": "viewCount",
        "videoDuration": min_duration
    })
    video_ids = [i["id"]["videoId"] for i in results.get("items", [])]
    if not video_ids:
        return {"query": query, "results": []}
    vids = await yt_get("videos", {"part": "statistics,contentDetails", "id": ",".join(video_ids)})
    stats_map = {v["id"]: v for v in vids.get("items", [])}
    now = datetime.now(timezone.utc)
    output = []
    for item in results.get("items", []):
        vid_id = item["id"]["videoId"]
        stats = stats_map.get(vid_id, {}).get("statistics", {})
        pub = datetime.fromisoformat(item["snippet"]["publishedAt"].replace("Z", "+00:00"))
        hours_old = max((now - pub).total_seconds() / 3600, 1)
        views = int(stats.get("viewCount", 0))
        duration_seconds, duration_raw, duration_warning = safe_video_duration(
            stats_map.get(vid_id, {}).get("contentDetails")
        )
        output.append({
            "video_id": vid_id,
            "title": item["snippet"]["title"],
            "channel_id": item["snippet"]["channelId"],
            "channel_title": item["snippet"]["channelTitle"],
            "published_at": item["snippet"]["publishedAt"],
            "views": views,
            "vhsp": round(views / hours_old, 1),
            "likes": int(stats.get("likeCount", 0)),
            "comment_count": int(stats.get("commentCount", 0)),
            "duration": duration_raw,
            "duration_seconds": duration_seconds,
            "duration_warning": duration_warning,
            "thumbnail_url": get_thumbnail(item["snippet"], vid_id),
            "video_url": f"https://www.youtube.com/watch?v={vid_id}"
        })
    output.sort(key=lambda x: x["views"], reverse=True)
    return {"query": query, "results": output}

async def tool_get_video_comments(video_id: str, min_likes: int = 10, max_results: int = 100) -> dict:
    try:
        data = await yt_get("commentThreads", {"part": "snippet", "videoId": video_id, "maxResults": min(max_results, 100), "order": "relevance"})
    except Exception:
        return {"video_id": video_id, "error": "Comments disabled or unavailable", "comments": []}
    comments = []
    for item in data.get("items", []):
        c = item["snippet"]["topLevelComment"]["snippet"]
        likes = c.get("likeCount", 0)
        if likes >= min_likes:
            comments.append({"comment_id": item["id"], "text": c["textDisplay"], "likes": likes, "published_at": c["publishedAt"], "author": c["authorDisplayName"]})
    comments.sort(key=lambda x: x["likes"], reverse=True)
    return {"video_id": video_id, "min_likes_filter": min_likes, "qualifying_comments": len(comments), "comments": comments}

async def tool_get_video_details(video_id: str) -> dict:
    data = await yt_get("videos", {"part": "statistics,snippet,contentDetails", "id": video_id})
    items = data.get("items", [])
    if not items:
        return {"error": "Video not found"}
    v = items[0]
    pub = datetime.fromisoformat(v["snippet"]["publishedAt"].replace("Z", "+00:00"))
    now = datetime.now(timezone.utc)
    hours_old = max((now - pub).total_seconds() / 3600, 1)
    views = int(v["statistics"].get("viewCount", 0))
    tags = v["snippet"].get("tags", [])
    duration_seconds, duration_raw, duration_warning = safe_video_duration(v.get("contentDetails"))
    return {
        "video_id": video_id,
        "title": v["snippet"]["title"],
        "channel_id": v["snippet"]["channelId"],
        "channel_title": v["snippet"]["channelTitle"],
        "published_at": v["snippet"]["publishedAt"],
        "views": views,
        "likes": int(v["statistics"].get("likeCount", 0)),
        "comments": int(v["statistics"].get("commentCount", 0)),
        "duration": duration_raw,
        "duration_seconds": duration_seconds,
        "duration_warning": duration_warning,
        "vhsp": round(views / hours_old, 1),
        "hours_old": int(hours_old),
        "tags": tags,
        "thumbnail_url": get_thumbnail(v["snippet"], video_id),
        "video_url": f"https://www.youtube.com/watch?v={video_id}"
    }

async def tool_keyword_research(keyword: str, max_suggestions: int = 8) -> dict:
    # Step 1: YouTube Autocomplete — free, no API key needed
    autocomplete_url = "https://suggestqueries.google.com/complete/search"
    suggestions = []
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            r = await client.get(autocomplete_url, params={
                "client": "youtube",
                "ds": "yt",
                "q": keyword,
                "hl": "en"
            }, headers={"User-Agent": "Mozilla/5.0"})
            raw = r.text
            start = raw.find("[")
            end = raw.rfind("]") + 1
            if start != -1:
                data = json.loads(raw[start:end])
                if len(data) > 1 and isinstance(data[1], list):
                    for item in data[1][:max_suggestions]:
                        if isinstance(item, list) and item:
                            suggestions.append(item[0])
    except Exception:
        suggestions = []

    # Step 2: Competition count + top views for main keyword
    competition_count = 0
    top_views = []
    data_unavailable = False
    unavailable_reason = None
    try:
        search_data = await yt_get("search", {
            "part": "snippet",
            "q": keyword,
            "type": "video",
            "maxResults": 10,
            "order": "relevance",
            "videoDuration": "medium"
        })
        video_ids = [i["id"]["videoId"] for i in search_data.get("items", [])]
        competition_count = search_data.get("pageInfo", {}).get("totalResults", 0)
        if video_ids:
            vids = await yt_get("videos", {"part": "statistics", "id": ",".join(video_ids)})
            views_list = [int(v["statistics"].get("viewCount", 0)) for v in vids.get("items", [])]
            views_list.sort(reverse=True)
            top_views = views_list[:3]
    except Exception as e:
        # IMPORTANT: a failed API call must never be reported as "0 competition" /
        # "0 views" — that reads as a real, favorable result when it's actually
        # missing data. Surface it as unavailable instead.
        data_unavailable = True
        unavailable_reason = str(e)

    # Step 3: Score calculation — skipped entirely if the API call failed,
    # since a fabricated score from missing data is worse than no score.
    if data_unavailable:
        return {
            "keyword": keyword,
            "autocomplete_suggestions": suggestions,
            "competition": {"total_videos": None, "level": "UNAVAILABLE"},
            "demand": {"top_3_video_views": [], "avg_top_views": None, "level": "UNAVAILABLE"},
            "keyword_score": None,
            "grade": "UNAVAILABLE",
            "data_unavailable": True,
            "reason": unavailable_reason,
            "interpretation": (
                "Competition/demand data could NOT be retrieved from the YouTube API "
                "(see 'reason'). Do NOT treat this as a low-competition or low-demand "
                "result — it means the data is missing, not that the keyword is easy. "
                "Only autocomplete_suggestions above is reliable right now."
            )
        }

    avg_top_views = sum(top_views) / len(top_views) if top_views else 0
    if avg_top_views >= 1_000_000:
        demand = "HIGH"
        demand_pts = 40
    elif avg_top_views >= 200_000:
        demand = "MEDIUM"
        demand_pts = 25
    elif avg_top_views >= 50_000:
        demand = "LOW-MEDIUM"
        demand_pts = 15
    else:
        demand = "LOW"
        demand_pts = 5

    if competition_count < 1000:
        competition = "LOW"
        comp_pts = 40
    elif competition_count < 10000:
        competition = "MEDIUM"
        comp_pts = 25
    elif competition_count < 100000:
        competition = "HIGH"
        comp_pts = 10
    else:
        competition = "VERY HIGH"
        comp_pts = 0

    total_score = demand_pts + comp_pts
    if total_score >= 65:
        grade = "STRONG"
    elif total_score >= 40:
        grade = "MODERATE"
    else:
        grade = "WEAK"

    return {
        "keyword": keyword,
        "autocomplete_suggestions": suggestions,
        "competition": {"total_videos": competition_count, "level": competition},
        "demand": {"top_3_video_views": top_views, "avg_top_views": int(avg_top_views), "level": demand},
        "keyword_score": total_score,
        "grade": grade,
        "data_unavailable": False,
        "interpretation": f"Demand: {demand} | Competition: {competition} | Score: {total_score}/80"
    }

async def tool_generate_titles(topic: str, niche: str = "documentary", max_titles: int = 10) -> dict:
    import re
    max_titles = min(max_titles, 15)

    # Step 1: Search YouTube for this topic — get top performing videos
    search_data = await yt_get("search", {
        "part": "snippet",
        "q": topic,
        "type": "video",
        "maxResults": 15,
        "order": "viewCount",
        "videoDuration": "medium"
    })
    video_ids = [i["id"]["videoId"] for i in search_data.get("items", [])]

    top_titles = []
    top_tags = []
    if video_ids:
        vids = await yt_get("videos", {"part": "statistics,snippet", "id": ",".join(video_ids)})
        for v in vids.get("items", []):
            views = int(v["statistics"].get("viewCount", 0))
            title = v["snippet"]["title"]
            tags = v["snippet"].get("tags", [])
            top_titles.append({"title": title, "views": views})
            top_tags.extend(tags[:5])  # top 5 tags per video

    top_titles.sort(key=lambda x: x["views"], reverse=True)

    # Step 2: Analyze patterns in top titles
    all_titles_text = " ".join([t["title"] for t in top_titles])
    patterns_found = {
        "has_numbers": bool(re.search(r'\d+', all_titles_text)),
        "has_questions": any(t["title"].strip().endswith("?") or t["title"].lower().startswith(("why", "how", "what", "who")) for t in top_titles),
        "has_superlatives": any(word in all_titles_text.lower() for word in ["most", "worst", "deadliest", "biggest", "greatest", "richest", "dangerous"]),
        "has_emotional": any(word in all_titles_text.lower() for word in ["shocking", "untold", "incredible", "insane", "unbelievable", "terrifying", "dark", "secret", "hidden"]),
        "has_names": True,  # topic itself is usually a name
        "avg_title_length": round(sum(len(t["title"]) for t in top_titles) / max(len(top_titles), 1)),
    }

    # Step 3: Get autocomplete data for the topic
    suggestions = []
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            r = await client.get("https://suggestqueries.google.com/complete/search", params={
                "client": "youtube", "ds": "yt", "q": topic, "hl": "en"
            }, headers={"User-Agent": "Mozilla/5.0"})
            raw = r.text
            start = raw.find("[")
            end = raw.rfind("]") + 1
            if start != -1:
                data = json.loads(raw[start:end])
                if len(data) > 1 and isinstance(data[1], list):
                    for item in data[1][:8]:
                        if isinstance(item, list) and item:
                            suggestions.append(item[0])
    except Exception:
        pass

    # Step 4: Generate titles using proven formulas
    # Extract useful fragments from autocomplete
    angle_words = []
    for s in suggestions:
        # Get the part after the topic name
        remainder = s.lower().replace(topic.lower(), "").strip()
        if remainder and len(remainder) > 2:
            angle_words.append(remainder)

    # Title formula templates — organized by type.
    # Two sets, chosen by whether `topic` looks like a NAMED SUBJECT (a person,
    # criminal, soldier — "caught", "wanted", "got away with it" make sense) or
    # a GENERAL TOPIC PHRASE (a niche/category like "wilderness survival
    # stories", "toddler sleep habits" — those same templates produce broken
    # grammar, e.g. "Why wilderness survival stories Was Impossible to Catch").
    # Detect via generic category/plural words that a person's name would not contain.
    _GENERIC_TOPIC_WORDS = {
        "stories", "story", "tips", "tip", "guide", "guides", "secrets", "secret",
        "hacks", "hack", "mistakes", "mistake", "psychology", "method", "methods",
        "ideas", "idea", "facts", "fact", "myths", "myth", "truth", "lessons",
        "lesson", "rules", "rule", "tricks", "trick", "habits", "habit", "ways",
        "signs", "sign", "reasons", "reason", "tools", "strategies", "strategy",
    }
    is_person_subject = not any(w in _GENERIC_TOPIC_WORDS for w in topic.lower().split())

    # BUG FIX (found via live smoke test 2026-12-13): the person/phrase check
    # above only looks for generic CATEGORY nouns ("stories", "tips") — it
    # never caught a scenario/action phrase like "surviving a blizzard alone"
    # for a "wilderness horror" niche, which has no generic-topic word in it
    # and so was wrongly treated as a crime subject's NAME, producing
    # grammar-broken crime-documentary titles ("Why surviving a blizzard
    # alone Was Impossible to Catch"). The niche itself is a much stronger,
    # already-supplied signal than guessing from the topic string — use it
    # first, and keep the old topic-shape heuristic only for a niche this
    # doesn't recognize.
    niche_lower = niche.lower()

    def _niche_category(n: str) -> str:
        if any(w in n for w in ("wilderness", "survival", "horror", "outdoor", "disaster", "apocalyp")):
            return "survival_horror"
        if any(w in n for w in ("crime", "criminal", "cartel", "heist", "mafia", "fraud")):
            return "crime"
        if any(w in n for w in ("business", "finance", "money", "invest", "entrepreneur", "acqui")):
            return "business"
        if any(w in n for w in ("psychology", "behavioral", "behavioural", "mental", "emotion", "parent", "toddler", "baby")):
            return "psychology"
        return "unspecified"

    niche_category = _niche_category(niche_lower)

    if niche_category == "survival_horror":
        formulas = [
            {"type": "stakes", "template": f"{topic.capitalize()}: What It Really Takes to Survive", "score": 77},
            {"type": "stakes", "template": f"Could You Survive {topic}?", "score": 75},
            {"type": "fear", "template": f"The Terrifying Truth About {topic}", "score": 78},
            {"type": "fear", "template": f"{topic.capitalize()} — The Night Everything Went Wrong", "score": 74},
            {"type": "mystery", "template": f"Why {topic} Is More Dangerous Than You Think", "score": 73},
            {"type": "survival_tips", "template": f"How to Survive {topic}", "score": 70},
            {"type": "emotional", "template": f"{topic.capitalize()}: The Story That Will Keep You Up at Night", "score": 76},
            {"type": "shocking_fact", "template": f"What Really Happens When You Try {topic}", "score": 72},
            {"type": "emotional", "template": f"The Darkest Truth About {topic}", "score": 75},
        ]
    elif niche_category == "business":
        formulas = [
            {"type": "shocking_fact", "template": f"The Truth About {topic} Nobody Talks About", "score": 75},
            {"type": "mystery", "template": f"Why {topic} Actually Works (Or Doesn't)", "score": 76},
            {"type": "superlative", "template": f"The Best {topic} You've Never Heard Of", "score": 72},
            {"type": "number", "template": f"5 Things About {topic} Nobody Tells You", "score": 71},
            {"type": "role_reveal", "template": f"{topic}, Explained", "score": 65},
            {"type": "emotional", "template": f"The Hidden Truth Behind {topic}", "score": 75},
            {"type": "shocking_fact", "template": f"How {topic} Actually Makes Money", "score": 74},
        ]
    elif niche_category == "psychology":
        formulas = [
            {"type": "shocking_fact", "template": f"The Truth About {topic} Nobody Talks About", "score": 75},
            {"type": "mystery", "template": f"Why {topic} Happens (The Real Reason)", "score": 76},
            {"type": "role_reveal", "template": f"{topic}, Explained", "score": 67},
            {"type": "emotional", "template": f"The Hidden Truth Behind {topic}", "score": 75},
            {"type": "shocking_fact", "template": f"What {topic} Really Means", "score": 73},
            {"type": "number", "template": f"5 Signs of {topic} Most People Miss", "score": 71},
        ]
    elif niche_category == "crime" or (niche_category == "unspecified" and is_person_subject):
        formulas = [
            # FORMULA 1: Name + Shocking Fact
            {"type": "shocking_fact", "template": f"{topic} — The Story No One Tells You", "score": 75},
            {"type": "shocking_fact", "template": f"The Untold Story of {topic}", "score": 72},
            {"type": "shocking_fact", "template": f"{topic} — What Really Happened", "score": 70},

            # FORMULA 2: Why/How Mystery
            {"type": "mystery", "template": f"Why {topic} Was Impossible to Catch", "score": 78},
            {"type": "mystery", "template": f"How {topic} Got Away With It for So Long", "score": 76},
            {"type": "mystery", "template": f"Why Nobody Could Stop {topic}", "score": 74},

            # FORMULA 3: Superlative + Niche
            {"type": "superlative", "template": f"The Most Dangerous {niche.split()[0].title()} in History — {topic}", "score": 73},
            {"type": "superlative", "template": f"{topic} — The {niche.split()[0].title()} That Shocked the World", "score": 71},

            # FORMULA 4: Number + Extreme
            {"type": "number", "template": f"{topic} — The Rise and Fall of a Criminal Empire", "score": 69},
            {"type": "number", "template": f"Inside {topic}'s Secret World", "score": 67},

            # FORMULA 5: Role Reveal / Identity
            {"type": "role_reveal", "template": f"Who Was {topic}? The Full Story", "score": 65},
            {"type": "role_reveal", "template": f"{topic} — From Nobody to the Most Wanted", "score": 74},

            # FORMULA 6: Emotional hook
            {"type": "emotional", "template": f"The Dark Truth About {topic}", "score": 77},
            {"type": "emotional", "template": f"{topic} — The Story That Will Change How You Think", "score": 68},
            {"type": "emotional", "template": f"The Real {topic} — What History Books Don't Tell You", "score": 76},
        ]
    else:
        formulas = [
            # FORMULA 1: Shocking Fact
            {"type": "shocking_fact", "template": f"The Truth About {topic} Nobody Talks About", "score": 75},
            {"type": "shocking_fact", "template": f"{topic}: What They Don't Tell You", "score": 74},
            {"type": "shocking_fact", "template": f"{topic} — What Really Happens", "score": 70},

            # FORMULA 2: Why/How Mystery
            {"type": "mystery", "template": f"Why {topic} Actually Work (Or Don't)", "score": 76},
            {"type": "mystery", "template": f"How {topic} Can Change Everything", "score": 73},

            # FORMULA 3: Superlative + Niche
            {"type": "superlative", "template": f"The Best {topic} You've Never Heard Of", "score": 72},
            {"type": "superlative", "template": f"{topic} That Actually Work, According to {niche.split()[0].title()}", "score": 69},

            # FORMULA 4: Number + List
            {"type": "number", "template": f"5 {topic} That Actually Work", "score": 71},
            {"type": "number", "template": f"7 {topic} Most People Get Wrong", "score": 70},

            # FORMULA 5: Explainer / Identity
            {"type": "role_reveal", "template": f"{topic}, Explained", "score": 65},
            {"type": "role_reveal", "template": f"Everything You Need to Know About {topic}", "score": 66},

            # FORMULA 6: Emotional hook
            {"type": "emotional", "template": f"The Dark Side of {topic}", "score": 77},
            {"type": "emotional", "template": f"{topic} — What Science Actually Says", "score": 73},
            {"type": "emotional", "template": f"The Hidden Truth Behind {topic}", "score": 75},
        ]

    # Add autocomplete-powered titles
    for angle in angle_words[:3]:
        formulas.append({
            "type": "autocomplete",
            "template": f"{topic} {angle.title()}",
            "score": 60
        })

    # Boost scores based on patterns found in top videos
    for f in formulas:
        if f["type"] == "number" and patterns_found["has_numbers"]:
            f["score"] += 5
        if f["type"] == "mystery" and patterns_found["has_questions"]:
            f["score"] += 5
        if f["type"] == "superlative" and patterns_found["has_superlatives"]:
            f["score"] += 5
        if f["type"] == "emotional" and patterns_found["has_emotional"]:
            f["score"] += 5
        # Penalize if title is too long (>70 chars)
        if len(f["template"]) > 70:
            f["score"] -= 5
        # Bonus for optimal length (40-65 chars)
        if 40 <= len(f["template"]) <= 65:
            f["score"] += 3

    # Sort by score and take top N
    formulas.sort(key=lambda x: x["score"], reverse=True)
    generated = formulas[:max_titles]

    # Assign grades
    for g in generated:
        if g["score"] >= 75:
            g["grade"] = "A"
        elif g["score"] >= 65:
            g["grade"] = "B"
        elif g["score"] >= 55:
            g["grade"] = "C"
        else:
            g["grade"] = "D"

    return {
        "topic": topic,
        "niche": niche,
        "titles_generated": len(generated),
        "generated_titles": [
            {
                "title": g["template"],
                "type": g["type"],
                "score": g["score"],
                "grade": g["grade"],
                "char_count": len(g["template"])
            }
            for g in generated
        ],
        "analysis": {
            "top_youtube_titles": top_titles[:5],
            "patterns_found": patterns_found,
            "autocomplete_angles": suggestions,
            "top_tags_from_competitors": list(set(top_tags))[:15]
        },
        "tip": "Grade A titles use patterns proven to get clicks in your niche. Combine the best title with a matching thumbnail for maximum CTR."
    }

# ─── DEV-07/DEV-08: structured transcript errors (MT-04) ────────────────────
# A single bare "except: pass" per provider used to throw away exactly the
# information needed to diagnose a 403 (status code, provider, reason) and
# made every failure look identical to the client. This classifies each
# provider's failure into one of a small set of STABLE outcome codes, and
# never retries a PERMANENT classification (FORBIDDEN / NO_CAPTIONS) against
# the same provider — only a genuinely different, permitted provider is
# tried next, and only for this one video.
TRANSCRIPT_OUTCOMES = ("FORBIDDEN", "NO_CAPTIONS", "RESTRICTED", "RATE_LIMITED", "PAYMENT_REQUIRED", "TRANSIENT_ERROR", "UNKNOWN_ERROR")


def _classify_http_transcript_failure(status_code: int, body_text: str = "") -> str:
    """Sanitized classification — never includes the request URL/key."""
    if status_code == 402:
        return "PAYMENT_REQUIRED"
    if status_code in (401, 403):
        return "FORBIDDEN"
    if status_code == 404:
        return "NO_CAPTIONS"
    if status_code == 429:
        return "RATE_LIMITED"
    if status_code in (500, 502, 503, 504):
        return "TRANSIENT_ERROR"
    return "UNKNOWN_ERROR"


def _classify_library_exception(exc: Exception) -> str:
    name = type(exc).__name__
    # youtube_transcript_api's own exception names (library versions differ
    # on exact message text, so classify by exception class name, same
    # approach the dashboard repo's transcript.py already uses).
    if name in ("RequestBlocked", "IpBlocked", "YouTubeRequestFailed"):
        return "FORBIDDEN"
    if name in ("TranscriptsDisabled", "NoTranscriptFound", "VideoUnavailable", "AgeRestricted"):
        return "NO_CAPTIONS"
    if name in ("TooManyRequests",):
        return "RATE_LIMITED"
    if name in ("CouldNotRetrieveTranscript",):
        return "RESTRICTED"
    return "UNKNOWN_ERROR"


async def tool_get_video_transcript(video_id: str, language: str = "en") -> dict:
    attempts = []  # sanitized trace: provider, outcome, http_status — never keys/secrets

    # METHOD 1: TranscriptAPI.com — rotates across every configured key
    for api_key in TRANSCRIPT_API_KEYS.all_for_retry():
        try:
            async with httpx.AsyncClient(timeout=30) as client:
                r = await client.get(
                    "https://transcriptapi.com/api/v2/youtube/transcript",
                    params={"video_url": video_id, "send_metadata": "true"},
                    headers={"Authorization": f"Bearer {api_key}"}
                )
                if r.status_code == 200:
                    data = r.json()
                    segments = data.get("segments", data.get("transcript", []))
                    if isinstance(segments, list) and len(segments) > 0:
                        texts = []
                        for seg in segments:
                            if isinstance(seg, dict):
                                texts.append(seg.get("text", ""))
                            elif isinstance(seg, str):
                                texts.append(seg)
                        full_text = " ".join(t for t in texts if t)
                        if len(full_text) > 50:
                            return {
                                "video_id": video_id,
                                "status": "FULL",
                                "language": language,
                                "track": {"generated": None, "translated_from": None},
                                "total_segments": len(segments),
                                "full_transcript": full_text,
                                "source": "transcriptapi.com",
                                "proxy_used": False,
                                "attempts": attempts,
                            }
                        attempts.append({"provider": "transcriptapi.com", "http_status": 200, "outcome": "RESTRICTED", "note": "Response had no usable text (<=50 chars) — treating as partial/unusable, not a transcript."})
                        break  # a 200 with empty content isn't a key problem — don't burn other keys on it
                    elif isinstance(data, dict) and data.get("content"):
                        return {
                            "video_id": video_id,
                            "status": "FULL",
                            "language": language,
                            "track": {"generated": None, "translated_from": None},
                            "full_transcript": data["content"],
                            "source": "transcriptapi.com",
                            "proxy_used": False,
                            "attempts": attempts,
                        }
                    else:
                        attempts.append({"provider": "transcriptapi.com", "http_status": 200, "outcome": "NO_CAPTIONS"})
                        break
                else:
                    outcome = _classify_http_transcript_failure(r.status_code)
                    attempts.append({"provider": "transcriptapi.com", "http_status": r.status_code, "outcome": outcome})
                    if outcome == "PAYMENT_REQUIRED":
                        TRANSCRIPT_API_KEYS.mark_exhausted(api_key)
                        continue  # this key's credits are gone — try the next configured key
                    if outcome == "RATE_LIMITED":
                        TRANSCRIPT_API_KEYS.mark_rate_limited(api_key)
                        continue
                    break  # FORBIDDEN/NO_CAPTIONS/etc is about this video, not this key — don't retry other keys
        except Exception as e:
            attempts.append({"provider": "transcriptapi.com", "http_status": None, "outcome": "TRANSIENT_ERROR", "exception": type(e).__name__})
            break

    # METHOD 2: Supadata.ai — rotates across every configured key
    for api_key in SUPADATA_KEYS.all_for_retry():
        try:
            video_url = f"https://www.youtube.com/watch?v={video_id}"
            params = {"url": video_url, "text": "true"}
            if language and language != "en":
                params["lang"] = language
            async with httpx.AsyncClient(timeout=30) as client:
                r = await client.get(
                    "https://api.supadata.ai/v1/transcript",
                    params=params,
                    headers={"x-api-key": api_key}
                )
                if r.status_code == 200:
                    data = r.json()
                    content = data.get("content", "")
                    if content and len(content) > 50:
                        return {
                            "video_id": video_id,
                            "status": "FULL",
                            "language": data.get("lang", language),
                            "track": {"generated": None, "translated_from": None},
                            "full_transcript": content,
                            "available_languages": data.get("availableLangs", []),
                            "source": "supadata.ai",
                            "proxy_used": False,
                            "attempts": attempts,
                        }
                    attempts.append({"provider": "supadata.ai", "http_status": 200, "outcome": "NO_CAPTIONS"})
                    break
                else:
                    outcome = _classify_http_transcript_failure(r.status_code)
                    attempts.append({"provider": "supadata.ai", "http_status": r.status_code, "outcome": outcome})
                    if outcome == "PAYMENT_REQUIRED":
                        SUPADATA_KEYS.mark_exhausted(api_key)
                        continue
                    if outcome == "RATE_LIMITED":
                        SUPADATA_KEYS.mark_rate_limited(api_key)
                        continue
                    break
        except Exception as e:
            attempts.append({"provider": "supadata.ai", "http_status": None, "outcome": "TRANSIENT_ERROR", "exception": type(e).__name__})
            break

    # METHOD 3: youtube-transcript-api library with optional proxy
    try:
        from youtube_transcript_api import YouTubeTranscriptApi
        from youtube_transcript_api.proxies import WebshareProxyConfig, GenericProxyConfig

        if WEBSHARE_USER and WEBSHARE_PASS:
            proxy_config = WebshareProxyConfig(proxy_username=WEBSHARE_USER, proxy_password=WEBSHARE_PASS)
            api = YouTubeTranscriptApi(proxy_config=proxy_config)
        elif PROXY_URL:
            proxy_config = GenericProxyConfig(http_url=PROXY_URL, https_url=PROXY_URL)
            api = YouTubeTranscriptApi(proxy_config=proxy_config)
        else:
            api = YouTubeTranscriptApi()

        transcript = await asyncio.to_thread(api.fetch, video_id, languages=[language, "en"])
        segments = []
        for snippet in transcript:
            text = snippet.text if hasattr(snippet, 'text') else snippet.get('text', '')
            start = snippet.start if hasattr(snippet, 'start') else snippet.get('start', 0)
            duration = snippet.duration if hasattr(snippet, 'duration') else snippet.get('duration', 0)
            segments.append({"text": text, "start": round(start, 1), "duration": round(duration, 1)})
        full_text = " ".join([s["text"] for s in segments])
        is_generated = getattr(transcript, "is_generated", None)
        track_language = getattr(transcript, "language_code", language)
        return {
            "video_id": video_id,
            "status": "FULL",
            "language": track_language,
            "track": {"generated": is_generated, "translated_from": None},
            "total_segments": len(segments),
            "full_transcript": full_text,
            "segments": segments[:200],
            "source": "youtube-transcript-api",
            "proxy_used": "webshare" if (WEBSHARE_USER and WEBSHARE_PASS) else bool(PROXY_URL),
            "attempts": attempts,
        }
    except Exception as e:
        outcome = _classify_library_exception(e)
        attempts.append({"provider": "youtube-transcript-api", "http_status": None, "outcome": outcome, "exception": type(e).__name__})

    # Every provider failed — return a STRUCTURED failure, not a vague string.
    # The summary message now reflects EVERY distinct outcome actually seen
    # (e.g. one provider out of credits + another rate-limited + a third
    # IP-blocked), instead of collapsing mixed failures into one outcome's
    # generic wording (the fix-sheet smoke test caught this: a 402 + a 429
    # were both being described as "401/403 or an IP block").
    final_outcome = next((a["outcome"] for a in reversed(attempts) if a["outcome"] != "UNKNOWN_ERROR"), (attempts[-1]["outcome"] if attempts else "UNKNOWN_ERROR"))
    PER_PROVIDER_REASON = {
        "FORBIDDEN": "refused the request (401/403 or an IP/request block — commonly YouTube blocking datacenter/cloud IPs)",
        "NO_CAPTIONS": "found no captions/transcript for this video",
        "RESTRICTED": "responded but returned no usable transcript content",
        "RATE_LIMITED": "hit its rate limit",
        "PAYMENT_REQUIRED": "has no credits left on the configured key (HTTP 402)",
        "TRANSIENT_ERROR": "had a transient failure (timeout/5xx)",
        "UNKNOWN_ERROR": "failed for an unclassified reason",
    }
    distinct_outcomes = {a["outcome"] for a in attempts}
    if not attempts:
        error_message = "No transcript provider is configured on the server."
    elif len(distinct_outcomes) == 1:
        only = next(iter(distinct_outcomes))
        error_message = f"Every configured provider {PER_PROVIDER_REASON.get(only, 'failed')}. No automatic retry was made against a provider that failed this way."
    else:
        per_provider_lines = [f"{a['provider']} {PER_PROVIDER_REASON.get(a['outcome'], 'failed')} (HTTP {a['http_status']})" for a in attempts]
        error_message = "Providers failed for DIFFERENT reasons, not all the same: " + "; ".join(per_provider_lines) + ". Fix each separately — see 'attempts' for detail."
    return {
        "video_id": video_id,
        "status": "ERROR",
        "outcome": final_outcome,
        "distinct_outcomes": sorted(distinct_outcomes),
        "error": error_message,
        "attempts": attempts,
        "providers_tried": [a["provider"] for a in attempts],
        "source": "all methods failed",
    }

async def call_tool(name: str, arguments: dict) -> Any:
    if name == "get_channel_stats":
        return await tool_get_channel_stats(**arguments)
    elif name == "get_channel_videos":
        return await tool_get_channel_videos(**arguments)
    elif name == "get_channel_outliers":
        return await tool_get_channel_outliers(**arguments)
    elif name == "search_youtube":
        return await tool_search_youtube(**arguments)
    elif name == "get_video_comments":
        return await tool_get_video_comments(**arguments)
    elif name == "get_video_details":
        return await tool_get_video_details(**arguments)
    elif name == "yt_keyword_research":
        return await tool_keyword_research(**arguments)
    elif name == "yt_generate_titles":
        return await tool_generate_titles(**arguments)
    elif name == "yt_get_video_transcript":
        return await tool_get_video_transcript(**arguments)
    elif name in RESEARCH_TOOL_NAMES:
        return await handle_research_tool(name, arguments)
    else:
        return {"error": f"Unknown tool: {name}"}

# ─── MCP SSE ENDPOINTS ───────────────────────────────────────────────────────

def make_event(data: dict) -> str:
    return f"data: {json.dumps(data)}\n\n"

@app.get("/sse")
async def sse_endpoint(request: Request):
    async def event_stream():
        session_id = str(uuid.uuid4())
        yield make_event({
            "jsonrpc": "2.0",
            "method": "sse/endpoint",
            "params": {"uri": f"/messages?sessionId={session_id}"}
        })
        while True:
            if await request.is_disconnected():
                break
            await asyncio.sleep(15)
            yield ": keepalive\n\n"

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
    )

@app.post("/messages")
async def messages_endpoint(request: Request):
    body = await request.json()
    method = body.get("method")
    req_id = body.get("id")
    params = body.get("params", {})

    if method == "initialize":
        return JSONResponse({
            "jsonrpc": "2.0", "id": req_id,
            "result": {
                "protocolVersion": "2024-11-05",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "yt-research-server", "version": "4.0.0"}
            }
        })

    elif method == "tools/list":
        return JSONResponse({
            "jsonrpc": "2.0", "id": req_id,
            "result": {"tools": TOOLS}
        })

    elif method == "tools/call":
        tool_name = params.get("name")
        arguments = params.get("arguments", {})
        try:
            result = await call_tool(tool_name, arguments)
            return JSONResponse({
                "jsonrpc": "2.0", "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps(result, ensure_ascii=False)}],
                    "isError": False
                }
            })
        except Exception as e:
            return JSONResponse({
                "jsonrpc": "2.0", "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": str(e)}],
                    "isError": True
                }
            })

    elif method == "notifications/initialized":
        return JSONResponse({"jsonrpc": "2.0", "id": req_id, "result": {}})

    return JSONResponse({
        "jsonrpc": "2.0", "id": req_id,
        "error": {"code": -32601, "message": f"Method not found: {method}"}
    })

@app.post("/mcp")
async def mcp_streamable(request: Request):
    """Streamable HTTP MCP endpoint — required for ChatGPT plugin."""
    body = await request.json()
    method = body.get("method")
    req_id = body.get("id")
    params = body.get("params", {})

    if method == "initialize":
        result = {
            "protocolVersion": "2024-11-05",
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "yt-research-server", "version": "4.0.0"}
        }
    elif method == "notifications/initialized":
        result = {}
    elif method == "tools/list":
        result = {"tools": TOOLS}
    elif method == "tools/call":
        tool_name = params.get("name")
        arguments = params.get("arguments", {})
        try:
            tool_result = await call_tool(tool_name, arguments)
            result = {
                "content": [{"type": "text", "text": json.dumps(tool_result, ensure_ascii=False)}],
                "isError": False
            }
        except Exception as e:
            result = {
                "content": [{"type": "text", "text": str(e)}],
                "isError": True
            }
    else:
        return JSONResponse({
            "jsonrpc": "2.0", "id": req_id,
            "error": {"code": -32601, "message": f"Method not found: {method}"}
        })

    return JSONResponse({"jsonrpc": "2.0", "id": req_id, "result": result})


@app.get("/mcp")
async def mcp_streamable_get(request: Request):
    """GET /mcp — SSE stream for Streamable HTTP transport."""
    async def event_stream():
        yield make_event({
            "jsonrpc": "2.0",
            "method": "sse/endpoint",
            "params": {"uri": "/mcp"}
        })
        while True:
            if await request.is_disconnected():
                break
            await asyncio.sleep(15)
            yield ": keepalive\n\n"

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
    )


@app.get("/")
async def root():
    return {"status": "ok", "name": "yt-research-server", "version": "4.0.0", "protocol": "MCP Streamable HTTP + SSE", "tools": len(TOOLS), "endpoints": ["/mcp", "/sse"]}
