"""
Acceptance tests for MT-05 duration parsing (QA-26..32) and MT-04 transcript
error classification (QA-20..25). Synthetic fixtures only.
"""
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import main


# ── QA-26..28: ISO8601 parsing ──────────────────────────────────────────────
def test_qa26_parses_standard_durations():
    assert main.parse_duration_seconds("PT1H2M3S") == (3723, "PT1H2M3S", None)
    assert main.parse_duration_seconds("PT45S") == (45, "PT45S", None)
    assert main.parse_duration_seconds("PT25M33S") == (1533, "PT25M33S", None)
    assert main.parse_duration_seconds("PT1H36M4S") == (5764, "PT1H36M4S", None)


def test_qa27_missing_duration_is_none_not_zero():
    secs, raw, warning = main.safe_video_duration({})  # contentDetails present, no 'duration' key
    assert secs is None
    assert raw is None
    assert warning == "DURATION_MISSING"


def test_qa27_missing_content_details_entirely_is_none_not_crash():
    secs, raw, warning = main.safe_video_duration(None)
    assert secs is None
    assert warning == "DURATION_MISSING"


def test_qa28_malformed_duration_flagged_not_fabricated():
    secs, raw, warning = main.parse_duration_seconds("not-a-duration")
    assert secs is None
    assert raw == "not-a-duration"
    assert warning == "DURATION_UNRECOGNIZED_FORMAT"


def test_qa28_empty_string_duration():
    secs, raw, warning = main.parse_duration_seconds("")
    assert secs is None
    assert warning == "DURATION_EMPTY_OR_NOT_STRING"


def test_qa28_zero_duration_is_real_zero_not_confused_with_missing():
    # "PT0S" is a legitimate (if unusual) zero-second duration — must come back as 0, not None.
    secs, raw, warning = main.parse_duration_seconds("PT0S")
    assert secs == 0
    assert warning is None


def test_qa30_p0d_edge_case():
    # Live-stream placeholder durations sometimes come back as "P0D".
    secs, raw, warning = main.parse_duration_seconds("P0D")
    assert secs == 0
    assert warning is None


# ── QA-29/31/32: per-record isolation in tool_get_channel_videos ──────────
def test_qa29_one_bad_record_does_not_crash_whole_list(monkeypatch):
    """Reproduces the exact failure mode: a KeyError on one malformed video
    item used to take down main.tool_get_channel_videos() for the ENTIRE
    channel. This proves the fix: the bad record is skipped and reported,
    the rest of the channel's videos are still returned."""
    import asyncio

    good_item = {
        "id": "good1",
        "snippet": {"publishedAt": "2026-01-01T00:00:00Z", "title": "Good video"},
        "statistics": {"viewCount": "1000", "likeCount": "10", "commentCount": "1"},
        "contentDetails": {"duration": "PT10M0S"},
    }
    # Missing contentDetails entirely (e.g. a livestream/restricted record) —
    # this is exactly the shape that used to KeyError.
    bad_item_no_content_details = {
        "id": "bad1",
        "snippet": {"publishedAt": "2026-01-02T00:00:00Z", "title": "Bad video"},
        "statistics": {"viewCount": "500"},
        # no "contentDetails" key at all
    }
    bad_item_missing_published = {
        "id": "bad2",
        "snippet": {"title": "No publish date"},
        "statistics": {"viewCount": "10"},
        "contentDetails": {"duration": "PT5M0S"},
    }

    async def fake_yt_get(endpoint, params):
        if endpoint == "channels":
            return {"items": [{
                "id": "UCtest",
                "statistics": {"viewCount": "100000", "videoCount": "10", "subscriberCount": "5000"},
                "snippet": {"title": "Test Channel"},
                "contentDetails": {"relatedPlaylists": {"uploads": "UUtest"}},
            }]}
        if endpoint == "playlistItems":
            return {"items": [
                {"contentDetails": {"videoId": "good1"}},
                {"contentDetails": {"videoId": "bad1"}},
                {"contentDetails": {"videoId": "bad2"}},
            ]}
        if endpoint == "videos":
            return {"items": [good_item, bad_item_no_content_details, bad_item_missing_published]}
        raise AssertionError(f"unexpected endpoint {endpoint}")

    monkeypatch.setattr(main, "yt_get", fake_yt_get)

    result = asyncio.run(main.tool_get_channel_videos(channel_id="UCtest", max_results=10))

    assert "error" not in result
    assert result["total_fetched"] == 3
    # bad1 (no contentDetails at all) is NOT fatal anymore: it comes back with
    # duration_seconds=None + a typed warning instead of crashing. Only bad2
    # (missing publishedAt, which we cannot safely compute age/VHSP without)
    # is skipped.
    assert result["returned_count"] == 2
    assert result["skipped_count"] == 1
    assert result["coverage_status"] == "partial"
    ids_returned = {v["video_id"] for v in result["videos"]}
    assert ids_returned == {"good1", "bad1"}
    good = next(v for v in result["videos"] if v["video_id"] == "good1")
    assert good["duration_seconds"] == 600
    no_duration = next(v for v in result["videos"] if v["video_id"] == "bad1")
    assert no_duration["duration_seconds"] is None
    assert no_duration["duration_warning"] == "DURATION_MISSING"
    skipped_ids = {s["video_id"] for s in result["skipped_records"]}
    assert skipped_ids == {"bad2"}


def test_qa31_pagination_dedupes_ids(monkeypatch):
    import asyncio

    async def fake_yt_get(endpoint, params):
        if endpoint == "channels":
            return {"items": [{
                "id": "UCx",
                "statistics": {"viewCount": "1000", "videoCount": "2", "subscriberCount": "10"},
                "snippet": {"title": "C"},
                "contentDetails": {"relatedPlaylists": {"uploads": "UUx"}},
            }]}
        if endpoint == "playlistItems":
            if "pageToken" not in params:
                return {"items": [{"contentDetails": {"videoId": "v1"}}], "nextPageToken": "tok1"}
            return {"items": [{"contentDetails": {"videoId": "v1"}}, {"contentDetails": {"videoId": "v2"}}]}
        if endpoint == "videos":
            return {"items": [
                {"id": "v1", "snippet": {"publishedAt": "2026-01-01T00:00:00Z", "title": "A"},
                 "statistics": {"viewCount": "1"}, "contentDetails": {"duration": "PT1M0S"}},
                {"id": "v2", "snippet": {"publishedAt": "2026-01-02T00:00:00Z", "title": "B"},
                 "statistics": {"viewCount": "2"}, "contentDetails": {"duration": "PT2M0S"}},
            ]}
        raise AssertionError(endpoint)

    monkeypatch.setattr(main, "yt_get", fake_yt_get)
    result = asyncio.run(main.tool_get_channel_videos(channel_id="UCx", max_results=60))
    ids = [v["video_id"] for v in result["videos"]]
    assert ids.count("v1") == 1  # deduped despite appearing on both pages


# ── QA-20..25: transcript error classification ──────────────────────────────
def test_qa20_http_403_classified_forbidden():
    assert main._classify_http_transcript_failure(403) == "FORBIDDEN"
    assert main._classify_http_transcript_failure(401) == "FORBIDDEN"


def test_qa22_http_404_classified_no_captions():
    assert main._classify_http_transcript_failure(404) == "NO_CAPTIONS"


def test_qa23_http_429_classified_rate_limited():
    assert main._classify_http_transcript_failure(429) == "RATE_LIMITED"


def test_qa24_http_5xx_classified_transient():
    assert main._classify_http_transcript_failure(503) == "TRANSIENT_ERROR"
    assert main._classify_http_transcript_failure(500) == "TRANSIENT_ERROR"


def test_qa21_library_exception_names_classified():
    class RequestBlocked(Exception):
        pass

    class TranscriptsDisabled(Exception):
        pass

    class TooManyRequests(Exception):
        pass

    assert main._classify_library_exception(RequestBlocked()) == "FORBIDDEN"
    assert main._classify_library_exception(TranscriptsDisabled()) == "NO_CAPTIONS"
    assert main._classify_library_exception(TooManyRequests()) == "RATE_LIMITED"


def test_qa25_structured_failure_shape(monkeypatch):
    """When every provider fails, the result must be a structured object with
    a stable `outcome` code and a sanitized `attempts` trace — never a bare
    string with no classification, and never containing API keys."""
    import asyncio

    monkeypatch.setattr(main.TRANSCRIPT_API_KEYS, "all_for_retry", lambda: [])
    monkeypatch.setattr(main.SUPADATA_KEYS, "all_for_retry", lambda: [])
    monkeypatch.setattr(main, "WEBSHARE_USER", None)
    monkeypatch.setattr(main, "WEBSHARE_PASS", None)
    monkeypatch.setattr(main, "PROXY_URL", None)

    class FakeTranscriptsDisabled(Exception):
        pass
    FakeTranscriptsDisabled.__name__ = "TranscriptsDisabled"

    class FakeApi:
        def fetch(self, video_id, languages):
            raise FakeTranscriptsDisabled("no captions")

    import youtube_transcript_api as yta_module
    monkeypatch.setattr(yta_module, "YouTubeTranscriptApi", lambda *a, **kw: FakeApi())

    result = asyncio.run(main.tool_get_video_transcript("somevideo"))
    assert result["status"] == "ERROR"
    assert result["outcome"] in main.TRANSCRIPT_OUTCOMES
    assert "attempts" in result
    for a in result["attempts"]:
        assert "key" not in str(a).lower() or "api" not in str(a).lower()  # no leaked secrets in trace


def test_resolve_channel_handle_uses_forhandle_not_id(monkeypatch):
    """Fix (smoke test P1): an @handle (what every channel page shows today)
    used to get passed straight into channels.list's `id` param, which only
    accepts a real UC... id, so @MrBeast-style lookups always came back
    "Channel not found". resolve_channel must try forHandle for a non-UC-id
    reference, and must NOT burn a search.list call (100 units) doing it."""
    import asyncio

    calls = []

    async def fake_yt_get(endpoint, params):
        calls.append((endpoint, dict(params)))
        if endpoint == "channels" and params.get("forHandle") == "@MrBeast":
            return {"items": [{
                "id": "UCX6OQ3DkcsbYNE6H8uQQuVA",
                "statistics": {"viewCount": "1", "videoCount": "1", "subscriberCount": "1"},
                "snippet": {"title": "MrBeast"},
                "contentDetails": {"relatedPlaylists": {"uploads": "UU_x"}},
            }]}
        return {"items": []}

    monkeypatch.setattr(main, "yt_get", fake_yt_get)

    item = asyncio.run(main.resolve_channel("@MrBeast"))
    assert item is not None
    assert item["id"] == "UCX6OQ3DkcsbYNE6H8uQQuVA"
    assert all(ep != "search" for ep, _ in calls)
    assert any(p.get("forHandle") == "@MrBeast" for ep, p in calls if ep == "channels")


def test_resolve_channel_bare_handle_without_at_sign(monkeypatch):
    import asyncio

    async def fake_yt_get(endpoint, params):
        if endpoint == "channels" and params.get("forHandle") == "@MrBeast":
            return {"items": [{"id": "UCX6OQ3DkcsbYNE6H8uQQuVA", "statistics": {}, "snippet": {"title": "MrBeast"}, "contentDetails": {}}]}
        return {"items": []}

    monkeypatch.setattr(main, "yt_get", fake_yt_get)
    item = asyncio.run(main.resolve_channel("MrBeast"))
    assert item is not None and item["id"] == "UCX6OQ3DkcsbYNE6H8uQQuVA"


def test_resolve_channel_real_id_still_works(monkeypatch):
    import asyncio

    async def fake_yt_get(endpoint, params):
        if endpoint == "channels" and params.get("id") == "UCX6OQ3DkcsbYNE6H8uQQuVA":
            return {"items": [{"id": "UCX6OQ3DkcsbYNE6H8uQQuVA", "statistics": {}, "snippet": {"title": "MrBeast"}, "contentDetails": {}}]}
        raise AssertionError("should not fall through to forHandle for a real UC id")

    monkeypatch.setattr(main, "yt_get", fake_yt_get)
    item = asyncio.run(main.resolve_channel("UCX6OQ3DkcsbYNE6H8uQQuVA"))
    assert item is not None and item["id"] == "UCX6OQ3DkcsbYNE6H8uQQuVA"
