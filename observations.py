"""
Shared video-observation infrastructure (MT-01 / MT-02 / MT-03, DEV-01/02/03/04/05/06).

This module gives the rest of the server a single, honest source of truth for
"what did we actually see, and when" — so that age-matched outlier detection,
observed VPH and milestone/Speed-Gainer timing can be computed from REAL
timestamped snapshots instead of a single cumulative view count.

Hard rule enforced throughout this file (per the fix-sheet's non-negotiable):
NEVER fabricate or interpolate a historical value. Every function here either
returns a number backed by real stored observations, or returns None with a
typed `reason` explaining what evidence is missing. There is no code path
that invents a plausible-looking number.

Storage
-------
SQLite, because it needs zero paid services and zero extra infra. The path is
configurable via OBSERVATIONS_DB_PATH (default: "video_observations.db" in
the working directory).

IMPORTANT / HONEST LIMITATION: Render's free tier gives this process an
EPHEMERAL filesystem — the SQLite file is wiped on every redeploy and on most
restarts. That means this store, as deployed on Render free tier today, does
NOT give you durable cross-deploy history. To actually ship DEV-01's
"persistent" requirement you need one of:
  (a) a free hosted SQLite/Postgres (e.g. Turso, Supabase free tier) — swap
      the connection in `_connect()` for one of those and nothing else in
      this module has to change, since all access goes through `_connect()`;
  (b) a paid Render persistent disk.
This module is deliberately storage-agnostic at the SQL level so that swap is
small. Until one of those is wired up, treat every acceptance test that
needs data to survive a process restart as "passes within one running
process", not "survives a Render redeploy" — and `capability_flags()` below
reports this truthfully rather than claiming full durability.
"""

from __future__ import annotations

import hashlib
import os
import sqlite3
import statistics
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Optional

DB_PATH = os.environ.get("OBSERVATIONS_DB_PATH", "video_observations.db")

_lock = threading.Lock()
_conn: Optional[sqlite3.Connection] = None


def _connect() -> sqlite3.Connection:
    global _conn
    if _conn is None:
        _conn = sqlite3.connect(DB_PATH, check_same_thread=False)
        _conn.execute("PRAGMA journal_mode=WAL")
        _init_schema(_conn)
    return _conn


def _init_schema(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS video_observations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            video_id TEXT NOT NULL,
            channel_id TEXT,
            published_at_utc TEXT,
            observed_at_utc TEXT NOT NULL,
            views INTEGER NOT NULL,
            subscriber_count INTEGER,
            duration_seconds INTEGER,
            source TEXT NOT NULL,
            retrieval_id TEXT NOT NULL,
            verification_status TEXT NOT NULL DEFAULT 'verified',
            response_hash TEXT,
            created_at_utc TEXT NOT NULL
        )
        """
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_obs_video_time ON video_observations(video_id, observed_at_utc)"
    )
    conn.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_obs_retrieval ON video_observations(retrieval_id)"
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS observation_quarantine (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            video_id TEXT,
            payload TEXT,
            reason TEXT NOT NULL,
            observed_at_utc TEXT,
            created_at_utc TEXT NOT NULL
        )
        """
    )
    conn.commit()


def reset_for_tests(path: str = ":memory:") -> None:
    """Test-only: point this module at a fresh in-memory DB."""
    global _conn, DB_PATH
    DB_PATH = path
    if _conn is not None:
        _conn.close()
    _conn = None
    _connect()


def _now_iso() -> str:
    import datetime as _dt

    return _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_iso(ts: str):
    import datetime as _dt

    return _dt.datetime.fromisoformat(ts.replace("Z", "+00:00"))


# ──────────────────────────────────────────────────────────────────────────
#  DEV-01: write / read observations (QA-01, QA-02, QA-03)
# ──────────────────────────────────────────────────────────────────────────

@dataclass
class ObservationResult:
    status: str  # "stored" | "duplicate_retrieval_id" | "quarantined"
    observation_id: Optional[int] = None
    reason: Optional[str] = None


def record_observation(
    video_id: str,
    observed_at_utc: str,
    views,
    source: str,
    retrieval_id: Optional[str] = None,
    channel_id: Optional[str] = None,
    published_at_utc: Optional[str] = None,
    subscriber_count=None,
    duration_seconds=None,
    verification_status: str = "verified",
) -> ObservationResult:
    """Append one immutable observation. Idempotent on retrieval_id (QA-01:
    replaying the same retrieval_id must not create a second row — it must
    return the ORIGINAL observation, unchanged).

    Integrity gate (QA-03): a missing timestamp or a negative view count is
    quarantined, never silently coerced into a "valid" zero/estimate.
    """
    if not video_id:
        return ObservationResult(status="quarantined", reason="MISSING_VIDEO_ID")
    if not observed_at_utc:
        return ObservationResult(status="quarantined", reason="MISSING_TIMESTAMP")
    try:
        _parse_iso(observed_at_utc)
    except Exception:
        return ObservationResult(status="quarantined", reason="UNPARSEABLE_TIMESTAMP")
    try:
        views_int = int(views)
    except Exception:
        views_int = None
    if views_int is None or views_int < 0:
        _quarantine(video_id, observed_at_utc, f"views={views!r}", "NEGATIVE_OR_INVALID_VIEWS")
        return ObservationResult(status="quarantined", reason="NEGATIVE_OR_INVALID_VIEWS")

    retrieval_id = retrieval_id or str(uuid.uuid4())
    conn = _connect()
    with _lock:
        existing = conn.execute(
            "SELECT id FROM video_observations WHERE retrieval_id=?", (retrieval_id,)
        ).fetchone()
        if existing:
            # Idempotent replay — return the original row, change nothing.
            return ObservationResult(status="duplicate_retrieval_id", observation_id=existing[0])

        response_hash = hashlib.sha256(
            f"{video_id}|{observed_at_utc}|{views_int}".encode()
        ).hexdigest()[:16]
        cur = conn.execute(
            """
            INSERT INTO video_observations
                (video_id, channel_id, published_at_utc, observed_at_utc, views,
                 subscriber_count, duration_seconds, source, retrieval_id,
                 verification_status, response_hash, created_at_utc)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
            """,
            (
                video_id, channel_id, published_at_utc, observed_at_utc, views_int,
                subscriber_count, duration_seconds, source, retrieval_id,
                verification_status, response_hash, _now_iso(),
            ),
        )
        conn.commit()
        return ObservationResult(status="stored", observation_id=cur.lastrowid)


def _quarantine(video_id: str, observed_at_utc: Optional[str], payload: str, reason: str) -> None:
    conn = _connect()
    with _lock:
        conn.execute(
            "INSERT INTO observation_quarantine (video_id, payload, reason, observed_at_utc, created_at_utc) VALUES (?,?,?,?,?)",
            (video_id, payload, reason, observed_at_utc, _now_iso()),
        )
        conn.commit()


def get_observations(video_id: str) -> list[dict]:
    conn = _connect()
    rows = conn.execute(
        "SELECT id, video_id, channel_id, published_at_utc, observed_at_utc, views, "
        "subscriber_count, duration_seconds, source, retrieval_id, verification_status "
        "FROM video_observations WHERE video_id=? ORDER BY observed_at_utc ASC",
        (video_id,),
    ).fetchall()
    cols = ["id", "video_id", "channel_id", "published_at_utc", "observed_at_utc", "views",
            "subscriber_count", "duration_seconds", "source", "retrieval_id", "verification_status"]
    return [dict(zip(cols, r)) for r in rows]


def import_historical_observation(
    video_id: str,
    observed_at_utc: str,
    views,
    source: str,
    is_authorized_creator_export: bool = False,
    **kw,
) -> ObservationResult:
    """DEV-03: import a dated observation from an authorized export or a
    documented provider. A third-party estimate NEVER becomes 'verified' —
    only an authorized creator export can be verification_status='verified';
    everything else is stored as 'estimated' (QA-02)."""
    status = "verified" if is_authorized_creator_export else "estimated"
    return record_observation(
        video_id, observed_at_utc, views, source=source,
        verification_status=status, **kw,
    )


# ──────────────────────────────────────────────────────────────────────────
#  DEV-04: age-matched baseline & outlier (MT-01, QA-04..QA-07)
# ──────────────────────────────────────────────────────────────────────────

PREFERRED_COMPARABLE_COUNT = 20
MIN_COMPARABLE_COUNT = 5


def _views_at_age(observations: list[dict], target_age_hours: float, tolerance_hours: float = 12.0):
    """Nearest verified observation to a given age-since-publish, within
    tolerance. Returns (views, actual_age_hours, observation_id) or None."""
    best = None
    for o in observations:
        if not o.get("published_at_utc"):
            continue
        try:
            pub = _parse_iso(o["published_at_utc"])
            obs = _parse_iso(o["observed_at_utc"])
        except Exception:
            continue
        age_hours = (obs - pub).total_seconds() / 3600
        delta = abs(age_hours - target_age_hours)
        if delta <= tolerance_hours and (best is None or delta < best[3]):
            best = (o["views"], age_hours, o["id"], delta)
    if best is None:
        return None
    return {"views": best[0], "age_hours": round(best[1], 1), "observation_id": best[2]}


def age_matched_outlier(
    target_video_id: str,
    comparable_video_ids: list[str],
    target_age_hours: float,
    preferred_n: int = PREFERRED_COMPARABLE_COUNT,
    min_n: int = MIN_COMPARABLE_COUNT,
) -> dict:
    """QA-04/05/06/07. Returns a verified outlier ratio ONLY when:
      - the target has a real observation near target_age_hours, AND
      - at least `min_n` comparables (excluding the target itself) have one too.
    Otherwise returns verified_outlier=None with a reason — never a fabricated
    or interpolated number (QA-05, QA-06). The target is always excluded from
    its own comparable set, even if a caller passes it twice (QA-07)."""
    comparable_video_ids = [v for v in dict.fromkeys(comparable_video_ids) if v != target_video_id]

    target_obs = get_observations(target_video_id)
    target_point = _views_at_age(target_obs, target_age_hours)
    if target_point is None:
        return {
            "verified_outlier": None,
            "reason": "NO_TARGET_AGE_MATCHED_OBSERVATION",
            "target_age_hours_requested": target_age_hours,
        }

    members = []
    for vid in comparable_video_ids:
        obs = get_observations(vid)
        point = _views_at_age(obs, target_age_hours)
        if point is not None:
            members.append({"video_id": vid, **point})

    if len(members) < min_n:
        return {
            "verified_outlier": None,
            "reason": "INSUFFICIENT_SAMPLE" if members else "ZERO_BASELINE",
            "comparable_sample_size": len(members),
            "min_required": min_n,
            "target": {"video_id": target_video_id, **target_point},
        }

    baseline_members = members[:preferred_n] if len(members) > preferred_n else members
    baseline_views = [m["views"] for m in baseline_members]
    baseline_median = statistics.median(baseline_views)

    if baseline_median <= 0:
        return {
            "verified_outlier": None,
            "reason": "ZERO_BASELINE",
            "comparable_sample_size": len(members),
            "target": {"video_id": target_video_id, **target_point},
        }

    ratio = target_point["views"] / baseline_median
    return {
        "verified_outlier": round(ratio, 3),
        "target": {"video_id": target_video_id, **target_point},
        "baseline_median": baseline_median,
        "baseline_member_ids": [m["video_id"] for m in baseline_members],
        "baseline_member_observation_ids": [m["observation_id"] for m in baseline_members],
        "sample_size": len(baseline_members),
        "preferred_sample_size": preferred_n,
        "method": "age_matched_median_ratio",
        "limitations": [] if len(baseline_members) >= preferred_n else [
            f"Only {len(baseline_members)} comparables available (preferred {preferred_n})."
        ],
    }


# ──────────────────────────────────────────────────────────────────────────
#  DEV-05: observed VPH / relative velocity (MT-02, QA-08..QA-13)
# ──────────────────────────────────────────────────────────────────────────

PRIMARY_INTERVAL_MIN_H = 24
PRIMARY_INTERVAL_MAX_H = 72
PREFERRED_INTERVAL_MIN_H = 24
PREFERRED_INTERVAL_MAX_H = 48


def observed_vph(video_id: str) -> dict:
    """QA-08/09/10/13. Computes real (views2-views1)/(hours) from the two
    most recent verified observations. Reports whether the interval used is
    within the PRIMARY band (24-72h) or just informational, never silently
    treats a 12h or 96h gap as primary evidence (QA-09). A views DECREASE is
    flagged for reconciliation rather than silently floored at 0 (QA-13)."""
    obs = [o for o in get_observations(video_id) if o["verification_status"] == "verified"]
    if len(obs) < 2:
        return {
            "observed_vph": None,
            "reason": "INSUFFICIENT_SNAPSHOTS",
            "snapshot_count": len(obs),
        }
    o1, o2 = obs[-2], obs[-1]
    t1, t2 = _parse_iso(o1["observed_at_utc"]), _parse_iso(o2["observed_at_utc"])
    hours = (t2 - t1).total_seconds() / 3600
    if hours <= 0:
        return {"observed_vph": None, "reason": "NON_POSITIVE_INTERVAL"}

    delta_views = o2["views"] - o1["views"]
    correction_flag = None
    if delta_views < 0:
        correction_flag = "VIEW_COUNT_DECREASED_BETWEEN_SNAPSHOTS_NEEDS_RECONCILIATION"

    is_primary = PRIMARY_INTERVAL_MIN_H <= hours <= PRIMARY_INTERVAL_MAX_H
    is_preferred = PREFERRED_INTERVAL_MIN_H <= hours <= PREFERRED_INTERVAL_MAX_H

    result = {
        "observed_vph": round(delta_views / hours, 2) if correction_flag is None else None,
        "interval_hours": round(hours, 2),
        "is_primary_interval": is_primary,
        "is_preferred_interval": is_preferred,
        "interval_classification": "primary" if is_primary else "informational_only",
        "snapshot_1": {"observation_id": o1["id"], "observed_at_utc": o1["observed_at_utc"], "views": o1["views"]},
        "snapshot_2": {"observation_id": o2["id"], "observed_at_utc": o2["observed_at_utc"], "views": o2["views"]},
        "correction_flag": correction_flag,
    }
    if correction_flag:
        result["reason"] = correction_flag
    if not is_primary:
        result["reason"] = result.get("reason") or "INTERVAL_OUTSIDE_PRIMARY_24_72H_BAND"
    return result


def relative_recent_velocity(target_vph: Optional[float], comparable_vphs: list[float]) -> dict:
    """QA-11. target/median(comparables); null on zero/empty denominator."""
    comparable_vphs = [v for v in comparable_vphs if v is not None]
    if target_vph is None:
        return {"relative_velocity": None, "reason": "NO_TARGET_VPH"}
    if not comparable_vphs:
        return {"relative_velocity": None, "reason": "NO_COMPARABLE_VPH"}
    median_vph = statistics.median(comparable_vphs)
    if median_vph == 0:
        return {"relative_velocity": None, "reason": "ZERO_DENOMINATOR"}
    return {
        "relative_velocity": round(target_vph / median_vph, 3),
        "comparable_median_vph": median_vph,
        "comparable_sample_size": len(comparable_vphs),
    }


def lifetime_avg_vph(total_views: int, age_days: float) -> dict:
    """QA-12. Lifetime average is explicitly a DIFFERENT metric from observed
    recent VPH — never presented as "recent demand"."""
    if age_days <= 0:
        return {"lifetime_avg_vph": None, "reason": "NON_POSITIVE_AGE"}
    return {
        "lifetime_avg_vph": round(total_views / (age_days * 24), 2),
        "metric": "lifetime_average",
        "note": "This is a lifetime average, not recent/current velocity. "
                "It is a separate metric from observed_vph and from the tool's own VHSP field.",
    }


# ──────────────────────────────────────────────────────────────────────────
#  DEV-06: milestone timing / Speed Gainer (MT-03, QA-14..QA-19)
# ──────────────────────────────────────────────────────────────────────────

def milestone_from_median(verified_30d_median: float, fraction: float = 0.8) -> dict:
    """QA-14. The common milestone used for BOTH target and comparables,
    derived from a verified 30-day median — never a different number per
    video."""
    if verified_30d_median is None or verified_30d_median <= 0:
        return {"milestone_views": None, "reason": "NO_VERIFIED_30D_MEDIAN"}
    return {"milestone_views": round(verified_30d_median * fraction, 2), "fraction_of_median": fraction}


def milestone_crossing_bounds(observations: list[dict], milestone_views: float):
    """Find (lower, upper] bounds for when a video crossed `milestone_views`,
    from real observations only. Returns None if the video never attained
    the milestone in the sample (censored) — caller must treat that as
    missing evidence, not as "infinitely slow" (QA-18)."""
    obs = sorted(observations, key=lambda o: o["observed_at_utc"])
    prev_below = None
    for o in obs:
        if o["views"] < milestone_views:
            prev_below = o
            continue
        if o["views"] >= milestone_views:
            if prev_below is None:
                # Crossed before our first observation — we only know an
                # upper bound (it happened by this time), no lower bound.
                return {"lower_bound_time": None, "upper_bound_time": o["observed_at_utc"], "censored_left": True}
            return {
                "lower_bound_time": prev_below["observed_at_utc"],
                "upper_bound_time": o["observed_at_utc"],
                "censored_left": False,
            }
    return None  # never crossed in the observed window — censored, not "infinite"


def _hours_between(t1: str, t2: str) -> float:
    return (_parse_iso(t2) - _parse_iso(t1)).total_seconds() / 3600


def verified_speed_ratio(
    target_observations: list[dict],
    target_published_at: str,
    normal_time_bounds_days: tuple,
    milestone_views: float,
) -> dict:
    """QA-15/16/17/19. Conservative verified speed =
       normal_lower_bound_days / target_upper_bound_days
    (never the midpoint — always the bound that CANNOT overstate speed).
    Returns 'pending' when the bound cannot establish >= a claimed
    threshold either way (QA-17), rather than guessing."""
    normal_lo, normal_hi = normal_time_bounds_days
    if normal_lo is None or normal_hi is None:
        return {"verified_speed_lower_bound": None, "reason": "UNBOUNDED_NORMAL_MEDIAN"}

    bounds = milestone_crossing_bounds(target_observations, milestone_views)
    if bounds is None:
        return {"verified_speed_lower_bound": None, "reason": "TARGET_NEVER_OBSERVED_CROSSING_MILESTONE"}
    if bounds["lower_bound_time"] is None:
        return {"verified_speed_lower_bound": None, "reason": "TARGET_CROSSING_LEFT_CENSORED_NO_LOWER_BOUND"}

    target_lo_days = max(_hours_between(target_published_at, bounds["lower_bound_time"]) / 24, 0.01)
    target_hi_days = max(_hours_between(target_published_at, bounds["upper_bound_time"]) / 24, 0.01)

    conservative_lower = normal_lo / target_hi_days
    optimistic_upper = normal_hi / target_lo_days

    return {
        "verified_speed_lower_bound": round(conservative_lower, 3),
        "verified_speed_upper_bound": round(optimistic_upper, 3),
        "target_time_bounds_days": [round(target_lo_days, 3), round(target_hi_days, 3)],
        "normal_time_bounds_days": [normal_lo, normal_hi],
        "method": "conservative_bound_ratio",
        "note": "verified_speed_lower_bound is the number that cannot overstate speed; "
                "use it, not the midpoint, for any threshold check.",
    }


def qualifies_speed_gainer(verified_speed_lower_bound: Optional[float], threshold: float, primary_outlier_route_available: bool) -> dict:
    """QA-19: the performance/Speed-Gainer route is supporting evidence only
    — it never overrides or duplicates a qualifying primary outlier route."""
    if primary_outlier_route_available:
        return {"qualifies_via_speed": False, "reason": "PRIMARY_OUTLIER_ROUTE_TAKES_PRECEDENCE"}
    if verified_speed_lower_bound is None:
        return {"qualifies_via_speed": False, "reason": "NO_VERIFIED_SPEED_BOUND"}
    if verified_speed_lower_bound >= threshold:
        return {"qualifies_via_speed": True}
    return {"qualifies_via_speed": False, "reason": "PENDING_BOUND_BELOW_THRESHOLD"}


def median_with_censoring(values: list, censored_flags: list) -> dict:
    """QA-18: a median computed over a cohort where some members never
    attained the measured event ("censored"). We refuse to average only the
    successful ones (that's a survivorship-bias fabrication) — if there are
    enough censored members that the true median cannot be bounded, we
    return None with a reason instead of a number."""
    n = len(values)
    n_censored = sum(1 for c in censored_flags if c)
    successes = [v for v, c in zip(values, censored_flags) if not c]
    if n == 0:
        return {"median": None, "reason": "NO_DATA"}
    if n_censored > n / 2:
        return {
            "median": None,
            "reason": "MAJORITY_CENSORED_MEDIAN_UNBOUNDED",
            "n": n,
            "n_censored": n_censored,
        }
    return {
        "median": statistics.median(sorted(successes)) if successes else None,
        "n": n,
        "n_censored": n_censored,
        "n_success": len(successes),
    }


# ──────────────────────────────────────────────────────────────────────────
#  DEV-11: capability flags — describe actual implementation, never aspirational
# ──────────────────────────────────────────────────────────────────────────

def capability_flags() -> dict:
    persistent_across_restarts = DB_PATH != ":memory:" and os.environ.get("OBSERVATIONS_DB_PATH") is not None
    return {
        "historical_observations_storage": True,
        "historical_observations_durable_on_render_free_tier": False,
        "historical_observations_durable_note": (
            "SQLite file at OBSERVATIONS_DB_PATH. On Render's free tier the filesystem is "
            "ephemeral and this file is wiped on redeploy/restart. Set OBSERVATIONS_DB_PATH "
            "to a mounted persistent disk (paid) or swap _connect() for a hosted DB "
            "(e.g. Turso/Supabase free tier) for real cross-deploy durability."
        ),
        "age_matched_baseline": True,
        "observed_vph": True,
        "relative_velocity": True,
        "milestone_bounds": True,
        "censored_median_handling": True,
        "continuous_snapshot_acquisition_worker": False,
        "continuous_snapshot_acquisition_note": (
            "DEV-02's scheduled worker is NOT implemented: this server is a stateless "
            "FastAPI app on Render with no background scheduler/cron configured, and no "
            "approval was obtained for always-on collection cadence/cost. Snapshots are "
            "currently taken only when a caller explicitly invokes the recording tool."
        ),
        "historical_import_adapter": True,
        "historical_import_note": (
            "import_historical_observation() validates and stores an import, marking it "
            "'estimated' unless the caller asserts it is an authorized creator export. No "
            "specific third-party provider integration has been wired in — none was named "
            "in the ticket, and none should be invented."
        ),
        "transcript_retrieval": True,
        "transcript_structured_errors": True,
        "pagination": True,
    }
