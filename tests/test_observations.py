"""
Acceptance tests for MT-01 / MT-02 / MT-03 (QA-01 through QA-19).
All fixtures are synthetic, as instructed by the fix sheet
("All examples are synthetic fixtures unless explicitly identified as a
live reproduction").
"""
import sys
import os
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import observations as obs


@pytest.fixture(autouse=True)
def fresh_db():
    obs.reset_for_tests(":memory:")
    yield


# ── QA-01: storage + idempotency ────────────────────────────────────────────
def test_qa01_record_and_idempotent_replay():
    r1 = obs.record_observation("vid1", "2026-01-01T00:00:00Z", 100, source="api", retrieval_id="r-1")
    assert r1.status == "stored"
    r2 = obs.record_observation("vid1", "2026-01-01T00:00:00Z", 999, source="api", retrieval_id="r-1")
    assert r2.status == "duplicate_retrieval_id"
    assert r2.observation_id == r1.observation_id
    rows = obs.get_observations("vid1")
    assert len(rows) == 1
    assert rows[0]["views"] == 100  # NOT overwritten by the replay's 999


# ── QA-02: provenance / verified vs estimated kept separate ────────────────
def test_qa02_import_marks_estimated_unless_authorized():
    r_est = obs.import_historical_observation("vid2", "2026-01-01T00:00:00Z", 50, source="third_party_export")
    r_ver = obs.import_historical_observation("vid3", "2026-01-01T00:00:00Z", 50, source="creator_studio_export", is_authorized_creator_export=True)
    rows_est = obs.get_observations("vid2")
    rows_ver = obs.get_observations("vid3")
    assert rows_est[0]["verification_status"] == "estimated"
    assert rows_ver[0]["verification_status"] == "verified"


# ── QA-03: integrity quarantine ─────────────────────────────────────────────
def test_qa03_negative_views_quarantined_not_coerced():
    r = obs.record_observation("vid4", "2026-01-01T00:00:00Z", -5, source="api")
    assert r.status == "quarantined"
    assert r.reason == "NEGATIVE_OR_INVALID_VIEWS"
    assert obs.get_observations("vid4") == []


def test_qa03_missing_timestamp_quarantined():
    r = obs.record_observation("vid5", "", 10, source="api")
    assert r.status == "quarantined"
    assert r.reason == "MISSING_TIMESTAMP"


# ── QA-04/05/06/07: age-matched outlier ─────────────────────────────────────
def _seed_age_matched(video_id, published, views_at_24h):
    obs.record_observation(video_id, published, 1, source="api", published_at_utc=published, retrieval_id=f"{video_id}-pub")
    obs.record_observation(video_id, _plus_hours(published, 24), views_at_24h, source="api", published_at_utc=published, retrieval_id=f"{video_id}-24h")


def _plus_hours(iso_ts, hours):
    import datetime as dt
    t = dt.datetime.fromisoformat(iso_ts.replace("Z", "+00:00"))
    return (t + dt.timedelta(hours=hours)).strftime("%Y-%m-%dT%H:%M:%SZ")


def test_qa04_age_matched_outlier_real_ratio():
    _seed_age_matched("target", "2026-01-01T00:00:00Z", 10000)
    comparables = []
    for i in range(6):
        vid = f"cmp{i}"
        _seed_age_matched(vid, "2026-01-01T00:00:00Z", 1000)
        comparables.append(vid)
    result = obs.age_matched_outlier("target", comparables, target_age_hours=24, min_n=5)
    assert result["verified_outlier"] == pytest.approx(10.0)
    assert result["sample_size"] == 6


def test_qa05_insufficient_sample_returns_none_not_fabricated():
    _seed_age_matched("target2", "2026-01-01T00:00:00Z", 5000)
    comparables = []
    for i in range(3):  # below MIN_COMPARABLE_COUNT=5
        vid = f"c2_{i}"
        _seed_age_matched(vid, "2026-01-01T00:00:00Z", 1000)
        comparables.append(vid)
    result = obs.age_matched_outlier("target2", comparables, target_age_hours=24, min_n=5)
    assert result["verified_outlier"] is None
    assert result["reason"] == "INSUFFICIENT_SAMPLE"


def test_qa06_no_target_observation_returns_none():
    result = obs.age_matched_outlier("ghost", ["c1", "c2"], target_age_hours=24)
    assert result["verified_outlier"] is None
    assert result["reason"] == "NO_TARGET_AGE_MATCHED_OBSERVATION"


def test_qa07_target_excluded_from_its_own_comparables():
    _seed_age_matched("self_target", "2026-01-01T00:00:00Z", 2000)
    for i in range(5):
        _seed_age_matched(f"other{i}", "2026-01-01T00:00:00Z", 1000)
    comparables = ["self_target"] + [f"other{i}" for i in range(5)]
    result = obs.age_matched_outlier("self_target", comparables, target_age_hours=24, min_n=5)
    assert "self_target" not in result.get("baseline_member_ids", [])


# ── QA-08..QA-13: observed VPH ──────────────────────────────────────────────
def test_qa08_observed_vph_from_two_snapshots():
    obs.record_observation("v8", "2026-01-01T00:00:00Z", 1000, source="api", retrieval_id="v8-a")
    obs.record_observation("v8", "2026-01-02T00:00:00Z", 2200, source="api", retrieval_id="v8-b")  # 24h, +1200
    r = obs.observed_vph("v8")
    assert r["observed_vph"] == pytest.approx(50.0)
    assert r["is_primary_interval"] is True


def test_qa09_interval_outside_primary_band_flagged_informational():
    obs.record_observation("v9", "2026-01-01T00:00:00Z", 1000, source="api", retrieval_id="v9-a")
    obs.record_observation("v9", "2026-01-01T06:00:00Z", 1100, source="api", retrieval_id="v9-b")  # 6h
    r = obs.observed_vph("v9")
    assert r["is_primary_interval"] is False
    assert r["interval_classification"] == "informational_only"


def test_qa10_insufficient_snapshots_returns_none():
    obs.record_observation("v10", "2026-01-01T00:00:00Z", 1000, source="api", retrieval_id="v10-a")
    r = obs.observed_vph("v10")
    assert r["observed_vph"] is None
    assert r["reason"] == "INSUFFICIENT_SNAPSHOTS"


def test_qa11_relative_velocity():
    r = obs.relative_recent_velocity(target_vph=100, comparable_vphs=[40, 50, 60])
    assert r["relative_velocity"] == pytest.approx(2.0)


def test_qa11_relative_velocity_zero_denominator():
    r = obs.relative_recent_velocity(target_vph=100, comparable_vphs=[0, 0])
    assert r["relative_velocity"] is None
    assert r["reason"] == "ZERO_DENOMINATOR"


def test_qa12_lifetime_avg_is_distinct_metric():
    r = obs.lifetime_avg_vph(total_views=24000, age_days=10)
    assert r["lifetime_avg_vph"] == pytest.approx(100.0)
    assert r["metric"] == "lifetime_average"


def test_qa13_view_decrease_flagged_not_floored():
    obs.record_observation("v13", "2026-01-01T00:00:00Z", 5000, source="api", retrieval_id="v13-a")
    obs.record_observation("v13", "2026-01-02T00:00:00Z", 4800, source="api", retrieval_id="v13-b")
    r = obs.observed_vph("v13")
    assert r["observed_vph"] is None
    assert r["correction_flag"] == "VIEW_COUNT_DECREASED_BETWEEN_SNAPSHOTS_NEEDS_RECONCILIATION"


# ── QA-14..QA-19: milestone / Speed Gainer ──────────────────────────────────
def test_qa14_milestone_from_median():
    r = obs.milestone_from_median(10000, fraction=0.8)
    assert r["milestone_views"] == 8000


def test_qa14_milestone_no_median_returns_none():
    r = obs.milestone_from_median(None)
    assert r["milestone_views"] is None


def test_qa15_verified_speed_conservative_bound():
    target_obs = [
        {"views": 1000, "observed_at_utc": "2026-01-01T12:00:00Z"},
        {"views": 9000, "observed_at_utc": "2026-01-02T00:00:00Z"},  # crosses 8000 between these
    ]
    r = obs.verified_speed_ratio(target_obs, "2026-01-01T00:00:00Z", normal_time_bounds_days=(5, 7), milestone_views=8000)
    assert r["verified_speed_lower_bound"] is not None
    # target crossed sometime in [12h, 24h] => upper bound 1.0 day
    assert r["target_time_bounds_days"][1] == pytest.approx(1.0)
    assert r["verified_speed_lower_bound"] == pytest.approx(5.0)


def test_qa16_never_crossed_is_censored_not_infinite():
    target_obs = [
        {"views": 100, "observed_at_utc": "2026-01-01T00:00:00Z"},
        {"views": 200, "observed_at_utc": "2026-01-10T00:00:00Z"},
    ]
    r = obs.verified_speed_ratio(target_obs, "2026-01-01T00:00:00Z", normal_time_bounds_days=(5, 7), milestone_views=8000)
    assert r["verified_speed_lower_bound"] is None
    assert r["reason"] == "TARGET_NEVER_OBSERVED_CROSSING_MILESTONE"


def test_qa17_left_censored_crossing_pending():
    target_obs = [{"views": 9000, "observed_at_utc": "2026-01-01T06:00:00Z"}]  # already past milestone at first obs
    r = obs.verified_speed_ratio(target_obs, "2026-01-01T00:00:00Z", normal_time_bounds_days=(5, 7), milestone_views=8000)
    assert r["verified_speed_lower_bound"] is None
    assert r["reason"] == "TARGET_CROSSING_LEFT_CENSORED_NO_LOWER_BOUND"


def test_qa18_censored_median_majority_censored_is_unbounded():
    r = obs.median_with_censoring(values=[5, 6, None, None, None], censored_flags=[False, False, True, True, True])
    assert r["median"] is None
    assert r["reason"] == "MAJORITY_CENSORED_MEDIAN_UNBOUNDED"


def test_qa18_censored_median_minority_censored_computes():
    r = obs.median_with_censoring(values=[5, 6, 7, None], censored_flags=[False, False, False, True])
    assert r["median"] == 6
    assert r["n_censored"] == 1


def test_qa19_speed_gainer_never_overrides_primary_route():
    r = obs.qualifies_speed_gainer(verified_speed_lower_bound=3.0, threshold=2.0, primary_outlier_route_available=True)
    assert r["qualifies_via_speed"] is False
    assert r["reason"] == "PRIMARY_OUTLIER_ROUTE_TAKES_PRECEDENCE"


def test_qa19_speed_gainer_qualifies_when_no_primary_route():
    r = obs.qualifies_speed_gainer(verified_speed_lower_bound=3.0, threshold=2.0, primary_outlier_route_available=False)
    assert r["qualifies_via_speed"] is True


def test_qa19_speed_gainer_pending_when_bound_missing():
    r = obs.qualifies_speed_gainer(verified_speed_lower_bound=None, threshold=2.0, primary_outlier_route_available=False)
    assert r["qualifies_via_speed"] is False
    assert r["reason"] == "NO_VERIFIED_SPEED_BOUND"
