"""Automatic hot/warm/cold tiering of Airtable bases from observed record changes.

Nobody keeps a list of fast bases. Every incremental sync that writes rows whose
content changed logs one row in ``ops.airtable_sync_change_log`` (base, table, sync
time, rows changed; never values). Before each warm/cold sweep, ``apply_auto_tiering``
reads that log and sets ``ops.airtable_sync_state.tier`` per base:

* **hot** (synced every 2-3 minutes by ``airtable_hot_sync_sensor``): changes seen in
  at least ``hot_promote_bins`` separate ``activity_bin_s`` windows (10 minutes) in
  the last ``hot_window_s`` (1 hour). One bulk edit, import or schema change is one
  window, so it does not promote a base. Bases whose changes average more than
  ``hot_max_rows_per_bin`` rows per window are bulk rewrites (scripts, synced
  tables); polling them every 2 minutes would spend the token's budget, so they stay
  in the warm/cold sweep. At most ``max_hot_bases`` bases are hot (pinned ones
  included), most active first. A hot base that still meets the promotion bar keeps
  its slot; challengers only take slots from hot bases that no longer do, so the
  hot set does not churn when more bases qualify than there are slots.
* A hot base goes back to **warm** after ``hot_idle_s`` (2 hours) with no change.
* **cold**: no change for ``cold_idle_s`` (7 days). Warm and cold bases are both
  swept every warm/cold run (every few minutes); warm bases go first.

Bases listed in ``AIRTABLE_SYNC_HOT_BASE_IDS`` are pinned hot and never demoted.
A tier set by someone else (the ops API's hot-bases endpoints) is noticed because
it differs from ``auto_tier``, the tier this module last set; it is held for
``hot_idle_s`` before automatic tiering manages the base again.

The 10-minute window keeps the rule fair: a hot base is polled more often than a
warm one, but changes are counted per window, not per sync, so being hot does not
by itself keep a base hot.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable, Mapping

from .config import AirtableSyncSettings
from .engine import CHANGE_LOG_TABLE, SYNC_STATE_TABLE, ensure_sync_state_schema

# Shared with warehouse_ops.operations.airtable_set_tier, so a tiering pass and an
# ops API tier change never interleave (the ops API checks a hot-base cap under it).
TIER_LOCK_SQL = "SELECT pg_advisory_xact_lock(hashtext('warehouse-ops:airtable-hot-tier'))"

MANUAL = "manual"
TIERS = ("hot", "warm", "cold")


@dataclass(frozen=True)
class TieringPolicy:
    activity_bin_s: int = 600
    hot_window_s: int = 3_600
    hot_promote_bins: int = 2
    hot_idle_s: int = 7_200
    cold_idle_s: int = 604_800
    max_hot_bases: int = 20
    hot_max_rows_per_bin: int = 5_000
    change_log_retention_s: int = 691_200

    @classmethod
    def from_settings(cls, settings: AirtableSyncSettings) -> "TieringPolicy":
        return cls(
            activity_bin_s=settings.activity_bin_s,
            hot_window_s=settings.hot_window_s,
            hot_promote_bins=settings.hot_promote_bins,
            hot_idle_s=settings.hot_idle_s,
            cold_idle_s=settings.cold_idle_s,
            max_hot_bases=settings.max_hot_bases,
            hot_max_rows_per_bin=settings.hot_max_rows_per_bin,
            change_log_retention_s=settings.change_log_retention_s,
        )


@dataclass(frozen=True)
class BaseActivity:
    """One base's tier state and recent change activity (aggregated over its tables)."""

    base_id: str
    tier: str
    auto_tier: str | None
    tier_changed_at: datetime | None
    last_changed_at: datetime | None
    active_bins: int = 0
    rows_changed: int = 0

    @property
    def rows_per_bin(self) -> float:
        return self.rows_changed / self.active_bins if self.active_bins else 0.0


@dataclass(frozen=True)
class TierDecision:
    base_id: str
    old_tier: str
    new_tier: str
    auto_tier: str  # what to store in auto_tier: the decided tier, or MANUAL during a hold
    reason: str
    restart_clock: bool = False  # set tier_changed_at = now (a tier change, or a manual change noticed)

    @property
    def changed(self) -> bool:
        return self.old_tier != self.new_tier


@dataclass
class TieringReport:
    bases: int = 0
    hot: int = 0
    warm: int = 0
    cold: int = 0
    promoted: list[str] = field(default_factory=list)
    demoted: list[str] = field(default_factory=list)
    to_cold: list[str] = field(default_factory=list)
    to_warm_from_cold: list[str] = field(default_factory=list)
    manual_holds: int = 0
    bulk_skipped: int = 0
    capped: int = 0
    change_log_pruned: int = 0

    def as_metadata(self) -> dict[str, Any]:
        return {
            "tier_bases": self.bases,
            "tier_hot": self.hot,
            "tier_warm": self.warm,
            "tier_cold": self.cold,
            "tier_promoted": len(self.promoted),
            "tier_demoted": len(self.demoted),
            "tier_to_cold": len(self.to_cold),
            "tier_cold_to_warm": len(self.to_warm_from_cold),
            "tier_manual_holds": self.manual_holds,
            "tier_bulk_skipped": self.bulk_skipped,
            "tier_capped": self.capped,
            "change_log_pruned": self.change_log_pruned,
        }


def _aware(ts: datetime | None) -> datetime | None:
    if ts is None:
        return None
    return ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)


def _since_activity(base: BaseActivity, now: datetime) -> timedelta:
    """Time since the base last changed or its tier last changed, whichever is later."""
    marks = [t for t in (_aware(base.last_changed_at), _aware(base.tier_changed_at)) if t is not None]
    if not marks:
        return timedelta.max
    return now - max(marks)


def decide_tiers(
    bases: Iterable[BaseActivity],
    policy: TieringPolicy,
    *,
    now: datetime,
    pinned: Iterable[str] = (),
) -> list[TierDecision]:
    """Pure tiering rules (see the module docstring); one decision per base."""
    now = _aware(now) or now
    pinned_set = {str(b) for b in pinned}
    hot_idle = timedelta(seconds=policy.hot_idle_s)
    cold_idle = timedelta(seconds=policy.cold_idle_s)

    decisions: dict[str, TierDecision] = {}
    candidates: list[BaseActivity] = []
    fixed_hot = 0
    for base in sorted(bases, key=lambda b: b.base_id):
        tier = base.tier if base.tier in TIERS else "warm"
        if base.base_id in pinned_set:
            decisions[base.base_id] = TierDecision(
                base.base_id, tier, "hot", "hot", "pinned", restart_clock=tier != "hot"
            )
            fixed_hot += 1
            continue
        manual_noticed = base.auto_tier not in (None, MANUAL) and base.auto_tier != tier
        manual_unseen_hot = base.auto_tier is None and tier == "hot"
        if manual_noticed or manual_unseen_hot:
            decisions[base.base_id] = TierDecision(
                base.base_id, tier, tier, MANUAL, "manual_change_held", restart_clock=True
            )
            fixed_hot += tier == "hot"
            continue
        if base.auto_tier == MANUAL:
            held_since = _aware(base.tier_changed_at)
            if held_since is not None and now - held_since < hot_idle:
                decisions[base.base_id] = TierDecision(base.base_id, tier, tier, MANUAL, "manual_change_held")
                fixed_hot += tier == "hot"
                continue
        bulk = base.rows_per_bin > policy.hot_max_rows_per_bin
        if tier == "hot":
            if not bulk and _since_activity(base, now) < hot_idle:
                candidates.append(base)
                continue
            reason = "bulk_changes" if bulk else "idle"
        elif base.active_bins >= policy.hot_promote_bins and not bulk:
            candidates.append(base)
            continue
        else:
            reason = "bulk_changes" if bulk and base.active_bins >= policy.hot_promote_bins else "activity"
        decisions[base.base_id] = _non_hot(base, tier, reason, now, cold_idle)

    # Hot bases that still meet the promotion bar keep their slots. The rest go by
    # activity (more active windows; on a tie the base already hot), then the latest
    # change, then id.
    epoch = datetime.min.replace(tzinfo=timezone.utc)
    candidates.sort(
        key=lambda b: (
            0 if b.tier == "hot" and b.active_bins >= policy.hot_promote_bins else 1,
            -b.active_bins,
            0 if b.tier == "hot" else 1,
            -(_aware(b.last_changed_at) or epoch).timestamp(),
            b.base_id,
        )
    )
    slots = max(0, policy.max_hot_bases - fixed_hot)
    for idx, base in enumerate(candidates):
        tier = base.tier if base.tier in TIERS else "warm"
        if idx < slots:
            reason = "active" if tier == "hot" else "promoted_active"
            decisions[base.base_id] = TierDecision(
                base.base_id, tier, "hot", "hot", reason, restart_clock=tier != "hot"
            )
        else:
            decisions[base.base_id] = _non_hot(base, tier, "hot_cap", now, cold_idle)
    return [decisions[k] for k in sorted(decisions)]


def _non_hot(base: BaseActivity, tier: str, reason: str, now: datetime, cold_idle: timedelta) -> TierDecision:
    new_tier = "cold" if _since_activity(base, now) >= cold_idle else "warm"
    if tier == "hot":
        # Demote a hot base one step; it goes cold later if it stays idle.
        new_tier = "warm"
    return TierDecision(base.base_id, tier, new_tier, new_tier, reason, restart_clock=tier != new_tier)


def load_base_activity(conn: Any, policy: TieringPolicy, *, now: datetime) -> list[BaseActivity]:
    with conn.cursor() as cur:
        cur.execute(
            f"""
            WITH st AS (
                SELECT base_id,
                       CASE WHEN bool_or(tier = 'hot') THEN 'hot'
                            WHEN bool_or(tier = 'warm') THEN 'warm'
                            ELSE 'cold' END AS tier,
                       CASE WHEN bool_or(auto_tier = %(manual)s) THEN %(manual)s
                            ELSE MAX(auto_tier) END AS auto_tier,
                       MAX(tier_changed_at) AS tier_changed_at,
                       MAX(last_changed_at) AS last_changed_at
                FROM {SYNC_STATE_TABLE}
                GROUP BY base_id
            ),
            cl AS (
                SELECT base_id,
                       COUNT(DISTINCT floor(extract(epoch FROM synced_at) / %(bin)s)) AS bins,
                       SUM(rows_changed) AS rows_changed
                FROM {CHANGE_LOG_TABLE}
                WHERE synced_at > %(since)s
                GROUP BY base_id
            )
            SELECT st.base_id, st.tier, st.auto_tier, st.tier_changed_at, st.last_changed_at,
                   COALESCE(cl.bins, 0), COALESCE(cl.rows_changed, 0)
            FROM st LEFT JOIN cl USING (base_id)
            ORDER BY st.base_id
            """,
            {
                "manual": MANUAL,
                "bin": policy.activity_bin_s,
                "since": now - timedelta(seconds=policy.hot_window_s),
            },
        )
        rows = cur.fetchall()
    return [
        BaseActivity(
            base_id=str(r[0]),
            tier=str(r[1]),
            auto_tier=r[2],
            tier_changed_at=r[3],
            last_changed_at=r[4],
            active_bins=int(r[5]),
            rows_changed=int(r[6]),
        )
        for r in rows
        if r[0]
    ]


def apply_auto_tiering(
    conn: Any,
    policy: TieringPolicy,
    *,
    pinned: Iterable[str] = (),
    now: datetime | None = None,
    dry_run: bool = False,
) -> tuple[TieringReport, list[TierDecision]]:
    """Read activity, decide tiers and (unless ``dry_run``) write them, in one transaction.

    Also prunes change-log rows older than ``change_log_retention_s``.
    """
    if not dry_run:
        ensure_sync_state_schema(conn)
    with conn.cursor() as cur:
        if not dry_run:
            cur.execute(TIER_LOCK_SQL)
        if now is None:
            cur.execute("SELECT NOW()")
            now = cur.fetchone()[0]
    now = _aware(now) or now
    activity = load_base_activity(conn, policy, now=now)
    decisions = decide_tiers(activity, policy, now=now, pinned=pinned)
    by_id: Mapping[str, BaseActivity] = {a.base_id: a for a in activity}

    report = TieringReport(bases=len(decisions))
    for d in decisions:
        setattr(report, d.new_tier, getattr(report, d.new_tier) + 1)
        if d.reason == "manual_change_held":
            report.manual_holds += 1
        if d.reason == "bulk_changes":
            report.bulk_skipped += 1
        if d.reason == "hot_cap":
            report.capped += 1
        if not d.changed:
            continue
        if d.new_tier == "hot":
            report.promoted.append(d.base_id)
        elif d.old_tier == "hot":
            report.demoted.append(d.base_id)
        elif d.new_tier == "cold":
            report.to_cold.append(d.base_id)
        else:
            report.to_warm_from_cold.append(d.base_id)

    if dry_run:
        conn.rollback()
        return report, decisions

    with conn.cursor() as cur:
        for d in decisions:
            current = by_id[d.base_id]
            if not d.changed and not d.restart_clock and current.auto_tier == d.auto_tier:
                continue
            cur.execute(
                f"""
                UPDATE {SYNC_STATE_TABLE}
                SET tier = %s,
                    auto_tier = %s,
                    tier_changed_at = CASE WHEN %s THEN %s::timestamptz ELSE tier_changed_at END,
                    updated_at = NOW()
                WHERE base_id = %s
                """,
                (d.new_tier, d.auto_tier, d.restart_clock, now, d.base_id),
            )
        cur.execute(
            f"DELETE FROM {CHANGE_LOG_TABLE} WHERE synced_at < %s",
            (now - timedelta(seconds=policy.change_log_retention_s),),
        )
        report.change_log_pruned = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
    conn.commit()
    return report, decisions
