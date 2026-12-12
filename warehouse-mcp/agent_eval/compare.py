"""Compare two runs (before and after a warehouse change): regressions, improvements, deltas."""

from __future__ import annotations

from collections import Counter
from typing import Any

from .grading import FAILURE_MODES, is_measured


def _by_id(doc: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {r["id"]: r for r in doc["results"]}


def compare(before: dict[str, Any], after: dict[str, Any]) -> dict[str, Any]:
    b, a = _by_id(before), _by_id(after)
    both = [qid for qid in a if qid in b]
    # A question the runner could not answer on either side (an API outage, not
    # the warehouse) is listed as not measured and compared on nothing.
    not_measured = [
        {"id": qid, "before": "measured" if _measured(b[qid]) else "not measured",
         "after": "measured" if _measured(a[qid]) else "not measured",
         "error": a[qid].get("runner_error") or b[qid].get("runner_error")}
        for qid in both
        if not (_measured(b[qid]) and _measured(a[qid]))
    ]
    skipped = {item["id"] for item in not_measured}
    common = [qid for qid in both if qid not in skipped]
    regressions = [qid for qid in common if b[qid]["passed"] and not a[qid]["passed"]]
    improvements = [qid for qid in common if not b[qid]["passed"] and a[qid]["passed"]]

    def acc(doc_rows: dict[str, dict[str, Any]], ids: list[str]) -> float:
        return sum(doc_rows[i]["passed"] for i in ids) / len(ids) if ids else 0.0

    def mean(doc_rows, ids, key) -> float:
        return sum(doc_rows[i][key] for i in ids) / len(ids) if ids else 0.0

    categories = sorted({b[i]["category"] for i in common})
    by_category = {}
    for cat in categories:
        ids = [i for i in common if b[i]["category"] == cat]
        by_category[cat] = {
            "questions": len(ids),
            "accuracy_before": round(acc(b, ids), 4),
            "accuracy_after": round(acc(a, ids), 4),
            "accuracy_delta": round(acc(a, ids) - acc(b, ids), 4),
        }

    modes_before = Counter(m for i in common for m in b[i]["failure_modes"])
    modes_after = Counter(m for i in common for m in a[i]["failure_modes"])
    mode_delta = {
        m: {"before": modes_before[m], "after": modes_after[m],
            "delta": modes_after[m] - modes_before[m]}
        for m in FAILURE_MODES
        if modes_before[m] or modes_after[m]
    }

    per_question = []
    for qid in common:
        changed_modes = sorted(set(a[qid]["failure_modes"]) ^ set(b[qid]["failure_modes"]))
        tool_delta = a[qid]["tool_calls"] - b[qid]["tool_calls"]
        if (b[qid]["passed"] != a[qid]["passed"]) or changed_modes or tool_delta:
            per_question.append({
                "id": qid,
                "passed_before": b[qid]["passed"],
                "passed_after": a[qid]["passed"],
                "modes_before": b[qid]["failure_modes"],
                "modes_after": a[qid]["failure_modes"],
                "tool_calls_before": b[qid]["tool_calls"],
                "tool_calls_after": a[qid]["tool_calls"],
                "duration_before_s": b[qid]["duration_s"],
                "duration_after_s": a[qid]["duration_s"],
            })

    warnings = []
    for key in ("question_set_hash", "fixture_hash"):
        if before.get(key) != after.get(key):
            warnings.append(f"{key} differs ({before.get(key)} -> {after.get(key)}): the runs "
                            "did not answer the same questions on the same data.")
    if before.get("agent") != after.get("agent"):
        warnings.append(f"agents differ ({before.get('agent')} -> {after.get('agent')}).")
    only_before = sorted(set(b) - set(a))
    only_after = sorted(set(a) - set(b))
    if only_before or only_after:
        warnings.append(f"{len(only_before)} questions only before, {len(only_after)} only after; "
                        "they are left out of the comparison.")

    return {
        "before": _run_meta(before),
        "after": _run_meta(after),
        "questions_compared": len(common),
        "accuracy_before": round(acc(b, common), 4),
        "accuracy_after": round(acc(a, common), 4),
        "accuracy_delta": round(acc(a, common) - acc(b, common), 4),
        "tool_calls_mean_before": round(mean(b, common, "tool_calls"), 2),
        "tool_calls_mean_after": round(mean(a, common, "tool_calls"), 2),
        "tool_calls_mean_delta": round(mean(a, common, "tool_calls") - mean(b, common, "tool_calls"), 2),
        "tool_errors_delta": sum(a[i]["tool_errors"] for i in common) - sum(b[i]["tool_errors"] for i in common),
        "duration_mean_before_s": round(mean(b, common, "duration_s"), 3),
        "duration_mean_after_s": round(mean(a, common, "duration_s"), 3),
        "duration_mean_delta_s": round(mean(a, common, "duration_s") - mean(b, common, "duration_s"), 3),
        "regressions": regressions,
        "improvements": improvements,
        "by_category": by_category,
        "failure_modes": mode_delta,
        "changed_questions": per_question,
        "not_measured": not_measured,
        "warnings": warnings,
    }


def _measured(row: dict[str, Any]) -> bool:
    if "measured" in row:
        return bool(row["measured"])
    return is_measured(row.get("failure_modes", []))


def _run_meta(doc: dict[str, Any]) -> dict[str, Any]:
    keys = ("label", "agent", "git_commit", "started_at", "question_set_hash", "fixture_hash",
            "tool_descriptions_hash")
    return {k: doc.get(k) for k in keys}


def format_comparison(diff: dict[str, Any]) -> str:
    b, a = diff["before"], diff["after"]
    lines = [
        f"# Agent eval comparison: {b.get('label') or b['agent']} -> {a.get('label') or a['agent']}",
        "",
        f"- Commits: {b.get('git_commit')} -> {a.get('git_commit')}; tool descriptions "
        f"{b.get('tool_descriptions_hash')} -> {a.get('tool_descriptions_hash')}",
        f"- Accuracy: {diff['accuracy_before']:.1%} -> {diff['accuracy_after']:.1%} "
        f"({diff['accuracy_delta']:+.1%}) over {diff['questions_compared']} questions",
        f"- Tool calls per question: {diff['tool_calls_mean_before']} -> "
        f"{diff['tool_calls_mean_after']} ({diff['tool_calls_mean_delta']:+}); tool errors "
        f"{diff['tool_errors_delta']:+}",
        f"- Mean time per question: {diff['duration_mean_before_s']}s -> "
        f"{diff['duration_mean_after_s']}s ({diff['duration_mean_delta_s']:+}s)",
        f"- Regressions ({len(diff['regressions'])}): {', '.join(diff['regressions']) or 'none'}",
        f"- Improvements ({len(diff['improvements'])}): {', '.join(diff['improvements']) or 'none'}",
    ]
    not_measured = diff.get("not_measured") or []
    lines.append(f"- Not measured ({len(not_measured)}; the runner failed on one side, left out "
                 f"of every figure): {', '.join(i['id'] for i in not_measured) or 'none'}")
    for warning in diff["warnings"]:
        lines.append(f"- WARNING: {warning}")
    lines += ["", "| Category | Before | After | Delta |", "|---|---|---|---|"]
    for cat, c in diff["by_category"].items():
        lines.append(f"| {cat} | {c['accuracy_before']:.1%} | {c['accuracy_after']:.1%} | "
                     f"{c['accuracy_delta']:+.1%} |")
    if diff["failure_modes"]:
        lines += ["", "| Failure mode | Before | After | Delta |", "|---|---|---|---|"]
        for mode, c in diff["failure_modes"].items():
            lines.append(f"| {mode} | {c['before']} | {c['after']} | {c['delta']:+} |")
    return "\n".join(lines) + "\n"
