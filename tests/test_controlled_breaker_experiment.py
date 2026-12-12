"""Reject incomplete or accidentally de-confounded acceptance evidence."""
import copy
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from run_controlled_breaker import evaluate_checks, probe_capacity_trace, run_variant


def cases():
    return {kind: {"disabled": run_variant(kind, False), "enabled": run_variant(kind, True)}
            for kind in ("failure", "slow_success")}


def test_controlled_trace_observes_reopening_recovery_and_backup_cost():
    result = cases()
    assert all(evaluate_checks(result, probe_capacity_trace()).values())
    enabled = result["failure"]["enabled"]
    # Fault is keyed by time, so a failed probe cannot become an artificial success
    # merely because the breaker suppressed preceding primary invocations.
    assert enabled["trace"][9]["logical_arrival_s"] == 1.5
    assert enabled["trace"][9]["primary_failed"] is True
    assert enabled["counts"]["recovered_primary_calls_blocked"] == 2
    assert enabled["counts"]["backup_calls"] > result["failure"]["disabled"]["counts"]["backup_calls"]


def test_acceptance_rejects_missing_requests_including_empty_success_set():
    result = cases()
    for truncated in ([], result["failure"]["enabled"]["trace"][:-1]):
        broken = copy.deepcopy(result)
        broken["failure"]["enabled"]["trace"] = truncated
        checks = evaluate_checks(broken, probe_capacity_trace())
        assert checks["failure_identical_complete_schedule"] is False
        assert checks["failure_all_16_successful"] is False
        assert checks["failure_open_probe_reopen_recover"] is False


def test_acceptance_rejects_shifted_fault_schedule_and_missing_reopen():
    result = cases()
    result["failure"]["enabled"]["trace"][9]["primary_planned_outcome"] = "fast_success"
    result["failure"]["enabled"]["trace"][9]["snapshot_after_completion"]["state"] = "CLOSED"
    checks = evaluate_checks(result, probe_capacity_trace())
    assert checks["failure_identical_complete_schedule"] is False
    assert checks["failure_open_probe_reopen_recover"] is False
