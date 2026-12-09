"""Tests for MIDAS scoring and explainability: python -m algorithm.test_scorer"""
from algorithm.midas_scorer import MidasScorer


def main():
    # Tick 1 has no prior baseline; score is explicitly defined as zero.
    scorer = MidasScorer(tick_length_seconds=5, width=2000, depth=5)
    base = 1_800_000_000
    first = scorer.score_edge("attacker", "victim", base)
    assert first["tick"] == 1
    assert first["anomaly_score"] == 0.0

    # One occurrence in tick 1, then a burst in tick 4.
    scorer = MidasScorer(tick_length_seconds=5, width=2000, depth=5)
    scorer.score_edge("attacker", "victim", base)
    results = [
        scorer.score_edge("attacker", "victim", base + 15 + i)
        for i in range(5)
    ]

    required = {
        "src", "dst", "timestamp", "anomaly_score", "is_alert", "tick",
        "current_count", "historical_count", "expected_count", "threshold",
        "explanation",
    }
    assert all(required.issubset(result) for result in results)

    # For the first event in tick 4: a=1, s=2, t=4.
    # MIDAS score = (1 - 2/4)^2 * 4^2 / (2 * (4-1)) = 0.666666...
    first_burst = results[0]
    assert first_burst["tick"] == 4
    assert first_burst["current_count"] == 1
    assert first_burst["historical_count"] == 2
    assert abs(first_burst["anomaly_score"] - (2 / 3)) < 1e-5

    # Cumulative total must not decay/reset at a tick boundary.
    next_tick = scorer.score_edge("attacker", "victim", base + 20)
    assert next_tick["historical_count"] >= first_burst["historical_count"]
    assert "expected" in next_tick["explanation"]

    # The scorer must reject the old non-MIDAS exponential-decay setting.
    try:
        MidasScorer(history_decay=0.98)
    except ValueError:
        pass
    else:
        raise AssertionError("Base MIDAS must not silently apply history decay")

    print(
        "MIDAS formula + explainability tests passed; "
        f"first tick-4 score={first_burst['anomaly_score']:.6f}; "
        f"later burst peak={max(r['anomaly_score'] for r in results):.6f}"
    )


if __name__ == "__main__":
    main()
