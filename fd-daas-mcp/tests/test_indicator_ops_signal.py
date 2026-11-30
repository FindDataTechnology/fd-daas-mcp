"""Volatility/momentum ops (drawdown, momentum, hv, breakout) + catalog parity."""

from __future__ import annotations

import re
import sys
from pathlib import Path

import pandas as pd
import pytest

_DAAS_MCP = Path(__file__).resolve().parents[1] / "daas-mcp"
sys.path.insert(0, str(_DAAS_MCP))
from indicator_tools import IndicatorError, compute_series  # noqa: E402

import numpy as np


def _df(values):
    return pd.DataFrame({"date": [f"2024-01-{i + 1:02d}" for i in range(len(values))],
                         "close": values})


def test_drawdown_is_zero_at_new_high_and_negative_below():
    values = [10.0, 11.0, 12.0, 9.0, 13.0]
    out = compute_series(_df(values), "close", "drawdown", None)
    assert list(out) == pytest.approx([0.0, 0.0, 0.0, 9.0 / 12.0 - 1.0, 0.0])


def test_momentum_window_return():
    values = [10.0, 11.0, 12.0, 9.0, 13.0]
    out = compute_series(_df(values), "close", "momentum", {"window": 2})
    assert np.isnan(out.iloc[0]) and np.isnan(out.iloc[1])
    assert out.iloc[2] == pytest.approx(12.0 / 10.0 - 1.0)
    assert out.iloc[3] == pytest.approx(9.0 / 11.0 - 1.0)
    assert out.iloc[4] == pytest.approx(13.0 / 12.0 - 1.0)


def test_hv_is_annualized_rolling_std_of_log_returns():
    values = [10.0, 11.0, 12.0, 9.0, 13.0]
    out = compute_series(_df(values), "close", "hv", {"window": 2})
    s = pd.Series(values)
    log_ret = np.log(s / s.shift(1))
    expected = log_ret.rolling(2, min_periods=2).std(ddof=1) * np.sqrt(252)
    assert out.iloc[0] != out.iloc[0]  # NaN at warmup
    assert out.iloc[2] == pytest.approx(expected.iloc[2])
    assert out.iloc[4] == pytest.approx(expected.iloc[4])


def test_hv_honours_periods_per_year():
    values = [10.0, 11.0, 12.0, 9.0, 13.0]
    base = compute_series(_df(values), "close", "hv", {"window": 2})
    weekly = compute_series(_df(values), "close", "hv", {"window": 2, "periods_per_year": 52})
    assert weekly.iloc[4] == pytest.approx(base.iloc[4] * np.sqrt(52) / np.sqrt(252))


def test_breakout_fires_only_past_prior_window_max():
    values = [10.0, 11.0, 12.0, 9.0, 13.0]
    out = compute_series(_df(values), "close", "breakout", {"window": 2})
    assert list(out) == [0.0, 0.0, 1.0, 0.0, 1.0]


@pytest.mark.parametrize("op", ["momentum", "hv", "breakout"])
def test_window_is_required(op):
    with pytest.raises(IndicatorError):
        compute_series(_df([1.0, 2.0]), "close", op, None)


def _catalog_op_names(path: Path) -> set[str]:
    text = path.read_text(encoding="utf-8")
    return set(re.findall(r'^\s+"([a-z_]+)":\s*\{"fn"', text, re.MULTILINE))


def test_mcp_and_skill_catalogs_have_the_same_ops():
    repo = Path(__file__).resolve().parents[2]
    mcp = repo / "fd-daas-mcp" / "daas-mcp" / "indicator_tools.py"
    skill = repo / ".claude/skills/fd-daas-based-data-fetch/scripts/run_indicator.py"
    mcp_ops = _catalog_op_names(mcp)
    skill_ops = _catalog_op_names(skill)
    assert mcp_ops == skill_ops, (
        f"catalog drift: only in MCP={sorted(mcp_ops - skill_ops)} "
        f"only in skill={sorted(skill_ops - mcp_ops)}"
    )
    # The new ops must be present on both sides.
    assert {"drawdown", "momentum", "hv", "breakout", "multiply"} <= mcp_ops
