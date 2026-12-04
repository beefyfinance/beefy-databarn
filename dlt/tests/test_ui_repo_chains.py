from __future__ import annotations

import json5
import pytest

from sources.resources.github_files.ui_repo import (
    _strip_numeric_separators,
    iter_ui_chain_records,
    parse_ui_chain_configs,
)

CURRENT_CONFIG_TS = """
import { mapValues } from 'lodash-es';

const featureDefaultsByStatus = {
  active: { price: true, apy: true },
} as const satisfies Record<string, object>;

const chainConfigInputs = {
  ethereum: {
    status: 'active',
    name: 'Ethereum',
    chainId: 1,
    new: true,
  },
  moonbeam: {
    status: 'eol',
    retiredAt: 1764838421,
    name: 'Moonbeam',
    chainId: 1284,
  },
  heco: {
    status: 'disabled',
    retiredAt: 1681913494,
    name: 'HECO',
    chainId: 128,
  },
} satisfies Record<string, object>;

export const config = mapValues(chainConfigInputs, input => input);
"""

LEGACY_CONFIG_TS = """
export const config = {
  ethereum: {
    name: 'Ethereum',
    chainId: 1,
    new: true,
  },
  moonbeam: {
    name: 'Moonbeam',
    chainId: 1284,
    eol: 1764838421,
  },
  heco: {
    name: 'HECO',
    chainId: 128,
    eol: 1681913494,
    disabled: true,
  },
};
"""


def _by_key(ts_source: str) -> dict[str, dict]:
    return {row["chain_key"]: row for row in iter_ui_chain_records(ts_source)}


def test_parse_current_chain_config_inputs() -> None:
    configs = parse_ui_chain_configs(CURRENT_CONFIG_TS)
    assert set(configs) == {"ethereum", "moonbeam", "heco"}
    assert configs["heco"]["status"] == "disabled"
    assert configs["moonbeam"]["retiredAt"] == 1764838421


def test_current_format_keeps_eol_disabled_aliases() -> None:
    rows = _by_key(CURRENT_CONFIG_TS)

    assert "eol" not in rows["ethereum"]
    assert "disabled" not in rows["ethereum"]
    assert rows["ethereum"]["status"] == "active"
    assert rows["ethereum"]["new"] is True

    assert rows["moonbeam"]["eol"] == 1764838421
    assert "disabled" not in rows["moonbeam"]
    assert rows["moonbeam"]["status"] == "eol"

    assert rows["heco"]["eol"] == 1681913494
    assert rows["heco"]["disabled"] is True
    assert rows["heco"]["status"] == "disabled"


def test_legacy_export_const_config_still_parses() -> None:
    rows = _by_key(LEGACY_CONFIG_TS)
    assert rows["ethereum"]["chainId"] == 1
    assert "eol" not in rows["ethereum"]
    assert rows["moonbeam"]["eol"] == 1764838421
    assert "disabled" not in rows["moonbeam"]
    assert rows["heco"]["disabled"] is True


@pytest.mark.parametrize(
    ("literal", "expected"),
    [
        pytest.param("{a: 1_000}", {"a": 1000}, id="one-separator"),
        pytest.param("{a: 1_000_000_000}", {"a": 1000000000}, id="many-separators"),
        pytest.param("{a: 1_2_3}", {"a": 123}, id="single-digit-groups"),
        pytest.param("{a:1_000}", {"a": 1000}, id="no-space"),
        pytest.param("{a: -2_000}", {"a": -2000}, id="negative"),
        pytest.param("{a: +2_000}", {"a": 2000}, id="explicit-plus"),
        pytest.param("{a: 1_000.5}", {"a": 1000.5}, id="integer-part"),
        pytest.param("{a: 0.000_1}", {"a": 0.0001}, id="fraction-part"),
        pytest.param("{a: 1_000.000_1}", {"a": 1000.0001}, id="both-parts"),
        pytest.param("{a: .000_1}", {"a": 0.0001}, id="leading-dot"),
        pytest.param("{a: 1_000e3}", {"a": 1000000.0}, id="mantissa-before-exponent"),
        pytest.param("{a: [1_000,2_000, 3_000]}", {"a": [1000, 2000, 3000]}, id="array"),
        pytest.param("{a: {b: {c: 1_000}}}", {"a": {"b": {"c": 1000}}}, id="nested"),
        pytest.param("{a: 1_000, b: 2_000}", {"a": 1000, "b": 2000}, id="two-on-a-line"),
        pytest.param("{\n  a: 1_000\n}", {"a": 1000}, id="end-of-line"),
    ],
)
def test_numeric_separators_are_removed(literal: str, expected: dict) -> None:
    assert json5.loads(_strip_numeric_separators(literal)) == expected


@pytest.mark.parametrize(
    "literal",
    [
        pytest.param("{a: '1_000'}", id="single-quoted"),
        pytest.param('{a: "1_000"}', id="double-quoted"),
        pytest.param("{a: ''}", id="empty-string"),
        pytest.param("{a: 'WETH 1_000 pool'}", id="number-inside-text"),
        pytest.param("""{a: "it's 1_000"}""", id="apostrophe-in-double-quotes"),
        pytest.param("""{a: 'say "1_000"'}""", id="double-quotes-in-single-quotes"),
        pytest.param(r"{a: 'it\'s 1_000'}", id="escaped-single-quote"),
        pytest.param(r'{a: "say \"1_000\""}', id="escaped-double-quote"),
        pytest.param("{a: 'https://rpc.example.com/v1_2/3_4'}", id="url"),
        pytest.param("{a: '/* 1_000 */'}", id="block-comment-markers-in-string"),
        pytest.param("{a: '0xAb1_2cD'}", id="hex-like-string"),
        pytest.param("{'1_000': 1}", id="quoted-key"),
        pytest.param("{key_1_2: 1}", id="key-with-digit-groups"),
        pytest.param("{a1_2: 1}", id="key-letter-then-digits"),
        pytest.param("{_1_2: 1}", id="key-leading-underscore"),
        pytest.param("{$1_2: 1}", id="key-leading-dollar"),
        pytest.param("{a$1_2: 1}", id="key-inner-dollar"),
        pytest.param("{a: 1000, b: [0.5, -3], c: 'x_y'}", id="nothing-to-strip"),
        pytest.param("{a: 1} // see v1_2", id="line-comment"),
        pytest.param("{a: 1 /* v1_2 */}", id="block-comment"),
    ],
)
def test_numeric_separators_leave_other_underscores_alone(literal: str) -> None:
    assert _strip_numeric_separators(literal) == literal


@pytest.mark.parametrize(
    "literal",
    [
        pytest.param("{a: 1_000} // it's a limit", id="apostrophe-after-value"),
        pytest.param("{ // it's a limit\n a: 1_000, b: 'x'}", id="apostrophe-on-line-above"),
        pytest.param("{ /* it's\n a limit */\n a: 1_000, b: 'x'}", id="apostrophe-in-multiline-block"),
        pytest.param("{ /* it's */ a: 1_000, b: 'x'}", id="apostrophe-in-block-on-same-line"),
        pytest.param('{ /* 5" */ a: 1_000, b: "x"}', id="double-quote-in-block-on-same-line"),
        pytest.param("{ // see /*\n a: 1_000 /* */, b: 'x'}", id="block-opener-in-line-comment"),
        pytest.param("{b: 'x' /* it's */, a: 1_000, c: 'y'}", id="comment-between-strings"),
    ],
)
def test_numeric_separators_are_removed_around_comments(literal: str) -> None:
    assert json5.loads(_strip_numeric_separators(literal))["a"] == 1000


def test_numeric_separators_do_not_pair_quotes_across_strings() -> None:
    literal = r"""{a: 'x\\', b: 1_000, c: '2_000'}"""
    assert json5.loads(_strip_numeric_separators(literal)) == {"a": "x\\", "b": 1000, "c": "2_000"}


@pytest.mark.parametrize(
    "literal",
    [
        pytest.param("{a: 1__000}", id="double-underscore"),
        pytest.param("{a: 1_000__0}", id="double-underscore-later"),
        pytest.param("{a: 1_}", id="trailing-underscore"),
        pytest.param("{a: _1}", id="leading-underscore"),
        pytest.param("{a: 1_.5}", id="underscore-before-dot"),
        pytest.param("{a: 1._5}", id="underscore-after-dot"),
        pytest.param("{a: 0xff_ff}", id="hex-separator"),
        pytest.param("{a: 0x1_000}", id="hex-digit-separator"),
        pytest.param("{a: 1e1_0}", id="exponent-separator"),
        pytest.param("{a: 1_000n}", id="bigint"),
        pytest.param("{a: `1_000`}", id="template-literal"),
        pytest.param("{a: 60 * 1_000}", id="expression"),
    ],
)
def test_unsupported_number_syntax_still_fails(literal: str) -> None:
    with pytest.raises(ValueError):
        json5.loads(_strip_numeric_separators(literal))


@pytest.mark.parametrize("ts_source", [CURRENT_CONFIG_TS, LEGACY_CONFIG_TS], ids=["current", "legacy"])
def test_config_without_separators_is_not_rewritten(ts_source: str) -> None:
    assert _strip_numeric_separators(ts_source) == ts_source


@pytest.mark.parametrize(
    "ts_source",
    [
        "const chainConfigInputs = { hyperevm: { gas: { limitMaximum: 2_700_000 } } } satisfies object;",
        "export const config = { hyperevm: { gas: { limitMaximum: 2_700_000 } } };",
    ],
    ids=["current", "legacy"],
)
def test_chain_records_parse_numeric_separators(ts_source: str) -> None:
    assert _by_key(ts_source)["hyperevm"]["gas"] == {"limitMaximum": 2700000}


def test_missing_config_object_raises() -> None:
    with pytest.raises(ValueError, match="Could not find config object in TS file"):
        parse_ui_chain_configs("export const config = mapValues(other, x => x);")
