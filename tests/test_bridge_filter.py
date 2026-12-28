"""Tests for the per-message filter expression (Sub-feature 2.4).

- evaluate_message_filter() with sandboxed Polars expressions
- Filter passes / blocks based on numeric / string predicates
- Bad expressions raise ValueError (sandbox violations)
- Missing columns fail-closed (drop the message, don't reject the filter)
- Empty filter passes everything
- Bridge WS subscribe accepts filters and rejects bad ones
- Bridge WS forwards filtered messages, drops blocked ones
"""

from __future__ import annotations

import asyncio
import time

import polars as pl
import pytest

from resurrector.bridge.buffer import RateCap
from resurrector.bridge.server import BridgeServer, _Client, _invalid_filters
from resurrector.core import transforms
from resurrector.core.transforms import apply_polars_expression, evaluate_message_filter, filter_message
from resurrector.ingest.parser import Message


class TestEvaluateMessageFilter:
    def test_empty_filter_passes(self):
        assert evaluate_message_filter({"x": 1}, "") is True
        assert evaluate_message_filter({"x": 1}, "   ") is True

    def test_simple_numeric_predicate_pass(self):
        assert evaluate_message_filter({"x": 5}, "pl.col('x') > 3") is True

    def test_simple_numeric_predicate_block(self):
        assert evaluate_message_filter({"x": 1}, "pl.col('x') > 3") is False

    def test_nested_dict_flattens_with_dots(self):
        msg = {
            "linear_acceleration": {"x": 6.0, "y": 0.0, "z": 9.81},
            "angular_velocity": {"x": 0.0, "y": 0.0, "z": 0.0},
        }
        assert evaluate_message_filter(msg, "pl.col('linear_acceleration.x').abs() > 5") is True
        assert evaluate_message_filter(msg, "pl.col('linear_acceleration.y').abs() > 5") is False

    def test_missing_column_fails_closed_for_message(self):
        """If the filter references a column not in this message, drop the message."""
        msg = {"a": 1}
        # Polars will error on missing column 'b'; we should fail-closed (False)
        assert evaluate_message_filter(msg, "pl.col('b') > 0") is False

    def test_string_field_supported(self):
        msg = {"frame_id": "imu_link", "x": 1.0}
        assert evaluate_message_filter(msg, "pl.col('frame_id') == pl.lit('imu_link')") is True
        assert evaluate_message_filter(msg, "pl.col('frame_id') == pl.lit('other')") is False

    def test_compound_predicate(self):
        msg = {"a": 5, "b": 10}
        assert evaluate_message_filter(msg, "(pl.col('a') > 0) & (pl.col('b') < 20)") is True
        assert evaluate_message_filter(msg, "(pl.col('a') > 0) & (pl.col('b') < 5)") is False

    def test_empty_message_fails_closed(self):
        # No fields → can't evaluate → drop
        assert evaluate_message_filter({}, "pl.col('x') > 0") is False


class TestSandboxRejectsBadExpressions:
    def test_rejects_arbitrary_python(self):
        with pytest.raises(ValueError, match="Disallowed name"):
            evaluate_message_filter({"x": 1}, "__import__('os').system('rm -rf /')")

    def test_rejects_unknown_module(self):
        with pytest.raises(ValueError, match="Disallowed name in expression: 'os'"):
            evaluate_message_filter({"x": 1}, "os.system('whoami')")

    def test_rejects_top_level_call_outside_allowlist(self):
        with pytest.raises(ValueError, match="not in the allowlist"):
            evaluate_message_filter({"x": 1}, "pl.read_csv('/etc/passwd')")

    def test_rejects_syntax_error(self):
        with pytest.raises(ValueError):
            evaluate_message_filter({"x": 1}, "this is not python")


class TestBridgeWSFilterIntegration:
    """Test the filter validation that happens in the WS subscribe handler.

    We validate inline against the same evaluate_message_filter() used
    server-side; full WS round-trip testing requires complex async fixture
    plumbing that's deferred to integration tests.
    """

    def test_valid_filter_validates(self):
        """A valid filter expression doesn't raise during smoke validation."""
        # The bridge's subscribe handler does this exact check
        evaluate_message_filter({}, "pl.col('x') > 5")  # should not raise

    def test_invalid_filter_raises_at_subscribe_time(self):
        """A malicious or malformed filter raises ValueError; bridge should NACK."""
        with pytest.raises(ValueError):
            evaluate_message_filter({}, "__import__('os').system('whoami')")


@pytest.mark.parametrize("msg, expr, says", [
    ({"data": 1.0}, "pl.col('nope') > 1", "there's no column 'nope' here. It has data."),
    ({"data": 1.0}, "pl.col('data') > 'a'", "string"),
    ({"points": [1, 2]}, "pl.col('points') > 1", "Did you mean points.1 or points.0?"),
    ({"points": b"ab"}, "pl.col('points') > 1", "no single values"),
])
def test_why_a_filter_does_not_fit(msg, expr, says):
    passes, why = filter_message(msg, expr)
    assert not passes and says in why
    assert filter_message(msg, expr, explain=False) == (False, None)
    assert filter_message({"data": 1.0}, "pl.col('data') > 5") == (False, None), "a no isn't a problem"


def test_the_reason_is_worked_out_once_until_asked_again(monkeypatch):
    # Would catch: one client's misspelled column slowing playback down for
    # every client, since the search for a column with a similar name ran for
    # each message; and a client that subscribes again without a word of why
    # nothing arrives.
    asked = []
    real = transforms._expression_problem
    monkeypatch.setattr(transforms, "_expression_problem", lambda *a: asked.append(a) or real(*a))
    server, client = BridgeServer(), _Client(10, RateCap(None))
    again = {"type": "subscribe", "topics": ["/a", "/b"], "filters": {"/a": "pl.col('dta') > 1", "/b": "pl.col('data') > 1"}}
    for round_ in (1, 2):
        assert asyncio.run(server._client_command(client, again)) is None
        for i in range(50):
            for topic in ("/a", "/b"):
                client.wants(Message(topic=topic, timestamp_ns=i, data={"data": float(i)}, raw_data=b"", sequence=i), i)
        assert len(asked) == len(client.problems) == round_
    said = client.problems[0]
    assert said["topic"] == "/a" and "Did you mean data?" in said["reason"]


def test_a_filter_that_fits_some_messages_does_not_claim_to_hold_all_back():
    # Would catch: "can't be applied, so messages are held back" followed by
    # the 80 % that it could be applied to.
    client = _Client(10, RateCap(None))
    client.filters = {"/reading": "pl.col('data').str.to_integer() > 5"}
    sent = [client.wants(Message(topic="/reading", timestamp_ns=i, data={"data": text}, raw_data=b"", sequence=i), i)
            for i, text in enumerate(["7", "n/a", "9", "1"])]
    assert sent == [True, False, True, False]
    [said] = client.problems
    assert said["reason"].startswith("Messages that the filter \"pl.col('data').str.to_integer() > 5\" can't be applied to are held back: ")


@pytest.mark.parametrize("expr", [
    "~" * 20_000 + "(pl.col('x') > 0)", "-" * 3_000 + "pl.col('x') > 0", "pl.col('x')" + " + 1" * 100_000 + " > 0",
    "pl.col('x')" + ".abs()" * 20_000 + " > 0", " & ".join(["(pl.col('x') > 0)"] * 100_000),
], ids=["not", "minus", "plus", "method", "and"])
def test_an_expression_nested_too_deep_is_refused_at_once(expr):
    # Would catch: a MemoryError that closed the client's connection without
    # an answer, or an expression that kept the bridge busy for minutes.
    started = time.monotonic()
    with pytest.raises(ValueError, match=r"nested too deep to be read\. .* use one \.is_in\(\[\.\.\.\]\)"):
        filter_message({"x": 1.0}, expr)
    assert _invalid_filters({"/a": expr})[0][0] == "/a"
    assert time.monotonic() - started < 60  # takes 2 s; a busy CI machine took 11


@pytest.mark.parametrize("expr", [
    "pl.col('x')" + " + 1" * 900 + " > 900", " | ".join(f"(pl.col('x') == {i})" for i in range(900)),
], ids=["plus", "or"])
def test_a_filter_with_hundreds_of_conditions_works(expr):
    # Would catch: a script's `a | b | c ...` refused, which had worked.
    assert filter_message({"x": 1.0}, expr) == (True, None)
    assert filter_message({"x": -1.0}, expr) == (False, None)
    assert _invalid_filters({"/a": expr}) == []


@pytest.mark.parametrize("conditions", [900, 960, 990, 995])
def test_a_filter_that_passes_the_check_can_be_used(conditions):
    # Would catch: playback stopped for everyone on Python 3.10, which gave up
    # on the tree of a filter that had been accepted, deep in the server's own calls.
    expr = " | ".join(f"(pl.col('x') == {i})" for i in range(conditions))

    def called_from(calls, use):
        return use() if calls == 0 else called_from(calls - 1, use)

    refused = called_from(60, lambda: _invalid_filters({"/a": expr}))
    assert refused == [] and called_from(60, lambda: filter_message({"x": 3.0}, expr)) == (True, None)
    assert called_from(60, lambda: apply_polars_expression(pl.DataFrame({"x": [3.0, -1.0]}), expr)).to_list() == [True, False]


def test_a_sum_too_long_for_the_server_is_refused_when_it_is_sent(monkeypatch):
    # Would catch: playback stopped by what only fails once it's used.
    def out_of_stack(*args):
        raise RecursionError

    monkeypatch.setattr(transforms, "compile", out_of_stack, raising=False)
    [(topic, why)] = _invalid_filters({"/a": "pl.col('x') + 1 + 2 > 3", "/b": " "})
    assert topic == "/a" and "nested too deep" in why


def test_many_conditions_take_little_time_for_each_message():
    # Would catch: playback at a fiftieth of its speed for every client, 250 ms a message.
    expr = " | ".join(f"(pl.col('x') == {i})" for i in range(990))
    assert filter_message({"x": 989.0}, expr) == (True, None)
    began = time.perf_counter()
    for _ in range(10):
        filter_message({"x": -1.0}, expr)
    assert time.perf_counter() - began < 0.6


@pytest.mark.parametrize("size", [2, 3, 4, 5, 7, 8, 40])
def test_grouped_conditions_say_the_same(size):
    # Would catch: conditions lost, or | and & mixed up, where long ones are grouped.
    import random

    pick = random.Random(size)

    def some(n):
        if n == 1:
            return pick.choice(["(pl.col('a') > 0)", "(pl.col('b') == 1)", "pl.col('n').is_null()", "(pl.col('n') > 0)", "(pl.col('a') < pl.col('b'))"])
        cut = n - 1 if pick.random() < 0.6 else pick.randrange(1, n)
        left, right, op = some(cut), some(n - cut), pick.choice("||&")
        return f"{left} {op} ({right})" if pick.random() < 0.7 else f"({left}) {op} {right}"

    df = pl.DataFrame([{"a": a, "b": b, "n": n} for a in (-1, 0, 1) for b in (0, 1) for n in (None, 0, 2)])
    for _ in range(40):
        text = some(size)
        plain = df.select(eval(text, {"pl": pl})).to_series().to_list()
        assert apply_polars_expression(df, text).to_list() == plain, text


def test_many_values_are_compared_fast(monkeypatch):
    # Would catch: the filter made again for every message, which for the .is_in() we advise took 80 times as long.
    from resurrector.core import transforms

    made, real = [], transforms.validate_polars_expression
    monkeypatch.setattr(transforms, "validate_polars_expression", lambda text: made.append(text) or real(text))
    expr = f"pl.col('x').is_in({list(range(2003))})"
    assert [filter_message({"x": x}, expr)[0] for x in (1, 5000, 2002)] == [True, False, True]
    assert made == [expr]
    first, again = (transforms._expression(expr, (("x", pl.Int64),), False) for _ in range(2))
    assert first is again
