"""Public smoke tests for the shared storage buckets."""

from __future__ import annotations

import pytest

from shstore import entry_cost, expire, parse_entry, read, screen, summary, utf8_len, write


def _state():
    return {"buckets": {}, "writes": 0}


def test_entry_folding_and_field_rules() -> None:
    record = parse_entry("  ADS.Example. | KEY-1 | 0 | v=hello | ttl=60 | zz=1 ")
    assert record["origin"] == "ads.example"
    assert record["key"] == "key-1"
    assert record["ver"] == 0
    assert record["value"] == "hello"
    assert record["ttl"] == 60
    assert record["warnings"] == ["unknown:zz"]
    assert parse_entry("ads.example|k|3|v=hello")["ttl"] == 86400
    with pytest.raises(ValueError):
        parse_entry("ads.example|k|-1|v=hello")
    with pytest.raises(ValueError):
        parse_entry("ads.example|k|0|v=")


def test_utf8_pricing_counts_bytes() -> None:
    assert utf8_len("abc") == 3
    assert utf8_len("字体") == 6
    assert entry_cost({"origin": "ads.example", "key": "k", "value": "字体"}) == 15
    assert entry_cost({"origin": "ads.example", "key": "kk", "value": "abc"}) == 13


def test_versions_must_step_by_one() -> None:
    state = _state()
    first = write(state, ["ads.example|k1|0|v=a"], 100)
    assert first["written"] == ("ads.example/k1",)
    assert write(first["state"], ["ads.example|k1|0|v=b"], 100)["reports"][0]["codes"] == (
        "version-conflict",
    )
    assert write(first["state"], ["ads.example|k1|2|v=b"], 100)["reports"][0]["codes"] == (
        "version-conflict",
    )
    assert write(state, ["ads.example|k2|3|v=c"], 100)["reports"][0]["codes"] == (
        "version-conflict",
    )
    stepped = write(first["state"], ["ads.example|k1|1|v=b"], 100)
    assert stepped["written"] == ("ads.example/k1",)
    assert stepped["state"]["buckets"]["ads.example"]["k1"]["ver"] == 1
    assert screen(stepped["state"], {"origin": "ads.example", "key": "k1", "ver": 1, "value": "c"})[
        "codes"
    ] == ("version-conflict",)


def test_quota_and_entry_cap() -> None:
    state = _state()
    exact = write(state, ["ads.example|a|0|v=" + "x" * 87], 100)
    assert exact["written"] == ("ads.example/a",)
    assert exact["state"]["buckets"]["ads.example"]["a"]["bytes"] == 96
    over = write(exact["state"], ["ads.example|b|0|v=" + "y" * 10], 100)
    assert over["reports"][0]["codes"] == ("quota-exceeded",)
    many = _state()
    for index in range(6):
        many = write(many, ["ads.example|k%d|0|v=z" % index], 100)["state"]
    assert len(many["buckets"]["ads.example"]) == 6
    assert write(many, ["ads.example|k9|0|v=z"], 100)["reports"][0]["codes"] == (
        "too-many-entries",
    )
    assert write(many, ["beta.example|k0|0|v=z"], 100)["written"] == ("beta.example/k0",)


def test_writes_are_atomic_and_expiry_is_exact() -> None:
    state = _state()
    batch = ["ads.example|k1|0|v=hello", "beta.example|k1|0|v=world"]
    with pytest.raises(ValueError):
        write(state, batch + ["bad"], 100)
    assert state == _state()
    ok = write(state, batch, 100)
    assert ok["written"] == ("ads.example/k1", "beta.example/k1")
    assert state == _state()
    assert read(ok["state"], "ADS.EXAMPLE", "K1", 100) == ("hello",)
    assert read(ok["state"], "ads.example", "k1", 100 + 86400) == ("expired",)
    assert read(ok["state"], "ads.example", "nope", 100) == ("missing",)
    expired = expire(ok["state"], 100 + 86400)
    assert expired["dropped"] == ("ads.example/k1", "beta.example/k1")
    assert expire(expired["state"], 100 + 86400)["dropped"] == ()
    assert summary(ok["state"]) == {"buckets": 2, "entries": 2, "bytes": 30, "writes": 2}