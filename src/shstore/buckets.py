"""Shared storage buckets: fold, price, version, quota, expire.

One write walks five ordered stages.  The record is folded and parsed, its
UTF-8 footprint is priced against the bucket quota, the optimistic version is
checked against the bucket head, the bucket and entry caps are consulted, and
only then is the value stored.  A malformed batch stores nothing, reads never
resurrect an expired value, and sweeping an empty bucket changes nothing.
"""

from __future__ import annotations

import unicodedata

QUOTA = 96
MAX_ENTRIES = 6
OVERHEAD = 8
VALUE_MAX = 128
TTL_DEFAULT = 86400
TTL_MAX = 86400
VERSION_MAX = 1000000
ENTRY_PARAMS = ("ttl", "v")

_ORIGIN_CHARS = frozenset("abcdefghijklmnopqrstuvwxyz0123456789.-")
_KEY_CHARS = frozenset("abcdefghijklmnopqrstuvwxyz0123456789_-")


def _fold_origin(value):
    if not isinstance(value, str):
        raise ValueError("invalid origin")
    # Whitespace is trimmed, the name is folded to lower case, and only the
    # trailing dots are removed; a leading dot survives long enough to fail the
    # empty-label check below.
    text = value.strip().lower().rstrip(".")
    if not 3 <= len(text) <= 64:
        raise ValueError("invalid origin")
    for label in text.split("."):
        if not label or len(label) > 32:
            raise ValueError("invalid origin")
        if any(ch not in _ORIGIN_CHARS for ch in label):
            raise ValueError("invalid origin")
        if label[0] == "-" or label[-1] == "-":
            raise ValueError("invalid origin")
    return text


def _fold_key(value):
    if not isinstance(value, str):
        raise ValueError("invalid key")
    text = value.strip().lower()
    if not 1 <= len(text) <= 32 or any(ch not in _KEY_CHARS for ch in text):
        raise ValueError("invalid key")
    return text


def utf8_len(text):
    """Return the UTF-8 byte length of one value."""
    if not isinstance(text, str):
        raise ValueError("invalid text")
    return len(text.encode("utf-8"))


def _check_value_shape(text):
    """Reject non-strings, control characters and empty values.

    The 128-byte cap is deliberately left to pricing time, so an oversize
    conflicting write can still report its version conflict instead of
    aborting the whole batch while it is being parsed.
    """
    if not isinstance(text, str):
        raise ValueError("invalid value")
    if not text:
        raise ValueError("invalid value")
    # Category Cc covers the C0 controls, DEL and the C1 controls (e.g. NEL).
    if any(unicodedata.category(ch) == "Cc" for ch in text):
        raise ValueError("invalid value")
    return text


def _check_value(text):
    _check_value_shape(text)
    if utf8_len(text) > VALUE_MAX:
        raise ValueError("invalid value")
    return text


def entry_cost(record):
    """Price one record as eight header bytes plus the key and value bytes."""
    if not isinstance(record, dict):
        raise ValueError("invalid entry")
    for field in ("origin", "key", "value"):
        if field not in record:
            raise ValueError("invalid entry")
    _fold_origin(record["origin"])
    key = _fold_key(record["key"])
    value = _check_value(record["value"])
    return OVERHEAD + utf8_len(key) + utf8_len(value)


def parse_entry(raw):
    """Parse ``<origin>|<key>|<ver>|v=<text>|ttl=<seconds>``."""
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError("invalid entry")
    parts = raw.split("|")
    if len(parts) < 3:
        raise ValueError("invalid entry")
    origin = _fold_origin(parts[0])
    key = _fold_key(parts[1])
    version_text = parts[2].strip()
    if not (version_text.isascii() and version_text.isdigit()):
        raise ValueError("invalid entry")
    version = int(version_text)
    if not 0 <= version <= VERSION_MAX:
        raise ValueError("invalid entry")
    seen = {}
    warnings = []
    for part in parts[3:]:
        part = part.strip()
        if not part:
            continue
        field, sep, value = part.partition("=")
        field = field.strip().lower()
        if not sep or not field:
            raise ValueError("invalid entry")
        if field not in ENTRY_PARAMS:
            warnings.append("unknown:" + field)
            continue
        if field in seen:
            warnings.append("duplicate:" + field)
            continue
        seen[field] = value
    if "v" not in seen:
        raise ValueError("invalid entry")
    ttl_text = seen.get("ttl", str(TTL_DEFAULT)).strip()
    if not (ttl_text.isascii() and ttl_text.isdigit()):
        raise ValueError("invalid entry")
    ttl = int(ttl_text)
    if not 1 <= ttl <= TTL_MAX:
        raise ValueError("invalid entry")
    return {
        "origin": origin,
        "key": key,
        "ver": version,
        # The 128-byte cap is enforced at pricing time; parsing only rejects
        # non-strings and control characters so an oversize conflicting write
        # can still report its version conflict instead of aborting the batch.
        "value": _check_value_shape(seen["v"]),
        "ttl": ttl,
        "warnings": sorted(set(warnings)),
    }


def _check_entry(record):
    if not isinstance(record, dict):
        raise ValueError("invalid entry")
    for field in ("origin", "key", "ver", "value"):
        if field not in record:
            raise ValueError("invalid entry")
    version = record["ver"]
    if not isinstance(version, int) or isinstance(version, bool):
        raise ValueError("invalid entry")
    if not 0 <= version <= VERSION_MAX:
        raise ValueError("invalid entry")
    ttl = record.get("ttl", TTL_DEFAULT)
    if not isinstance(ttl, int) or isinstance(ttl, bool) or not 1 <= ttl <= TTL_MAX:
        raise ValueError("invalid entry")
    return {
        "origin": _fold_origin(record["origin"]),
        "key": _fold_key(record["key"]),
        "ver": version,
        "value": _check_value_shape(record["value"]),
        "ttl": ttl,
    }


def _check_state(state):
    if not isinstance(state, dict):
        raise ValueError("invalid state")
    if not isinstance(state.get("buckets"), dict):
        raise ValueError("invalid state")
    if not isinstance(state.get("writes"), int) or isinstance(state.get("writes"), bool):
        raise ValueError("invalid state")
    for origin, bucket in state["buckets"].items():
        if not isinstance(origin, str) or not isinstance(bucket, dict):
            raise ValueError("invalid state")
        for key, row in bucket.items():
            if not isinstance(key, str) or not isinstance(row, dict):
                raise ValueError("invalid state")
            if not isinstance(row.get("ver"), int) or isinstance(row.get("ver"), bool):
                raise ValueError("invalid state")
            if not isinstance(row.get("value"), str):
                raise ValueError("invalid state")
            for field in ("bytes", "expires_at"):
                if not isinstance(row.get(field), int) or isinstance(row.get(field), bool):
                    raise ValueError("invalid state")


def _copy(state):
    return {
        "buckets": {
            origin: {key: dict(row) for key, row in bucket.items()}
            for origin, bucket in state["buckets"].items()
        },
        "writes": state["writes"],
    }


def _bucket_bytes(bucket):
    return sum(row["bytes"] for row in bucket.values())


def _version_ok(current, requested):
    # A new key may only be born at version 0; an existing key must step by
    # exactly one. Repeats, skips and a high version on a new key all conflict.
    if current is None:
        return requested == 0
    return requested == current["ver"] + 1


def _verdict(bucket, rec):
    """Return ``(codes, cost)`` for one write against one bucket view.

    The version conflict is decided first and short-circuits pricing, so an
    oversize value on a conflicting write reports the conflict without raising
    and without spending any quota.
    """
    current = bucket.get(rec["key"])
    if not _version_ok(current, rec["ver"]):
        return ("version-conflict",), 0
    cost = entry_cost(
        {"origin": rec["origin"], "key": rec["key"], "value": rec["value"]}
    )
    codes = []
    # An overwrite releases the old row's bytes before the new cost is booked.
    old_bytes = current["bytes"] if current is not None else 0
    if _bucket_bytes(bucket) - old_bytes + cost > QUOTA:
        codes.append("quota-exceeded")
    # The entry cap is counted per bucket; replacing a key adds no new row.
    projected = len(bucket) - (1 if current is not None else 0) + 1
    if projected > MAX_ENTRIES:
        codes.append("too-many-entries")
    return tuple(sorted(codes)), cost


def screen(state, entry):
    """Return the verdict for one write against the current buckets."""
    _check_state(state)
    rec = _check_entry(entry)
    bucket = state["buckets"].get(rec["origin"], {})
    codes, cost = _verdict(bucket, rec)
    return {"ok": not codes, "codes": codes, "cost": cost}


def write(state, raws, now):
    """Apply one batch of writes in order and store it atomically."""
    _check_state(state)
    if not isinstance(now, int) or isinstance(now, bool):
        raise ValueError("invalid time")
    if not isinstance(raws, (list, tuple)):
        raise ValueError("invalid batch")
    # The whole batch is parsed first; any malformed row raises before the
    # caller's ledger is ever touched.
    parsed = []
    for item in raws:
        if isinstance(item, str):
            parsed.append(parse_entry(item))
        elif isinstance(item, dict):
            parsed.append(_check_entry(item))
        else:
            raise ValueError("invalid entry")
    # Every mutation happens on a private copy so the caller's state is stable.
    snapshot = _copy(state)
    written = []
    reports = []
    for rec in parsed:
        origin = rec["origin"]
        key = rec["key"]
        target = origin + "/" + key
        bucket = snapshot["buckets"].get(origin, {})
        codes, cost = _verdict(bucket, rec)
        if codes:
            reports.append({"target": target, "codes": codes, "outcome": "refuse"})
            continue
        snapshot["buckets"].setdefault(origin, {})[key] = {
            "ver": rec["ver"],
            "value": rec["value"],
            "bytes": cost,
            "expires_at": now + rec["ttl"],
        }
        snapshot["writes"] = snapshot["writes"] + 1
        written.append(target)
        reports.append({"target": target, "codes": (), "outcome": "store"})
    reports.sort(key=lambda row: row["target"])
    return {
        "state": snapshot,
        "written": tuple(sorted(set(written))),
        "reports": tuple(reports),
        "codes": [] if written else ["no-writes"],
    }


def read(state, origin, key, now):
    """Return ``(value,)``, ``('missing',)`` or ``('expired',)``."""
    _check_state(state)
    if not isinstance(now, int) or isinstance(now, bool):
        raise ValueError("invalid time")
    folded = _fold_origin(origin)
    target = _fold_key(key)
    bucket = state["buckets"].get(folded, {})
    row = bucket.get(target)
    if row is None:
        return ("missing",)
    # Expiry is inclusive (expires_at <= now); reading never deletes the row.
    if row["expires_at"] <= now:
        return ("expired",)
    return (row["value"],)


def expire(state, now):
    """Drop every entry whose expiry has been reached; repeats are inert."""
    _check_state(state)
    if not isinstance(now, int) or isinstance(now, bool):
        raise ValueError("invalid time")
    snapshot = _copy(state)
    dropped = []
    for origin in sorted(snapshot["buckets"]):
        bucket = snapshot["buckets"][origin]
        for key in sorted(bucket):
            # An entry expiring exactly at ``now`` must be removed.
            if bucket[key]["expires_at"] <= now:
                dropped.append(origin + "/" + key)
                del bucket[key]
        if not bucket:
            del snapshot["buckets"][origin]
    return {"state": snapshot, "dropped": tuple(sorted(dropped))}


def summary(state):
    """Report the buckets without mutating them."""
    _check_state(state)
    entries = sum(len(bucket) for bucket in state["buckets"].values())
    return {
        "buckets": len(state["buckets"]),
        "entries": entries,
        "bytes": sum(_bucket_bytes(bucket) for bucket in state["buckets"].values()),
        "writes": state["writes"],
    }
