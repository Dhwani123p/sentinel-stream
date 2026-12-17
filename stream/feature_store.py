"""Online feature store layout in Redis.

    feat:card:{card_id}       hash {cur: <snapshot json>, prev: <snapshot json>}
    feat:merchant:{merchant}  hash {cur: ..., prev: ...}

Snapshots are aggregates as of the key's most recent transaction. Keeping the
previous snapshot lets the scorer recover the correct pre-transaction state when
the stream worker has already processed the transaction being scored.
"""

from __future__ import annotations

import json
from typing import Any

TTL_SECONDS = 7 * 24 * 3600


def card_key(card_id: str) -> str:
    return f"feat:card:{card_id}"


def merchant_key(merchant: str) -> str:
    return f"feat:merchant:{merchant}"


def pick_snapshot(
    cur_raw: bytes | str | None, prev_raw: bytes | str | None, trans_num: str
) -> dict[str, Any] | None:
    """Snapshot as of the transaction *before* `trans_num`."""
    if cur_raw is None:
        return None
    cur = json.loads(cur_raw)
    if cur.get("last_trans_num") == trans_num:
        return json.loads(prev_raw) if prev_raw else None
    return cur


class RedisFeatureStore:
    def __init__(self, url: str, timeout_s: float = 0.5) -> None:
        import redis

        self.r = redis.Redis.from_url(url, socket_timeout=timeout_s, socket_connect_timeout=1)

    def ping(self) -> bool:
        try:
            return bool(self.r.ping())
        except Exception:
            return False

    def write(self, card_id: str, card_snap: dict[str, Any], merchant: str,
              merch_snap: dict[str, Any], pipe: Any = None) -> None:
        p = pipe if pipe is not None else self.r.pipeline(transaction=False)
        for key, snap in ((card_key(card_id), card_snap), (merchant_key(merchant), merch_snap)):
            # Lua keeps cur->prev rotation atomic per key.
            p.eval(_ROTATE_LUA, 1, key, json.dumps(snap, separators=(",", ":")), TTL_SECONDS)
        if pipe is None:
            p.execute()

    def pipeline(self) -> Any:
        return self.r.pipeline(transaction=False)

    def fetch_many(
        self, txns: list[dict[str, Any]]
    ) -> list[tuple[dict[str, Any] | None, dict[str, Any] | None]]:
        """One round trip for a whole batch (HMGET per key, pipelined)."""
        p = self.r.pipeline(transaction=False)
        for t in txns:
            p.hmget(card_key(t["card_id"]), "cur", "prev")
            p.hmget(merchant_key(t["merchant"]), "cur", "prev")
        res = p.execute()
        out = []
        for i, t in enumerate(txns):
            c, m = res[2 * i], res[2 * i + 1]
            out.append((pick_snapshot(c[0], c[1], t["trans_num"]),
                        pick_snapshot(m[0], m[1], t["trans_num"])))
        return out


_ROTATE_LUA = """
local cur = redis.call('HGET', KEYS[1], 'cur')
if cur then redis.call('HSET', KEYS[1], 'prev', cur) end
redis.call('HSET', KEYS[1], 'cur', ARGV[1])
redis.call('EXPIRE', KEYS[1], ARGV[2])
return 1
"""
