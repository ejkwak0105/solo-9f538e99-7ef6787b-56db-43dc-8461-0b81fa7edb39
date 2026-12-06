"""Redis-backed tile cache + prewarm run journal, isolated by tile prefix.

Isolation model
---------------
* Tile *value* keys keep the historical scheme exactly:
  ``{TILE_KEY_PREFIX}{tile_id}`` (the default prefix is ``tile:``).  This is
  the key the business read path uses, so the cache key layout never changes.
* Metadata hashes, the run journal, the run index and the single-flight lock
  are internal state.  They are namespaced by a ``scope`` derived from
  ``TILE_KEY_PREFIX`` (see :func:`derive_scope`).  Panels configured with
  different prefixes therefore never share touched markers, run history or
  task locks; panels sharing one prefix still share one task lock.
* Upgrade compatibility: before prefix scoping existed all internal state
  lived at global keys (``tile-meta:<tile_id>``, ``prewarm:run:<id>``,
  ``prewarm:runs``, ``prewarm:lock``).  Such records carry no prefix
  attribution and are treated as *prefix unknown*.  The prewarm Lua script
  still consults the legacy metadata marker, so an old update/invalidate mark
  keeps blocking same-id backfill and the outcome explains why; legacy run
  records remain reachable at their original ``/runs/<id>`` links and are
  labelled prefix unknown.  New code never writes to or deletes legacy keys,
  so the original Redis data is preserved.

Invariants
----------
* A prewarm write is only allowed when the tile key is absent, the tile has
  not been explicitly updated/invalidated since the snapshot (in this
  panel's scope *or* in the legacy prefix-unknown marker), and the snapshot
  expiry is still in the future.  The whole check-and-write is one Lua script,
  so it cannot interleave with an explicit write/invalidate.
* Every explicit write or invalidate marks the tile as ``touched`` in this
  panel's scoped metadata.  The marker is never cleared by prewarm, so a
  later miss cannot resurrect the snapshot's old path.  A newer explicit
  write simply supplies a new value.
* The journal lives in Redis alongside the tile data, so a retry after a
  process restart or a lost HTTP reply keeps the earlier outcomes.
"""

from __future__ import annotations

import hashlib
import json
import re
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime

import redis

from .snapshot import SnapshotTile

RESULT_LABELS = {
    "recovered": "已恢复",
    "already_present": "已存在，跳过",
    "touched_after_snapshot": "快照后已更新/失效，跳过",
    "expired": "已过期，跳过",
    "error": "写入失败",
}

RESULT_CLASSES = {
    "recovered": "ok",
    "already_present": "muted",
    "touched_after_snapshot": "warn",
    "expired": "muted",
    "error": "danger",
}

LAST_ACTION_LABELS = {
    "write": "页面写入新路径",
    "invalidate": "页面失效",
    "prewarm": "快照预热",
}

RUN_STATUS_LABELS = {
    "running": "运行中",
    "completed": "已完成",
    "completed_with_errors": "完成但有错误",
    "interrupted": "已中断",
}

RUN_STATUS_CLASSES = {
    "running": "running",
    "completed": "ok",
    "completed_with_errors": "warn",
    "interrupted": "danger",
}

# Legacy (pre-isolation) global key families.  These are only read for
# backward compatibility with an existing Redis database; new state is written
# under the scope-scoped families below.
LEGACY_META_KEY_PREFIX = "tile-meta:"
LEGACY_RUN_KEY_PREFIX = "prewarm:run:"
LEGACY_RUN_INDEX_KEY = "prewarm:runs"
LEGACY_RUN_LOCK_KEY = "prewarm:lock"

# Scoped key families.  The scope segment is derived from TILE_KEY_PREFIX.
META_KEY_PREFIX = "tile-meta:"
RUN_KEY_PREFIX = "prewarm:run:"
RUN_INDEX_KEY = "prewarm:runs"
RUN_LOCK_KEY = "prewarm:lock"

LEGACY_SCOPE = "legacy_unknown"

RUN_LOCK_TTL_SECONDS = 20
RUN_STALE_AFTER_SECONDS = 15
RUN_HISTORY_LIMIT = 100
RUN_RETENTION_SECONDS = 30 * 24 * 3600

_SCOPE_SLUG_RE = re.compile(r"[^A-Za-z0-9]+")


def derive_scope(tile_key_prefix: str) -> str:
    """Return a stable, Redis-key-safe namespace id for a tile-key prefix.

    The slug keeps the scope human-readable in ``redis-cli`` / key listings;
    the short hash of the raw prefix makes distinct prefixes that slugify to
    the same token (e.g. ``tile:a:`` and ``tile-a-``) impossible to collide.
    """
    raw = (tile_key_prefix or "").strip()
    slug = _SCOPE_SLUG_RE.sub("-", raw).strip("-").lower() or "default"
    digest = hashlib.sha1(raw.encode("utf-8")).hexdigest()[:8]
    return f"{slug}-{digest}"


PREWARM_LUA = """
-- KEYS[1] tile value key (unchanged scheme: TILE_KEY_PREFIX + tile_id)
-- KEYS[2] this panel's scoped metadata hash
-- KEYS[3] legacy global metadata hash (prefix-unknown marker; may be KEYS[2])
-- ARGV[1] source path, ARGV[2] original expiry epoch, ARGV[3] now epoch,
-- ARGV[4] snapshot id, ARGV[5] scope id
local current = redis.call('GET', KEYS[1])
if redis.call('HEXISTS', KEYS[2], 'touched') == 1 then
  return {'touched_after_snapshot', current or '', 'own'}
end
-- Old database markers were written before prefix scoping and never recorded
-- which TILE_KEY_PREFIX they belonged to.  They stay safety blockers.
if KEYS[3] ~= KEYS[2] and redis.call('HEXISTS', KEYS[3], 'touched') == 1 then
  return {'touched_after_snapshot', current or '', 'legacy_unknown'}
end
if current then
  return {'already_present', current, 'own'}
end
if tonumber(ARGV[2]) <= tonumber(ARGV[3]) then
  return {'expired', '', 'own'}
end
redis.call('SET', KEYS[1], ARGV[1])
redis.call('EXPIREAT', KEYS[1], ARGV[2])
redis.call('HSET', KEYS[2],
  'prewarmed', '1',
  'last_action', 'prewarm',
  'last_action_at', ARGV[3],
  'expires_at', ARGV[2],
  'snapshot_id', ARGV[4],
  'scope', ARGV[5])
return {'recovered', '', 'own'}
"""

WRITE_LUA = """
-- KEYS[1] tile key, KEYS[2] scoped metadata key
-- ARGV[1] new path, ARGV[2] ttl seconds, ARGV[3] now epoch, ARGV[4] scope id
local expiry = tonumber(ARGV[3]) + tonumber(ARGV[2])
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
redis.call('HINCRBY', KEYS[2], 'generation', 1)
redis.call('HSET', KEYS[2],
  'touched', '1',
  'last_action', 'write',
  'last_action_at', ARGV[3],
  'path', ARGV[1],
  'expires_at', tostring(expiry),
  'scope', ARGV[4])
return 1
"""

INVALIDATE_LUA = """
-- KEYS[1] tile key, KEYS[2] scoped metadata key
-- ARGV[1] now epoch, ARGV[2] scope id
local existed = redis.call('EXISTS', KEYS[1])
redis.call('DEL', KEYS[1])
redis.call('HINCRBY', KEYS[2], 'generation', 1)
redis.call('HSET', KEYS[2],
  'touched', '1',
  'last_action', 'invalidate',
  'last_action_at', ARGV[1],
  'scope', ARGV[2])
redis.call('HDEL', KEYS[2], 'expires_at', 'path')
return existed
"""

REFRESH_LOCK_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('EXPIRE', KEYS[1], ARGV[2])
end
return 0
"""

RELEASE_LOCK_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"""


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def utc_iso(ts: int | None) -> str:
    if ts is None:
        return ""
    return datetime.fromtimestamp(int(ts), tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _text(value) -> str | None:
    if value is None:
        return None
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    return str(value)


def _int(value, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _outcome_for(
    status: str,
    tile: SnapshotTile,
    existing_path: str | None,
    marker_source: str | None = None,
) -> PrewarmOutcome:
    expiry_iso = tile.original_expiry_iso
    if status == "recovered":
        return PrewarmOutcome(status, f"按原到期时刻 {expiry_iso} 写入源站路径", None, marker_source)
    if status == "already_present":
        if existing_path and existing_path != tile.source_path:
            return PrewarmOutcome(
                status,
                f"新库已有该瓦片（路径与快照不同，保持现状）: {existing_path}",
                existing_path,
                marker_source,
            )
        return PrewarmOutcome(status, "新库已有该瓦片，保持现状", existing_path, marker_source)
    if status == "touched_after_snapshot":
        if marker_source == LEGACY_SCOPE:
            detail = (
                "跳过：该瓦片带有升级前旧库留下的更新/失效标记，"
                "而旧标记未记录所属 TILE_KEY_PREFIX（前缀未知）；"
                "按既有安全规则禁止回写旧路径，为防止旧快照路径借其他面板回填复活，"
                "继续阻止同编号瓦片回填"
            )
            if existing_path:
                detail += f"；本前缀键当前值: {existing_path}"
            return PrewarmOutcome(
                status, detail, existing_path or None, LEGACY_SCOPE
            )
        detail = "快照之后该瓦片已被本前缀面板更新或失效，禁止回写旧路径"
        if existing_path:
            detail += f"；当前路径: {existing_path}"
        return PrewarmOutcome(
            status, detail, existing_path or None, marker_source or "own"
        )
    if status == "expired":
        return PrewarmOutcome(status, f"原到期时刻 {expiry_iso} 已过，不补写", None, marker_source)
    return PrewarmOutcome(status, "未知结果", existing_path, marker_source)


@dataclass
class TileState:
    tile_id: str
    cached: bool
    path: str | None = None
    ttl: int = -2
    expires_at: int | None = None
    touched: bool = False
    last_action: str | None = None
    last_action_at: int | None = None
    generation: int = 0
    prewarmed: bool = False
    snapshot_id: str | None = None
    # A touched marker at the legacy global key (prefix unknown) that this
    # panel's own scope does not have.
    legacy_touched: bool = False
    legacy_last_action: str | None = None

    @property
    def state_label(self) -> str:
        if self.cached:
            return "已缓存"
        if self.touched:
            return "未命中（已更新/失效）"
        if self.legacy_touched:
            return "未命中（旧标记·前缀未知）"
        return "未命中"

    @property
    def state_class(self) -> str:
        if self.cached:
            return "ok"
        if self.touched or self.legacy_touched:
            return "warn"
        return "muted"


@dataclass
class PrewarmOutcome:
    status: str
    detail: str
    existing_path: str | None = None
    marker_source: str | None = None  # "own" | "legacy_unknown" | None


# ---------------------------------------------------------------------------
# Store
# ---------------------------------------------------------------------------


class TileStore:
    def __init__(
        self,
        client: redis.Redis,
        *,
        snapshot_id: str,
        tile_key_prefix: str = "tile:",
        meta_key_prefix: str = META_KEY_PREFIX,
        scope: str | None = None,
        lock_stale_seconds: int = RUN_STALE_AFTER_SECONDS,
    ) -> None:
        self.client = client
        self.snapshot_id = snapshot_id
        # Tile value keys keep the existing TILE_KEY_PREFIX + tile_id scheme.
        self.tile_key_prefix = tile_key_prefix
        # Internal state is namespaced by a scope derived from that prefix.
        self.meta_key_prefix = meta_key_prefix
        self.scope = scope or derive_scope(tile_key_prefix)
        self.lock_stale_seconds = lock_stale_seconds
        self._prewarm_script = client.register_script(PREWARM_LUA)
        self._write_script = client.register_script(WRITE_LUA)
        self._invalidate_script = client.register_script(INVALIDATE_LUA)

    # -- keys ---------------------------------------------------------------
    def tile_key(self, tile_id: str) -> str:
        return f"{self.tile_key_prefix}{tile_id}"

    def meta_key(self, tile_id: str) -> str:
        return f"{self.meta_key_prefix}{self.scope}:{tile_id}"

    @staticmethod
    def legacy_meta_key(tile_id: str) -> str:
        """The pre-isolation global metadata key (prefix-unknown marker)."""
        return f"{LEGACY_META_KEY_PREFIX}{tile_id}"

    def _run_key(self, run_id: str) -> str:
        return f"{RUN_KEY_PREFIX}{self.scope}:{run_id}"

    def _items_key(self, run_id: str) -> str:
        return f"{self._run_key(run_id)}:items"

    @property
    def run_index_key(self) -> str:
        return f"{RUN_INDEX_KEY}:{self.scope}"

    @property
    def lock_key(self) -> str:
        return f"{RUN_LOCK_KEY}:{self.scope}"

    @staticmethod
    def _legacy_run_key(run_id: str) -> str:
        return f"{LEGACY_RUN_KEY_PREFIX}{run_id}"

    @staticmethod
    def _legacy_items_key(run_id: str) -> str:
        return f"{LEGACY_RUN_KEY_PREFIX}{run_id}:items"

    # -- cache operations ---------------------------------------------------
    def prewarm_tile(self, tile: SnapshotTile, now: int) -> PrewarmOutcome:
        raw = self._prewarm_script(
            keys=[
                self.tile_key(tile.tile_id),
                self.meta_key(tile.tile_id),
                self.legacy_meta_key(tile.tile_id),
            ],
            args=[tile.source_path, tile.original_expiry, now, self.snapshot_id, self.scope],
        )
        status = _text(raw[0]) if raw else "error"
        existing = _text(raw[1]) if raw and len(raw) > 1 else None
        marker_source = _text(raw[2]) if raw and len(raw) > 2 else None
        return _outcome_for(status, tile, existing or None, marker_source)

    def write_tile(self, tile_id: str, path: str, ttl_seconds: int, now: int) -> None:
        self._write_script(
            keys=[self.tile_key(tile_id), self.meta_key(tile_id)],
            args=[path, ttl_seconds, now, self.scope],
        )

    def invalidate_tile(self, tile_id: str, now: int) -> bool:
        existed = self._invalidate_script(
            keys=[self.tile_key(tile_id), self.meta_key(tile_id)],
            args=[now, self.scope],
        )
        return bool(_int(existed))

    # -- inspection ---------------------------------------------------------
    def inspect_tile(self, tile_id: str, now: int) -> TileState:
        pipe = self.client.pipeline(transaction=False)
        pipe.get(self.tile_key(tile_id))
        pipe.ttl(self.tile_key(tile_id))
        pipe.hgetall(self.meta_key(tile_id))
        pipe.hgetall(self.legacy_meta_key(tile_id))
        path, ttl, meta, legacy_meta = pipe.execute()
        return self._state_from(tile_id, path, ttl, meta, now, legacy_meta)

    def inspect_tiles(self, tile_ids: Iterable[str], now: int) -> dict[str, TileState]:
        tile_ids = list(tile_ids)
        if not tile_ids:
            return {}
        pipe = self.client.pipeline(transaction=False)
        for tile_id in tile_ids:
            pipe.get(self.tile_key(tile_id))
            pipe.ttl(self.tile_key(tile_id))
            pipe.hgetall(self.meta_key(tile_id))
            pipe.hgetall(self.legacy_meta_key(tile_id))
        results = pipe.execute()
        states: dict[str, TileState] = {}
        for index, tile_id in enumerate(tile_ids):
            path, ttl, meta, legacy_meta = results[index * 4 : index * 4 + 4]
            states[tile_id] = self._state_from(
                tile_id, path, ttl, meta, now, legacy_meta
            )
        return states

    @staticmethod
    def _state_from(
        tile_id: str, path, ttl, meta, now: int, legacy_meta=None
    ) -> TileState:
        meta = meta or {}
        legacy_meta = legacy_meta or {}
        path_text = _text(path)
        ttl_int = _int(ttl, -2)
        cached = ttl_int != -2
        expires_at = None
        if cached:
            recorded = meta.get("expires_at")
            expires_at = _int(recorded, 0) or (now + ttl_int if ttl_int > 0 else None)
        last_at = meta.get("last_action_at")
        own_touched = _int(meta.get("touched")) == 1
        legacy_touched = _int(legacy_meta.get("touched")) == 1
        return TileState(
            tile_id=tile_id,
            cached=cached,
            path=path_text,
            ttl=ttl_int,
            expires_at=expires_at,
            touched=own_touched,
            last_action=_text(meta.get("last_action")),
            last_action_at=_int(last_at, 0) or None,
            generation=_int(meta.get("generation")),
            prewarmed=_int(meta.get("prewarmed")) == 1,
            snapshot_id=_text(meta.get("snapshot_id")),
            # Legacy markers only add UI signal when this scope has no own mark.
            legacy_touched=legacy_touched and not own_touched,
            legacy_last_action=_text(legacy_meta.get("last_action")),
        )

    # -- run lock (per scope) -------------------------------------------------
    def acquire_run_lock(self, holder: str, ttl: int = RUN_LOCK_TTL_SECONDS) -> bool:
        return bool(self.client.set(self.lock_key, holder, nx=True, ex=ttl))

    def refresh_run_lock(self, holder: str, ttl: int = RUN_LOCK_TTL_SECONDS) -> bool:
        return bool(self.client.eval(REFRESH_LOCK_LUA, 1, self.lock_key, holder, ttl))

    def release_run_lock(self, holder: str) -> None:
        self.client.eval(RELEASE_LOCK_LUA, 1, self.lock_key, holder)

    def run_lock_holder(self) -> str | None:
        return _text(self.client.get(self.lock_key))

    def live_lock_holder(
        self, now: int, *, stale_after: int | None = None
    ) -> str | None:
        """Return the holder only if its run is genuinely still running.

        A lock left behind by a dead process must not block a retry until its
        TTL runs out, so staleness is judged by the run heartbeat.
        """
        holder = self.run_lock_holder()
        if not holder:
            return None
        live = self.run_liveness(holder)
        if live is None or live["status"] != "running":
            return None
        window = self.lock_stale_seconds if stale_after is None else stale_after
        if now - live["heartbeat_at"] > window:
            return None
        return holder

    def start_run_lock(
        self,
        run_id: str,
        now: int,
        *,
        ttl: int = RUN_LOCK_TTL_SECONDS,
        stale_after: int | None = None,
    ) -> tuple[bool, str | None]:
        """Acquire the single-flight lock, taking over an abandoned one.

        Returns ``(acquired, previous_holder)``.  A holder is considered
        abandoned when its run does not exist, is no longer running, or has
        not refreshed its heartbeat for ``stale_after`` seconds — the normal
        case after an interrupted prewarm.
        """
        if self.acquire_run_lock(run_id, ttl):
            return True, None
        previous = self.run_lock_holder()
        if not previous:
            return self.acquire_run_lock(run_id, ttl), None
        live = self.run_liveness(previous)
        window = self.lock_stale_seconds if stale_after is None else stale_after
        abandoned = (
            live is None
            or live["status"] != "running"
            or now - live["heartbeat_at"] > window
        )
        if not abandoned:
            return False, previous
        self.release_run_lock(previous)
        if live is not None and live["status"] == "running":
            self._mark_interrupted(previous, now)
        return self.acquire_run_lock(run_id, ttl), previous

    def takeover_hint(
        self, now: int, *, stale_after: int | None = None
    ) -> tuple[str, int] | None:
        """Explain why a retry is currently refused.

        Returns ``(holder, seconds_until_takeover)`` when the lock is held by a
        run whose heartbeat is merely still warm, ``None`` otherwise.
        """
        holder = self.run_lock_holder()
        if not holder:
            return None
        live = self.run_liveness(holder)
        if live is None or live["status"] != "running":
            return None
        window = self.lock_stale_seconds if stale_after is None else stale_after
        remaining = window - (now - live["heartbeat_at"])
        if remaining <= 0:
            return None
        return holder, remaining

    # -- run journal (per scope, plus read-only legacy fallback) -------------
    @staticmethod
    def new_run_id(now: int) -> str:
        stamp = datetime.fromtimestamp(now, tz=UTC).strftime("%Y%m%dT%H%M%SZ")
        return f"{stamp}-{uuid.uuid4().hex[:8]}"

    def create_run(
        self,
        *,
        snapshot_id: str,
        snapshot_at: int,
        total: int,
        now: int,
        run_id: str | None = None,
    ) -> dict:
        run_id = run_id or self.new_run_id(now)
        meta_key = self._run_key(run_id)
        pipe = self.client.pipeline(transaction=True)
        pipe.hset(
            meta_key,
            mapping={
                "run_id": run_id,
                "snapshot_id": snapshot_id,
                "snapshot_at": snapshot_at,
                "status": "running",
                "started_at": now,
                "heartbeat_at": now,
                "total": total,
                "processed": 0,
                "recovered": 0,
                "skipped": 0,
                "present": 0,
                "touched": 0,
                "expired": 0,
                "errors": 0,
                "scope": self.scope,
                "tile_key_prefix": self.tile_key_prefix,
            },
        )
        pipe.expire(meta_key, RUN_RETENTION_SECONDS + 3600)
        pipe.lpush(self.run_index_key, run_id)
        pipe.ltrim(self.run_index_key, 0, RUN_HISTORY_LIMIT - 1)
        pipe.execute()
        return {
            "run_id": run_id,
            "status": "running",
            "started_at": now,
            "total": total,
        }

    def record_item(self, run_id: str, item: dict, now: int) -> None:
        meta_key = self._run_key(run_id)
        items_key = self._items_key(run_id)
        pipe = self.client.pipeline(transaction=True)
        pipe.hset(items_key, item["tile_id"], json.dumps(item, ensure_ascii=False))
        pipe.expire(items_key, RUN_RETENTION_SECONDS)
        pipe.hset(meta_key, mapping={"heartbeat_at": now, "processed": item["seq"] + 1})
        pipe.execute()

    def heartbeat_run(self, run_id: str, now: int) -> None:
        meta_key = self._run_key(run_id)
        if self.client.exists(meta_key):
            self.client.hset(meta_key, "heartbeat_at", now)

    def finish_run(self, run_id: str, status: str, counts: dict, now: int) -> None:
        meta_key = self._run_key(run_id)
        mapping = {
            "status": status,
            "finished_at": now,
            "heartbeat_at": now,
            "processed": counts["processed"],
            "recovered": counts["recovered"],
            "skipped": counts["skipped"],
            "present": counts["present"],
            "touched": counts["touched"],
            "expired": counts["expired"],
            "errors": counts["errors"],
        }
        self.client.hset(meta_key, mapping=mapping)
        self.client.expire(meta_key, RUN_RETENTION_SECONDS)

    def run_liveness(self, run_id: str) -> dict | None:
        meta = self.client.hgetall(self._run_key(run_id))
        if not meta:
            return None
        return {
            "run_id": run_id,
            "status": _text(meta.get("status")) or "running",
            "heartbeat_at": _int(meta.get("heartbeat_at")),
        }

    def abandon_run(self, run_id: str, now: int, reason: str) -> None:
        """Close out a run that lost the single-flight race / never started."""
        self.client.hset(
            self._run_key(run_id),
            mapping={
                "status": "interrupted",
                "interrupted_at": now,
                "abort_reason": reason,
                "finished_at": now,
            },
        )

    def _mark_interrupted(self, run_id: str, now: int) -> None:
        self.client.hset(
            self._run_key(run_id),
            mapping={"status": "interrupted", "interrupted_at": now},
        )

    def mark_interrupted_runs(
        self, now: int, *, stale_after: int = 60, scan: int = 40
    ) -> list[str]:
        """Flag abandoned ``running`` runs in this scope so history reads honestly.

        The run holding the live scoped lock is skipped: it is demonstrably
        being executed, even if this page instance does not own its thread.

        Legacy global records are intentionally never rewritten here (the
        upgrade promise is to preserve the old database byte-for-byte); their
        staleness is derived at read time by ``_run_from_meta``.
        """
        marked: list[str] = []
        live_holder = self.live_lock_holder(now)
        run_ids = self.client.lrange(self.run_index_key, 0, scan - 1)
        for run_id in run_ids:
            if live_holder is not None and run_id == live_holder:
                continue
            live = self.run_liveness(run_id)
            if (
                live is not None
                and live["status"] == "running"
                and (
                    now - live["heartbeat_at"] > stale_after
                    or live["heartbeat_at"] <= 0
                )
            ):
                self._mark_interrupted(run_id, now)
                marked.append(run_id)
        return marked

    def get_run(self, run_id: str, now: int | None = None) -> dict | None:
        now = int(now if now is not None else datetime.now(UTC).timestamp())
        meta = self.client.hgetall(self._run_key(run_id))
        prefix_scope = self.scope
        items_key = self._items_key(run_id)
        if not meta:
            # Original link to a pre-isolation record: keep it opening, but
            # label it prefix unknown rather than pretending it belongs here.
            legacy_meta = self.client.hgetall(self._legacy_run_key(run_id))
            if not legacy_meta:
                return None
            meta = legacy_meta
            items_key = self._legacy_items_key(run_id)
            prefix_scope = LEGACY_SCOPE
        raw_items = self.client.hgetall(items_key)
        items = []
        for payload in raw_items.values():
            try:
                items.append(json.loads(payload))
            except (TypeError, ValueError):
                continue
        items.sort(key=lambda item: item.get("seq", 0))
        return self._run_from_meta(meta, items, now, prefix_scope=prefix_scope)

    def list_runs(self, limit: int = 8, now: int | None = None) -> list[dict]:
        now = int(now if now is not None else datetime.now(UTC).timestamp())
        runs: list[dict] = []
        seen: set[str] = set()

        run_ids = self.client.lrange(self.run_index_key, 0, max(limit - 1, 0))
        if run_ids:
            pipe = self.client.pipeline(transaction=False)
            for run_id in run_ids:
                pipe.hgetall(self._run_key(run_id))
            metas = pipe.execute()
            for run_id, meta in zip(run_ids, metas):
                if not meta:
                    continue
                seen.add(run_id)
                runs.append(
                    self._run_from_meta(meta, [], now, prefix_scope=self.scope)
                )

        # Append legacy (prefix-unknown) records so the upgraded panels still
        # expose the old history; they are never mixed into a scope's own
        # new-task list beyond this clearly labelled compatibility section.
        legacy_ids = self.client.lrange(LEGACY_RUN_INDEX_KEY, 0, max(limit - 1, 0))
        if legacy_ids:
            pipe = self.client.pipeline(transaction=False)
            for run_id in legacy_ids:
                pipe.hgetall(self._legacy_run_key(run_id))
            metas = pipe.execute()
            for run_id, meta in zip(legacy_ids, metas):
                if not meta or run_id in seen:
                    continue
                runs.append(
                    self._run_from_meta(meta, [], now, prefix_scope=LEGACY_SCOPE)
                )

        return runs[:limit]

    def _run_from_meta(
        self, meta: dict, items: list[dict], now: int, *, prefix_scope: str
    ) -> dict:
        prefix_known = prefix_scope != LEGACY_SCOPE
        run = {
            "run_id": _text(meta.get("run_id")) or "",
            "snapshot_id": _text(meta.get("snapshot_id")) or "",
            "snapshot_at": _int(meta.get("snapshot_at")),
            "status": _text(meta.get("status")) or "running",
            "started_at": _int(meta.get("started_at")),
            "finished_at": _int(meta.get("finished_at")) or None,
            "interrupted_at": _int(meta.get("interrupted_at")) or None,
            "heartbeat_at": _int(meta.get("heartbeat_at")),
            "total": _int(meta.get("total")),
            "processed": _int(meta.get("processed")),
            "recovered": _int(meta.get("recovered")),
            "skipped": _int(meta.get("skipped")),
            "present": _int(meta.get("present")),
            "touched": _int(meta.get("touched")),
            "expired": _int(meta.get("expired")),
            "errors": _int(meta.get("errors")),
            "items": items,
            "prefix_scope": prefix_scope,
            "prefix_known": prefix_known,
            "tile_key_prefix": (
                _text(meta.get("tile_key_prefix"))
                if prefix_known
                else ""
            ),
        }
        run["status_label"] = RUN_STATUS_LABELS.get(run["status"], run["status"])
        run["status_class"] = RUN_STATUS_CLASSES.get(run["status"], "muted")
        run["stale"] = run["status"] == "running" and (
            run["heartbeat_at"] <= 0 or now - run["heartbeat_at"] > 60
        )
        run["finished_at_iso"] = utc_iso(run["finished_at"])
        run["started_at_iso"] = utc_iso(run["started_at"])
        return run
