"""Regression tests for TILE_KEY_PREFIX isolation on a shared Redis.

Covers the upgrade requirements from the multi-panel incident:

* same tile id on two prefixes: write / invalidate on one side never changes
  the other side's value, marker or prewarm decision;
* different prefixes prewarm concurrently and keep independent locks, while
  the same prefix still shares one single-flight lock;
* pre-isolation global markers (``tile-meta:<id>`` touched) still block
  same-id backfill with an explicit "prefix unknown" reason and the legacy
  keys are preserved;
* pre-isolation run records still open at their original link, labelled
  prefix unknown, while new runs are only visible inside their own scope.

All tests run against the disposable real Redis from ``conftest.py``.
"""

from __future__ import annotations

import json
import threading
import time

from app import create_app
from app.prewarm import run_prewarm
from app.snapshot import Snapshot, SnapshotTile
from app.store import (
    LEGACY_RUN_INDEX_KEY,
    LEGACY_RUN_KEY_PREFIX,
    LEGACY_META_KEY_PREFIX,
    TileStore,
)


def _tile(tile_id: str, expiry: int, path: str | None = None) -> SnapshotTile:
    return SnapshotTile(
        tile_id=tile_id,
        source_path=path or f"/tiles/v2/{tile_id}.png",
        original_expiry=expiry,
    )


def _snapshot(*tiles: SnapshotTile, snapshot_id: str = "snap-iso") -> Snapshot:
    return Snapshot(
        snapshot_id=snapshot_id,
        snapshot_at=int(time.time()) - 3600,
        source_cluster="test",
        tiles=tuple(tiles),
    )


def _legacy_run_item(tile_id: str) -> dict:
    now = int(time.time())
    return {
        "tile_id": tile_id,
        "source_path": f"/tiles/v2/{tile_id}.png",
        "original_expiry": now + 3600,
        "original_expiry_iso": "2099-01-01T00:00:00Z",
        "status": "recovered",
        "status_label": "已恢复",
        "status_class": "ok",
        "detail": "按原到期时刻写入源站路径",
        "existing_path": None,
        "marker_source": None,
        "at": now,
        "at_iso": "2026-12-05T22:05:00Z",
        "seq": 0,
        "run_id": "legacy-http-1",
    }


# ---------------------------------------------------------------------------
# Same tile number across two prefixes
# ---------------------------------------------------------------------------


def test_same_id_write_is_isolated_between_prefixes(rclient):
    now = int(time.time())
    tile = _tile("10/9/3", now + 3600)
    store_a = TileStore(rclient, snapshot_id="snap-iso", tile_key_prefix="iso-a:")
    store_b = TileStore(rclient, snapshot_id="snap-iso", tile_key_prefix="iso-b:")

    assert store_a.scope != store_b.scope
    assert store_a.tile_key("10/9/3") == "iso-a:10/9/3"
    assert store_b.tile_key("10/9/3") == "iso-b:10/9/3"

    # Panel A writes a new path for the shared tile number.
    store_a.write_tile("10/9/3", "/tiles/v4/10/9/3.webp", 900, now)

    # A's cache value and scoped marker exist; the old global marker family
    # must not be touched by the new scoped write.
    assert rclient.get(store_a.tile_key("10/9/3")) == "/tiles/v4/10/9/3.webp"
    assert rclient.hget(store_a.meta_key("10/9/3"), "touched") == "1"
    assert rclient.exists(f"{LEGACY_META_KEY_PREFIX}10/9/3") == 0

    # Panel B's same-number tile is still a clean miss and prewarms normally.
    state_b = store_b.inspect_tile("10/9/3", now)
    assert state_b.cached is False
    assert state_b.touched is False
    outcome_b = store_b.prewarm_tile(tile, now)
    assert outcome_b.status == "recovered"
    assert outcome_b.marker_source == "own"
    assert rclient.get(store_b.tile_key("10/9/3")) == tile.source_path

    # A's newer value was never overwritten by B's prewarm (different keys).
    assert rclient.get(store_a.tile_key("10/9/3")) == "/tiles/v4/10/9/3.webp"
    outcome_a = store_a.prewarm_tile(tile, now)
    assert outcome_a.status == "touched_after_snapshot"
    assert outcome_a.marker_source == "own"


def test_same_id_invalidate_on_one_prefix_does_not_skip_other(rclient):
    now = int(time.time())
    tile = _tile("10/9/4", now + 7200)
    store_a = TileStore(rclient, snapshot_id="snap-iso", tile_key_prefix="iso-a:")
    store_b = TileStore(rclient, snapshot_id="snap-iso", tile_key_prefix="iso-b:")

    # Both panels prewarm the same number first.
    assert store_a.prewarm_tile(tile, now).status == "recovered"
    assert store_b.prewarm_tile(tile, now).status == "recovered"
    assert rclient.exists(store_a.tile_key("10/9/4")) == 1
    assert rclient.exists(store_b.tile_key("10/9/4")) == 1

    # Only A invalidates its own copy.
    assert store_a.invalidate_tile("10/9/4", now) is True
    assert rclient.exists(store_a.tile_key("10/9/4")) == 0
    assert rclient.exists(store_b.tile_key("10/9/4")) == 1

    # A refuses to resurrect (own touched marker); B still sees its value.
    assert store_a.prewarm_tile(tile, now).status == "touched_after_snapshot"
    assert store_b.prewarm_tile(tile, now).status == "already_present"
    assert rclient.get(store_b.tile_key("10/9/4")) == tile.source_path


def test_meta_and_journal_keys_are_scoped(rclient):
    store_a = TileStore(rclient, snapshot_id="snap-iso", tile_key_prefix="tile:a:")
    store_b = TileStore(rclient, snapshot_id="snap-iso", tile_key_prefix="tile:b:")
    now = int(time.time())

    run_a = store_a.create_run(
        snapshot_id="s", snapshot_at=now, total=1, now=now, run_id="run-a-1"
    )
    store_b.create_run(
        snapshot_id="s", snapshot_at=now, total=1, now=now, run_id="run-b-1"
    )
    assert run_a["run_id"] == "run-a-1"

    assert store_a._run_key("run-a-1").startswith("prewarm:run:")
    assert store_a._run_key("run-a-1") != store_b._run_key("run-b-1")
    assert store_a.run_index_key != store_b.run_index_key
    assert store_a.lock_key != store_b.lock_key
    # Scoped keys keep the legacy families untouched.
    assert rclient.exists(LEGACY_RUN_INDEX_KEY) == 0
    assert rclient.exists(f"{LEGACY_RUN_KEY_PREFIX}run-a-1") == 0


# ---------------------------------------------------------------------------
# Parallel prewarm + lock semantics
# ---------------------------------------------------------------------------


def test_different_prefixes_prewarm_concurrently(rclient):
    now = int(time.time())
    tiles = tuple(_tile(f"10/p/{i}", now + 3600 + i) for i in range(8))
    snapshot = _snapshot(*tiles, snapshot_id="snap-parallel")
    store_a = TileStore(
        rclient, snapshot_id=snapshot.snapshot_id, tile_key_prefix="par-a:"
    )
    store_b = TileStore(
        rclient, snapshot_id=snapshot.snapshot_id, tile_key_prefix="par-b:"
    )

    run_ids: dict[str, str] = {}
    errors: list[BaseException] = []

    def _run(store: TileStore, tag: str) -> None:
        try:
            run_ids[tag] = run_prewarm(store, snapshot, sleep_seconds=0.05)
        except BaseException as exc:  # noqa: BLE001 - report from join
            errors.append(exc)

    thread_a = threading.Thread(target=_run, args=(store_a, "a"))
    thread_b = threading.Thread(target=_run, args=(store_b, "b"))
    thread_a.start()
    thread_b.start()
    thread_a.join(20)
    thread_b.join(20)

    assert not thread_a.is_alive() and not thread_b.is_alive()
    assert errors == []
    run_a = store_a.get_run(run_ids["a"])
    run_b = store_b.get_run(run_ids["b"])
    assert run_a["status"] == "completed"
    assert run_b["status"] == "completed"
    assert run_a["recovered"] == 8
    assert run_b["recovered"] == 8
    for tile in tiles:
        assert rclient.get(store_a.tile_key(tile.tile_id)) == tile.source_path
        assert rclient.get(store_b.tile_key(tile.tile_id)) == tile.source_path
    # Locks are per scope and released when the runs finish.
    assert rclient.exists(store_a.lock_key) == 0
    assert rclient.exists(store_b.lock_key) == 0


def test_same_prefix_shares_lock_but_other_prefix_does_not(rclient):
    now = int(time.time())
    store_x = TileStore(rclient, snapshot_id="s", tile_key_prefix="lock-x:")
    store_x_second = TileStore(rclient, snapshot_id="s", tile_key_prefix="lock-x:")
    store_y = TileStore(rclient, snapshot_id="s", tile_key_prefix="lock-y:")

    assert store_x.lock_key == store_x_second.lock_key
    assert store_x.lock_key != store_y.lock_key

    assert store_x.acquire_run_lock("holder-x") is True
    # Same prefix: a second store instance is the same single-flight scope.
    assert store_x_second.acquire_run_lock("other-x") is False
    # Different prefix: independent lock.
    assert store_y.acquire_run_lock("holder-y") is True

    # A warm running holder in the shared scope blocks takeover.
    store_x.create_run(
        snapshot_id="s", snapshot_at=now, total=1, now=now, run_id="holder-x"
    )
    acquired, previous = store_x_second.start_run_lock("fresh-x", now)
    assert acquired is False
    assert previous == "holder-x"

    # The other scope's lock is unaffected and its run is independent.
    assert store_y.run_lock_holder() == "holder-y"


# ---------------------------------------------------------------------------
# Legacy prefix-unknown markers and records
# ---------------------------------------------------------------------------


def test_legacy_untouched_marker_blocks_backfill_with_reason(rclient):
    now = int(time.time())
    tile = _tile("10/9/1", now + 3600)
    legacy_meta = f"{LEGACY_META_KEY_PREFIX}10/9/1"
    rclient.hset(
        legacy_meta,
        mapping={
            "touched": "1",
            "generation": "1",
            "last_action": "invalidate",
            "last_action_at": str(now - 120),
        },
    )

    store_a = TileStore(rclient, snapshot_id="snap-iso", tile_key_prefix="legacy-a:")
    store_b = TileStore(rclient, snapshot_id="snap-iso", tile_key_prefix="legacy-b:")

    for store in (store_a, store_b):
        outcome = store.prewarm_tile(tile, now)
        assert outcome.status == "touched_after_snapshot"
        assert outcome.marker_source == "legacy_unknown"
        assert "前缀未知" in outcome.detail
        assert "旧库" in outcome.detail
        assert rclient.exists(store.tile_key("10/9/1")) == 0
        # The legacy marker must remain in place (upgrade preserves old data).
        assert rclient.hget(legacy_meta, "touched") == "1"
        # The read-only fallback must not manufacture a scoped marker.
        assert rclient.exists(store.meta_key("10/9/1")) == 0

    # Inspection surfaces the legacy warning to the panel UI.
    state = store_a.inspect_tile("10/9/1", now)
    assert state.legacy_touched is True
    assert state.touched is False
    assert "前缀未知" in state.state_label


def test_legacy_run_record_opens_but_is_labelled_unknown(rclient):
    now = int(time.time())
    run_id = "legacy-run-xyz"
    meta_key = f"{LEGACY_RUN_KEY_PREFIX}{run_id}"
    items_key = f"{meta_key}:items"
    rclient.hset(
        meta_key,
        mapping={
            "run_id": run_id,
            "snapshot_id": "old-node-20261205T2200Z",
            "snapshot_at": str(now - 3600),
            "status": "completed",
            "started_at": str(now - 300),
            "finished_at": str(now - 200),
            "heartbeat_at": str(now - 200),
            "total": 1,
            "processed": 1,
            "recovered": 1,
            "skipped": 0,
            "present": 0,
            "touched": 0,
            "expired": 0,
            "errors": 0,
        },
    )
    rclient.hset(
        items_key, "10/1/1", json.dumps(_legacy_run_item("10/1/1"), ensure_ascii=False)
    )
    rclient.lpush(LEGACY_RUN_INDEX_KEY, run_id)

    store = TileStore(rclient, snapshot_id="snap-iso", tile_key_prefix="whatever:")
    run = store.get_run(run_id, now)
    assert run is not None
    assert run["prefix_known"] is False
    assert run["prefix_scope"] == "legacy_unknown"
    assert len(run["items"]) == 1
    assert run["items"][0]["tile_id"] == "10/1/1"

    listed = store.list_runs(limit=25, now=now)
    assert any(r["run_id"] == run_id and r["prefix_known"] is False for r in listed)


# ---------------------------------------------------------------------------
# HTTP-level isolation across two apps sharing one Redis
# ---------------------------------------------------------------------------


def _two_panel_apps(redis_server, rclient, snap_factory):
    base = int(time.time())
    snapshot = snap_factory(
        base,
        [
            ("10/1/1", 7200, "/tiles/v2/10/1/1.png"),
            ("10/1/2", -60, "/tiles/v2/10/1/2.png"),
            ("10/1/3", 3600, "/tiles/v2/10/1/3.png"),
            ("10/1/4", 18000, "/tiles/v2/10/1/4.png"),
        ],
    )
    url = redis_server["url"]
    app_a = create_app(
        {"TESTING": True, "REDIS_URL": url, "TILE_KEY_PREFIX": "http-a:", "PANEL_NAME": "A"},
        snapshot=snapshot,
        redis_client=rclient,
    )
    app_b = create_app(
        {"TESTING": True, "REDIS_URL": url, "TILE_KEY_PREFIX": "http-b:", "PANEL_NAME": "B"},
        snapshot=snapshot,
        redis_client=rclient,
    )
    return snapshot, app_a, app_b


def test_http_same_id_invalidate_isolated_and_legacy_link_badge(
    redis_server, rclient, snap_factory
):
    snapshot, app_a, app_b = _two_panel_apps(redis_server, rclient, snap_factory)
    client_a = app_a.test_client()
    client_b = app_b.test_client()
    store_a = app_a.extensions["tile_store"]
    store_b = app_b.extensions["tile_store"]

    # Panel A invalidates tile 10/1/1 (it was never cached: marker only).
    resp = client_a.post("/tiles/10/1/1/invalidate")
    assert resp.status_code == 302
    assert rclient.hget(store_a.meta_key("10/1/1"), "touched") == "1"
    assert rclient.exists(store_b.meta_key("10/1/1")) == 0

    status_a = client_a.get("/tiles/10/1/1/status").get_json()
    status_b = client_b.get("/tiles/10/1/1/status").get_json()
    assert status_a["touched"] is True
    assert status_b["touched"] is False
    assert status_b["cached"] is False

    # Panel B can still run its own prewarm and recover the same number.
    from app.prewarm import start_background_prewarm

    run_id_b, _ = start_background_prewarm(store_b, snapshot)
    deadline = time.time() + 5
    while time.time() < deadline:
        run_b = store_b.get_run(run_id_b)
        if run_b and run_b["status"] != "running":
            break
        time.sleep(0.02)
    run_b = store_b.get_run(run_id_b)
    assert run_b["status"] == "completed"
    item = next(i for i in run_b["items"] if i["tile_id"] == "10/1/1")
    assert item["status"] == "recovered"
    assert rclient.get(store_b.tile_key("10/1/1")) == "/tiles/v2/10/1/1.png"

    # Panel A's own invalidate marker still blocks A's same-number backfill.
    run_id_a, _ = start_background_prewarm(store_a, snapshot)
    deadline = time.time() + 5
    while time.time() < deadline:
        run_a = store_a.get_run(run_id_a)
        if run_a and run_a["status"] != "running":
            break
        time.sleep(0.02)
    run_a = store_a.get_run(run_id_a)
    assert run_a["status"] == "completed"
    item_a = next(i for i in run_a["items"] if i["tile_id"] == "10/1/1")
    assert item_a["status"] == "touched_after_snapshot"
    assert item_a["marker_source"] == "own"
    assert rclient.exists(store_a.tile_key("10/1/1")) == 0

    # Cross-prefix new run is not queryable on the other panel.
    page_a = client_a.get(f"/runs/{run_id_b}")
    assert page_a.status_code == 404
    page_b = client_b.get(f"/runs/{run_id_b}")
    assert page_b.status_code == 200
    assert run_id_b in page_b.get_data(as_text=True)

    # Legacy run link works on either panel and is labelled prefix unknown.
    legacy_id = "legacy-http-1"
    meta_key = f"{LEGACY_RUN_KEY_PREFIX}{legacy_id}"
    rclient.hset(
        meta_key,
        mapping={
            "run_id": legacy_id,
            "snapshot_id": "old-node",
            "status": "completed",
            "started_at": str(int(time.time()) - 300),
            "finished_at": str(int(time.time()) - 200),
            "heartbeat_at": str(int(time.time()) - 200),
            "total": 1,
            "processed": 1,
        },
    )
    rclient.hset(
        f"{meta_key}:items", "10/1/1",
        json.dumps(_legacy_run_item("10/1/1"), ensure_ascii=False),
    )
    rclient.lpush(LEGACY_RUN_INDEX_KEY, legacy_id)

    for client in (client_a, client_b):
        detail = client.get(f"/runs/{legacy_id}").get_data(as_text=True)
        assert legacy_id in detail
        assert "前缀未知" in detail
        runs_page = client.get("/runs").get_data(as_text=True)
        assert legacy_id in runs_page
        assert "前缀未知" in runs_page

    # The index page of each panel advertises its own prefix scope.
    assert "http-a:" in client_a.get("/").get_data(as_text=True)
    assert "http-b:" in client_b.get("/").get_data(as_text=True)
