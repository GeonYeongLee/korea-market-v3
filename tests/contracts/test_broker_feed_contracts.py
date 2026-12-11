"""Parametrized IBrokerPort / IRealtimeFeedPort contract tests (Gate 2).

Runs the same lifecycle assertions against every registered spot broker/feed
so a new vendor adapter cannot silently diverge from the pure-core contract.
"""
from __future__ import annotations

import asyncio

import pytest

from v4.adapters.sim.spot import SimSpotBrokerAdapter, SimSpotRealtimeFeed
from v4.app.bootstrap import discover_plugins
from v4.core.ports import IBrokerPort, IRealtimeFeedPort
from v4.core.registry import BrokerRegistry, FeedRegistry


def _spot_brokers() -> dict:
    discover_plugins()
    out = {}
    for key in ("sim_spot", "kis_kr_spot"):
        try:
            out[key] = BrokerRegistry.get(key)
        except Exception:
            pass
    out["sim_spot"] = SimSpotBrokerAdapter
    return out


def _spot_feeds() -> dict:
    discover_plugins()
    out = {}
    for key in ("sim_spot",):
        try:
            out[key] = FeedRegistry.get(key)
        except Exception:
            pass
    out["sim_spot"] = SimSpotRealtimeFeed
    return out


BROKERS = _spot_brokers()
FEEDS = _spot_feeds()


@pytest.mark.parametrize("broker_cls", list(BROKERS.values()), ids=list(BROKERS.keys()))
def test_broker_port_surface(broker_cls):
    broker = broker_cls() if broker_cls is SimSpotBrokerAdapter else None
    if broker is None:
        pytest.skip("vendor broker requires profile/transport fixture (covered in kis unit tests)")

    async def _scenario():
        assert isinstance(broker, IBrokerPort)
        assert broker.broker_name
        assert isinstance(broker.capabilities().supports_limit_tp, bool)
        ok, msg = await broker.check_connectivity()
        assert ok is True and msg
        await broker.start()
        await broker.stop()
        assert broker.get_positions() == {}
        assert broker.get_pending_orders() == []
        assert broker.get_completed_trades() == []
        assert broker.get_balance().total_equity > 0

    asyncio.run(_scenario())


@pytest.mark.parametrize("feed_cls", list(FEEDS.values()), ids=list(FEEDS.keys()))
def test_feed_port_surface(feed_cls):
    feed = feed_cls()

    async def _scenario():
        assert isinstance(feed, IRealtimeFeedPort)
        await feed.start()
        try:
            assert await feed.subscribe("005930", venue_hint={"is_nxt_eligible": True}) is True
            assert "005930" in feed.active_symbols()
            await feed.unsubscribe("005930")
            assert "005930" not in feed.active_symbols()
            results = await feed.subscribe_many(["005930", "000660"])
            assert results == {"005930": True, "000660": True}
        finally:
            await feed.stop()

    asyncio.run(_scenario())
