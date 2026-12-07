"""
DIP Port Abstraction, 3-Way Broker Swappability (`Mock` / `IBKR` / `KIS`),
and Default-Mock Safety Tests for NQ Quad-Alpha V1.
"""
from __future__ import annotations

import ast
import asyncio
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from v4.adapters.ibkr import IbkrFuturesBrokerAdapter, IbkrFuturesFeed
from v4.adapters.kis_futures import KisFuturesLiveBrokerAdapter
from v4.adapters.mock_futures import MockFuturesBrokerAdapter
from v4.models import MinuteBar, OrderRequest, OrderSide, OrderStatus, OrderType, Position
from v4.nq.live_runner import NqLiveTradingRunner, build_futures_broker
from v4.nq.models import MNQ_COMM_SIDE, MNQ_POINT_VALUE, NQ_COMM_SIDE, NQ_POINT_VALUE, NqQuadConfig, round_cme_tick
from v4.nq.ports import IFuturesBrokerPort, IFuturesFeedPort, RemotePositionSummary
from v4.nq.strategies.base import EngineSignal
from v4.position_store import JsonPositionStore

REPO_ROOT = Path(__file__).resolve().parents[1]


class _FastClock:
    def now(self) -> datetime:
        return datetime.now().astimezone()

    def sync_time(self, dt: datetime) -> None:
        return None

    async def sleep(self, seconds: float) -> None:
        return None


class _FakeIbkrTwsBrokerConn:
    """In-memory ib_insync duck-typed mock matching CME fill ticks for parity & edge-case tests."""

    def __init__(self, fill_price_fn=None, fail_open_trades: bool = False, fail_cancel: bool = False, hang_market: bool = False):
        self._connected = False
        self._next_oid = 50001
        self._open_trades = []
        self._positions = []
        self._fills = []
        self.placed_orders = []
        self.cancelled_orders = []
        self.fill_price_fn = fill_price_fn
        self.fail_open_trades = fail_open_trades
        self.fail_cancel = fail_cancel
        self.hang_market = hang_market

    def isConnected(self) -> bool:
        return self._connected

    async def connectAsync(self, host: str, port: int, clientId: int = 12, timeout: float = 10.0) -> None:
        self._connected = True

    def disconnect(self) -> None:
        self._connected = False

    async def qualifyContractsAsync(self, contract):
        return [contract]

    def openTrades(self):
        if self.fail_open_trades:
            raise RuntimeError("IBKR_OPEN_TRADES_ERR")
        return list(self._open_trades)

    def positions(self):
        return list(self._positions)

    def fills(self):
        return list(self._fills)

    def placeOrder(self, contract, ib_order):
        oid = self._next_oid
        self._next_oid += 1
        setattr(ib_order, "orderId", oid)
        self.placed_orders.append((contract, ib_order))

        action = str(getattr(ib_order, "action", "BUY")).upper()
        qty = int(getattr(ib_order, "totalQuantity", 1))
        otype = str(getattr(ib_order, "orderType", "MKT")).upper()

        if otype in ("MKT", "MARKET"):
            if self.hang_market:
                st = SimpleNamespace(status="Submitted", filled=0, remaining=qty, avgFillPrice=0.0)
                return SimpleNamespace(contract=contract, order=ib_order, orderStatus=st, fills=[])
            px = float(self.fill_price_fn(contract, ib_order) if self.fill_price_fn else 21000.25)
            delta = qty if action == "BUY" else -qty
            local_sym = getattr(contract, "localSymbol", "")
            matched = next((p for p in self._positions if getattr(p.contract, "localSymbol", "") == local_sym), None)
            if matched is None:
                pv = MNQ_POINT_VALUE if str(local_sym).upper().startswith("MNQ") else NQ_POINT_VALUE
                self._positions.append(SimpleNamespace(contract=contract, position=delta, avgCost=px * pv))
            else:
                matched.position += delta
                if matched.position == 0:
                    self._positions.remove(matched)
            exec_obj = SimpleNamespace(orderId=oid, shares=qty, price=px, avgPrice=px, cumQty=qty)
            fill_rec = SimpleNamespace(contract=contract, execution=exec_obj)
            self._fills.append(fill_rec)
            st = SimpleNamespace(status="Filled", filled=qty, remaining=0, avgFillPrice=px)
            return SimpleNamespace(contract=contract, order=ib_order, orderStatus=st, fills=[fill_rec])

        st = SimpleNamespace(status="Submitted", filled=0, remaining=qty, avgFillPrice=0.0)
        tr = SimpleNamespace(contract=contract, order=ib_order, orderStatus=st, fills=[])
        self._open_trades.append(tr)
        return tr

    def cancelOrder(self, ib_order):
        self.cancelled_orders.append(getattr(ib_order, "orderId", None))
        if self.fail_cancel:
            return False
        oid = getattr(ib_order, "orderId", None)
        self._open_trades = [t for t in self._open_trades if getattr(t.order, "orderId", None) != oid]
        return True


def test_dip_abstraction_strict_encapsulation_in_live_runner():
    runner_path = REPO_ROOT / "v4" / "nq" / "live_runner.py"
    src = runner_path.read_text(encoding="utf-8")
    tree = ast.parse(src)

    # Top-level module must NEVER import concrete adapter packages directly.
    top_imports = []
    for node in tree.body:
        if isinstance(node, ast.ImportFrom) and node.module:
            top_imports.append(node.module)
        elif isinstance(node, ast.Import):
            top_imports.extend(alias.name for alias in node.names)
    assert not any(m.startswith("v4.adapters") for m in top_imports), f"Leaky concrete adapter import at top level: {top_imports}"

    # NqLiveTradingRunner must never leak KIS fields, TR IDs, or private adapter internals.
    forbidden_tokens = (
        "sll_buy_dvsn_cd",
        "ovrs_futr_fx_pdno",
        "ustl_qty",
        "inquire_unpaid_positions_checked",
        "inquire_daily_orders_checked",
        "_lookup_actual_fill",
        "_apply_local_fill",
        "_spec_for_symbol",
        "self.broker.dry_run",
        "_last_reconcile_ok",
        "_last_sync_orders_ok",
        "OTFM1411R",
        "OTFM1412R",
        "OTFM3120R",
        "OTFM3122R",
        'getattr(self.feed, "_ib"',
    )
    for tok in forbidden_tokens:
        assert tok not in src, f"Forbidden broker/feed implementation detail leaked into live_runner.py: {tok!r}"


def test_three_way_broker_swappability_parity():
    et = ZoneInfo("US/Eastern")
    sig = EngineSignal("E1_ORB", 1, 10.0, 20.0, 120, "14:50", False, 50, 0.55, 1100.0, 4)

    bars = [
        MinuteBar("NQ", datetime(2026, 12, 3, 9, 45, tzinfo=et), 21000.0, 21001.0, 20999.0, 21000.0, 500),
        MinuteBar("NQ", datetime(2026, 12, 3, 9, 46, tzinfo=et), 21000.0, 21010.0, 20998.0, 21008.0, 500),
        MinuteBar("NQ", datetime(2026, 12, 3, 9, 47, tzinfo=et), 21008.0, 21025.0, 21007.0, 21022.0, 500),
    ]

    async def _run_with_broker(broker: IFuturesBrokerPort):
        await broker.start()
        feed = IbkrFuturesFeed("NQ")
        assert isinstance(feed, IFuturesFeedPort)
        assert isinstance(broker, IFuturesBrokerPort)
        runner = NqLiveTradingRunner(feed=feed, broker=broker, config=NqQuadConfig.from_profile("dual_core"))
        for idx, b in enumerate(bars):
            runner.strategy.evaluate_bar = (lambda *_a, **_kw: sig) if idx == 0 else (lambda *_a, **_kw: None)
            await runner.process_bar(b)
        await broker.stop()
        return runner, broker.get_completed_trades()

    async def _run():
        mock_brk = MockFuturesBrokerAdapter(initial_capital=50_000.0)
        mock_brk.clock = _FastClock()

        kis_sim_brk = KisFuturesLiveBrokerAdapter(dry_run=True, initial_capital=50_000.0)
        kis_sim_brk.clock = _FastClock()

        # Match exact 1-tick adverse fill around bar close for IBKR mock TWS
        cur_ref = {"px": 21000.0}

        def _ib_px(_con, ib_order):
            action = str(getattr(ib_order, "action", "BUY")).upper()
            raw = cur_ref["px"] + (0.25 if action == "BUY" else -0.25)
            return round_cme_tick(raw, side=action)

        ib_conn = _FakeIbkrTwsBrokerConn(fill_price_fn=_ib_px)
        ib_brk = IbkrFuturesBrokerAdapter(port=7497, initial_capital=50_000.0, clock=_FastClock(), ib_factory=lambda: ib_conn)
        # Keep cur_ref updated with bar.close alongside on_bar
        orig_on_bar = ib_brk.on_bar

        def _on_bar_sync(bar: MinuteBar):
            cur_ref["px"] = bar.close
            orig_on_bar(bar)

        ib_brk.on_bar = _on_bar_sync

        r_mock, tr_mock = await _run_with_broker(mock_brk)
        r_kis, tr_kis = await _run_with_broker(kis_sim_brk)
        r_ib, tr_ib = await _run_with_broker(ib_brk)

        assert r_mock._active_trade is None and r_kis._active_trade is None and r_ib._active_trade is None
        assert len(tr_mock) == 1 and len(tr_kis) == 1 and len(tr_ib) == 1
        assert tr_mock[0].quantity == tr_kis[0].quantity == tr_ib[0].quantity == 4
        assert abs(tr_mock[0].net_pnl - tr_kis[0].net_pnl) < 1e-6
        assert abs(tr_mock[0].net_pnl - tr_ib[0].net_pnl) < 1e-6
        assert abs(r_mock._daily_pnl - r_kis._daily_pnl) < 1e-6
        assert abs(r_mock._daily_pnl - r_ib._daily_pnl) < 1e-6

    asyncio.run(_run())


def test_mock_futures_broker_adapter_behavior(tmp_path):
    async def _run():
        dt = datetime(2026, 12, 3, 9, 45, tzinfo=ZoneInfo("US/Eastern"))
        brk = MockFuturesBrokerAdapter(initial_capital=50_000.0)
        assert brk.is_simulated is True and brk.broker_name == "MOCK"
        assert brk.check_connectivity()[0] is True
        nq_s, ym = brk.resolve_symbol("NQ", as_of=dt.date())
        assert nq_s == "NQZ26" and ym == "202612"
        assert brk.contract_spec("nq_quad_alpha_v1:MNQZ26") == (MNQ_POINT_VALUE, MNQ_COMM_SIDE)
        assert brk.contract_spec("NQZ26") == (NQ_POINT_VALUE, NQ_COMM_SIDE)

        # Reduce-only on untracked symbol must NOT spawn phantom Position
        ev_r = await brk.submit_order(OrderRequest(
            symbol="MNQZ26", side=OrderSide.BUY, order_type=OrderType.MARKET,
            quantity=2, price=21000.0, asset_class="US_FUTURE", is_entry=False, reduce_only=True, created_at=dt,
        ))
        assert ev_r.status == OrderStatus.FILLED and brk.get_position("MNQZ26") is None

        # Open LONG + arm STOP + kill switch flattens cleanly and blocks new entries
        ev_e = await brk.submit_order(OrderRequest(
            symbol="MNQZ26", side=OrderSide.BUY, order_type=OrderType.MARKET,
            quantity=3, price=21000.0, asset_class="US_FUTURE", is_entry=True, created_at=dt,
        ))
        assert ev_e.filled_price == 21000.25
        ev_sl = await brk.submit_order(OrderRequest(
            symbol="MNQZ26", side=OrderSide.SELL, order_type=OrderType.STOP,
            quantity=3, price=20980.0, stop_price=20980.0, asset_class="US_FUTURE", is_entry=False, reduce_only=True, created_at=dt,
        ))
        assert ev_sl.status == OrderStatus.PENDING
        assert brk.query_remote_positions().qty_for_direction("MNQZ26", 1) == 3

        ks = await brk.emergency_kill_switch("MOCK_TEST_KS")
        assert ev_sl.order_id in ks["cancelled_orders"]
        assert any("MNQZ26:SELL:3" in x for x in ks["flattened_positions"])
        assert brk.get_position("MNQZ26") is None

        ev_blk = await brk.submit_order(OrderRequest(
            symbol="MNQZ26", side=OrderSide.BUY, order_type=OrderType.MARKET,
            quantity=1, price=21000.0, asset_class="US_FUTURE", is_entry=True, created_at=dt,
        ))
        assert ev_blk.status == OrderStatus.REJECTED

    asyncio.run(_run())


def test_ibkr_futures_broker_adapter_orders_reconcile_and_kill_switch(tmp_path):
    async def _run():
        dt = datetime(2026, 12, 3, 9, 45, tzinfo=ZoneInfo("US/Eastern"))
        conn = _FakeIbkrTwsBrokerConn(fill_price_fn=lambda c, o: 21000.25 if o.action == "BUY" else 21010.0)
        brk = IbkrFuturesBrokerAdapter(port=7497, initial_capital=50_000.0, clock=_FastClock(), ib_factory=lambda: conn, fill_timeout_sec=0.2, fill_poll_sec=0.05)
        assert brk.is_simulated is False and brk.broker_name == "IBKR_PAPER"
        assert IbkrFuturesBrokerAdapter(port=7496).broker_name == "IBKR_LIVE"

        await brk.start()
        # Submit MARKET entry + STOP + lookup fill + query positions + cancel
        ev_e = await brk.submit_order(OrderRequest(
            symbol="MNQZ6", side=OrderSide.BUY, order_type=OrderType.MARKET,
            quantity=3, price=21000.0, asset_class="US_FUTURE", is_entry=True, created_at=dt,
        ))
        assert ev_e.status == OrderStatus.FILLED and ev_e.filled_quantity == 3
        assert brk.lookup_order_fill(ev_e.order_id) == (21000.25, 3)

        ev_st = await brk.submit_order(OrderRequest(
            symbol="MNQZ6", side=OrderSide.SELL, order_type=OrderType.STOP,
            quantity=3, price=20980.0, stop_price=20980.0, asset_class="US_FUTURE", is_entry=False, reduce_only=True, created_at=dt,
        ))
        assert ev_st.status == OrderStatus.PENDING
        assert brk.is_order_still_open(ev_st.order_id) == (True, True)
        assert len(await brk.sync_open_orders()) == 1

        # Reconcile remote positions with opposite-direction TWS holding -> MUST preserve authoritative direction (-1)!
        store = JsonPositionStore(tmp_path / "ib_ledger.json")
        from v4.models import Position
        store.save({"nq_quad_alpha_v1:MNQZ6": Position(
            symbol="MNQZ6", quantity=3, avg_price=21000.25, direction=1,
            strategy_id="nq_quad_alpha_v1", metadata={"nq_trade": {"engine": "E1_ORB", "direction": 1}},
        )})
        conn._positions = [SimpleNamespace(
            contract=SimpleNamespace(symbol="MNQ", localSymbol="MNQZ6", lastTradeDateOrContractMonth="202612"),
            position=-3,
            avgCost=21010.0 * MNQ_POINT_VALUE,
        )]
        rec = brk.reconcile_positions(store)
        assert rec["MNQZ6"].direction == -1 and rec["MNQZ6"].quantity == 3
        remote_sum = brk.query_remote_positions()
        assert isinstance(remote_sum, RemotePositionSummary)
        assert remote_sum.short_qty["MNQZ6"] == 3 and remote_sum.opposite_qty_for_direction("MNQZ6", 1) == 3

        # Kill switch respects fail_cancel (refuses MARKET flatten if STOP didn't cancel!)
        conn.fail_cancel = True
        ks_blocked = await brk.emergency_kill_switch("CANCEL_FAIL_GUARD")
        assert ev_st.order_id in ks_blocked["uncancelled_orders"]
        assert ks_blocked["flattened_positions"] == []

        # Once cancel works, kill switch flattens cleanly and FILL_UNVERIFIED does not double-flatten
        conn.fail_cancel = False
        conn.hang_market = True
        ks_unv = await brk.emergency_kill_switch("UNVERIF_GUARD")
        mkt_cnt = sum(1 for _, o in conn.placed_orders if str(getattr(o, "orderType", "")).upper() in ("MKT", "MARKET"))
        # 1 from initial entry + 1 from Step 3 (Step 4 skipped because FILL_UNVERIFIED!)
        assert mkt_cnt == 2 and ks_unv["flattened_positions"] == []

        await brk.stop()

        # Feed rollover rewarm capability flag
        f_no = IbkrFuturesFeed("NQ")
        assert f_no.supports_rollover_rewarm() is False
        f_yes = IbkrFuturesFeed("NQ")
        f_yes._ib = SimpleNamespace(reqHistoricalDataAsync=lambda *a, **kw: None)
        assert f_yes.supports_rollover_rewarm() is True

    asyncio.run(_run())


def test_default_mock_cli_and_preflight():
    # Factory resolution
    assert isinstance(build_futures_broker("mock"), MockFuturesBrokerAdapter)
    ib_p = build_futures_broker("ibkr", port=7497)
    assert isinstance(ib_p, IbkrFuturesBrokerAdapter) and ib_p.broker_name == "IBKR_PAPER"
    kis_r = build_futures_broker("kis")
    assert isinstance(kis_r, KisFuturesLiveBrokerAdapter) and kis_r.dry_run is False

    # Pre-flight --broker mock --skip-tws MUST pass cleanly with exit 0 even with zero KIS creds!
    res_chk = subprocess.run(
        [sys.executable, str(REPO_ROOT / "main.py"), "nq-check-live", "--broker", "mock", "--skip-tws"],
        cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=30,
    )
    assert res_chk.returncode == 0, res_chk.stdout + res_chk.stderr

    # KIS real and IBKR live port 7496 without --yes MUST refuse execution with non-zero exit code!
    res_kis = subprocess.run(
        [sys.executable, str(REPO_ROOT / "main.py"), "nq-live", "--broker", "kis"],
        cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=30,
    )
    assert res_kis.returncode != 0 and "Live Trading Refused" in res_kis.stdout

    res_ib = subprocess.run(
        [sys.executable, str(REPO_ROOT / "main.py"), "nq-live", "--broker", "ibkr", "--port", "7496"],
        cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=30,
    )
    assert res_ib.returncode != 0 and "Live Trading Refused" in res_ib.stdout


def test_post_dip_five_confirmed_regression_fixes():
    import inspect
    import pytest
    from v4.adapters.ibkr._client import import_ibkr_module

    # Bug #4: IFuturesBrokerPort.cancel_order MUST declare qty: int = 1
    sig_cancel = inspect.signature(IFuturesBrokerPort.cancel_order)
    assert "qty" in sig_cancel.parameters and sig_cancel.parameters["qty"].default == 1

    # Bug #1: import_ibkr_module & _build_contract raise ImportError when ib_async/ib_insync absent and ib_factory is None
    with pytest.raises(ImportError):
        import_ibkr_module()
    live_brk_no_pkg = IbkrFuturesBrokerAdapter(port=7497)
    with pytest.raises(ImportError):
        live_brk_no_pkg._build_contract("MNQZ6")

    # Verify fallback order: ib_async preferred, else ib_insync
    orig_async = sys.modules.get("ib_async")
    orig_insync = sys.modules.get("ib_insync")
    try:
        sys.modules["ib_insync"] = SimpleNamespace(tag="insync")
        assert import_ibkr_module().tag == "insync"
        sys.modules["ib_async"] = SimpleNamespace(tag="async")
        assert import_ibkr_module().tag == "async"
    finally:
        if orig_async is None:
            sys.modules.pop("ib_async", None)
        else:
            sys.modules["ib_async"] = orig_async
        if orig_insync is None:
            sys.modules.pop("ib_insync", None)
        else:
            sys.modules["ib_insync"] = orig_insync

    async def _run():
        et = ZoneInfo("US/Eastern")

        # Bug #2: IbkrFuturesBrokerAdapter.cancel_order() polls through PendingCancel before succeeding
        class _PendingCancelConn(_FakeIbkrTwsBrokerConn):
            def __init__(self):
                super().__init__()
                self._cancel_polls_left = 0

            def cancelOrder(self, ib_order):
                self._cancel_polls_left = 2  # Still visible in openTrades for 2 polls
                self._pending_cancel_oid = getattr(ib_order, "orderId", None)
                return True

            def openTrades(self):
                if self._cancel_polls_left > 0:
                    self._cancel_polls_left -= 1
                    return list(self._open_trades)
                pending_oid = getattr(self, "_pending_cancel_oid", None)
                if pending_oid is not None:
                    self._open_trades = [t for t in self._open_trades if getattr(t.order, "orderId", None) != pending_oid]
                return list(self._open_trades)

        conn2 = _PendingCancelConn()
        brk2 = IbkrFuturesBrokerAdapter(
            port=7497, clock=_FastClock(), ib_factory=lambda: conn2, fill_timeout_sec=0.5, fill_poll_sec=0.1,
        )
        await brk2.start()
        ev_st = await brk2.submit_order(OrderRequest(
            symbol="MNQZ6", side=OrderSide.SELL, order_type=OrderType.STOP,
            quantity=2, price=20980.0, stop_price=20980.0, asset_class="US_FUTURE", reduce_only=True,
            created_at=datetime(2026, 12, 3, 9, 45, tzinfo=et),
        ))
        assert ev_st.status == OrderStatus.PENDING
        assert await brk2.cancel_order(ev_st.order_id, symbol="MNQZ6", qty=2) is True
        assert brk2.get_pending_orders() == []

        # Bug #3: Consecutive exit failure kill-switch records incremental flatten PnL without double-counting partial exits & resets _bars_since_exit
        brk3 = MockFuturesBrokerAdapter(initial_capital=50_000.0)
        brk3.clock = _FastClock()
        orig_sub3 = brk3.submit_order
        fail_exits = {"active": True}

        async def _sub3(req: OrderRequest):
            if fail_exits["active"] and req.reduce_only and req.order_type == OrderType.MARKET and "CONSECUTIVE_EXIT_FAILURE" not in req.tag:
                from v4.adapters._broker_common import make_reject_event
                return make_reject_event(req, datetime.now(et), "SIM_EXIT_FAIL")
            return await orig_sub3(req)

        brk3.submit_order = _sub3
        r3 = NqLiveTradingRunner(feed=IbkrFuturesFeed("NQ"), broker=brk3, config=NqQuadConfig.from_profile("dual_core"))
        r3._bars_since_exit = 500
        sig_e = EngineSignal("E1_ORB", 1, 20.0, 40.0, 120, "14:50", False, 50, 0.55, 1100.0, 5)
        r3.strategy.evaluate_bar = lambda *a, **kw: sig_e
        await r3.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 9, 45, tzinfo=et), 21000.0, 21001.0, 20999.0, 21000.0, 500))
        r3.strategy.evaluate_bar = lambda *a, **kw: None
        assert r3._active_trade is not None

        # Price drops sharply; fail twice on EOD_EXIT -> kill switch flattens at 20950.0 (net loss recorded once!)
        await r3.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 14, 50, tzinfo=et), 20950.0, 20952.0, 20949.0, 20950.0, 500))
        assert r3._active_trade.exit_fail_count == 1
        await r3.process_bar(MinuteBar("NQ", datetime(2026, 12, 3, 14, 51, tzinfo=et), 20950.0, 20951.0, 20948.0, 20950.0, 500))
        assert r3._active_trade is None
        assert r3._bars_since_exit == 0
        assert abs(r3._daily_pnl - brk3.realized_pnl) < 1e-6 and r3._daily_pnl < 0.0

    asyncio.run(_run())

    # Bug #5: nq-check-live forwards --port 7497 and respects --dry-run precedence over --broker kis
    r_ib_chk = subprocess.run(
        [sys.executable, str(REPO_ROOT / "main.py"), "nq-check-live", "--broker", "ibkr", "--port", "7497", "--skip-tws"],
        cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=30,
    )
    assert r_ib_chk.returncode == 0 and "IBKR_PAPER" in r_ib_chk.stdout

    r_dry_chk = subprocess.run(
        [sys.executable, str(REPO_ROOT / "main.py"), "nq-check-live", "--broker", "kis", "--dry-run", "--skip-tws"],
        cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=30,
    )
    assert r_dry_chk.returncode == 0 and "Broker=MOCK" in r_dry_chk.stdout


def test_final_outside_rth_and_kis_reconcile_direction(tmp_path, monkeypatch):
    """Verify outsideRth=True on IBKR Globex Stop/Limit orders and KIS reconcile direction authority."""
    dt = datetime(2026, 12, 3, 2, 0, tzinfo=ZoneInfo("US/Eastern"))
    ib_brk = IbkrFuturesBrokerAdapter(port=7497, ib_factory=lambda: _FakeIbkrTwsBrokerConn())

    reqs = [
        OrderRequest(symbol="MNQZ26", side=OrderSide.BUY, order_type=OrderType.MARKET, quantity=1, price=21000.0, asset_class="US_FUTURE", created_at=dt),
        OrderRequest(symbol="MNQZ26", side=OrderSide.SELL, order_type=OrderType.STOP, quantity=1, price=20980.0, stop_price=20980.0, asset_class="US_FUTURE", created_at=dt),
        OrderRequest(symbol="MNQZ26", side=OrderSide.SELL, order_type=OrderType.LIMIT, quantity=1, price=21050.0, asset_class="US_FUTURE", created_at=dt),
        OrderRequest(symbol="MNQZ26", side=OrderSide.SELL, order_type=OrderType.STOP_LIMIT, quantity=1, price=20979.0, stop_price=20980.0, asset_class="US_FUTURE", created_at=dt),
    ]
    # Test SimpleNamespace fallback branch (without ib_async installed)
    orders_fallback = [ib_brk._build_ib_order(r) for r in reqs]
    assert [getattr(o, "outsideRth", False) for o in orders_fallback] == [False, True, True, True]

    # Test ib_async / ib_insync constructor branch
    fake_ib_async = SimpleNamespace(
        MarketOrder=lambda action, qty, **kw: SimpleNamespace(kind="MKT", action=action, qty=qty, **kw),
        StopOrder=lambda action, qty, stop_px, **kw: SimpleNamespace(kind="STP", action=action, qty=qty, stop_px=stop_px, **kw),
        StopLimitOrder=lambda action, qty, lim_px, stop_px, **kw: SimpleNamespace(kind="STP_LMT", action=action, qty=qty, lim_px=lim_px, stop_px=stop_px, **kw),
        LimitOrder=lambda action, qty, lim_px, **kw: SimpleNamespace(kind="LMT", action=action, qty=qty, lim_px=lim_px, **kw),
    )
    monkeypatch.setitem(sys.modules, "ib_async", fake_ib_async)
    orders_mod = [ib_brk._build_ib_order(r) for r in reqs]
    assert [getattr(o, "outsideRth", False) for o in orders_mod] == [False, True, True, True]

    # 1) Unknown sll_buy_dvsn_cd preserves saved short (-1) direction and persists it
    store_unknown = JsonPositionStore(str(tmp_path / "pos_unknown.json"))
    store_unknown.save({
        "MNQZ26::nq_quad_alpha_v1": Position(
            symbol="MNQZ26", quantity=2, avg_price=21000.0, current_price=21000.0,
            strategy_id="nq_quad_alpha_v1", asset_class="US_FUTURE", venue="CME",
            contract_multiplier=MNQ_POINT_VALUE, direction=-1,
        )
    })
    kis_unknown = KisFuturesLiveBrokerAdapter(dry_run=False, initial_capital=50_000.0)
    kis_unknown.inquire_unpaid_positions_checked = lambda: (
        True,
        [{"ovrs_futr_fx_pdno": "MNQZ26", "ustl_qty": "2", "sll_buy_dvsn_cd": "", "pchs_avg_pric": "21000.0"}],
    )
    reconciled_unknown = kis_unknown.reconcile_remote_positions(store_unknown)
    assert reconciled_unknown["MNQZ26"].direction == -1

    # 2) Authoritative KIS "01" (short) overrides stale saved +1 both in memory and in PositionStore
    store_override = JsonPositionStore(str(tmp_path / "pos_override.json"))
    store_override.save({
        "MNQZ26::nq_quad_alpha_v1": Position(
            symbol="MNQZ26", quantity=2, avg_price=21000.0, current_price=21000.0,
            strategy_id="nq_quad_alpha_v1", asset_class="US_FUTURE", venue="CME",
            contract_multiplier=MNQ_POINT_VALUE, direction=1,
        )
    })
    kis_auth = KisFuturesLiveBrokerAdapter(dry_run=False, initial_capital=50_000.0)
    kis_auth.inquire_unpaid_positions_checked = lambda: (
        True,
        [{"ovrs_futr_fx_pdno": "MNQZ26", "ustl_qty": "2", "sll_buy_dvsn_cd": "01", "pchs_avg_pric": "21000.0"}],
    )
    reconciled_auth = kis_auth.reconcile_remote_positions(store_override)
    assert reconciled_auth["MNQZ26"].direction == -1
    persisted = list(store_override.load().values())
    assert len(persisted) == 1 and persisted[0].direction == -1

