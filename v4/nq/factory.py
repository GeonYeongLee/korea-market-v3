"""
Composition Root for Futures Engine Plugins (`v4/nq/factory.py`).

Wires concrete `IFuturesFeedPort` (`IbkrFuturesFeed`, `ParquetReplayFeed`),
concrete `IFuturesBrokerPort` (`MockFuturesBrokerAdapter`, `IbkrFuturesBrokerAdapter`,
`KisFuturesLiveBrokerAdapter`), `IFuturesStrategy`, `IFuturesFeatureTracker`, and
`FuturesContractSpec` into `NqLiveTradingRunner` and `FuturesEnginePlugin`.
"""
from __future__ import annotations

import logging
import signal
from datetime import date, datetime
from pathlib import Path
from typing import Callable, Optional, Union
from zoneinfo import ZoneInfo

import pandas as pd

from core import telemetry
from v4.audit_sink import JsonlAuditSink
from v4.engine_plugin import FuturesEnginePlugin
from v4.interfaces import IAuditSink, IPositionStore
from v4.nq.live_runner import NqLiveTradingRunner, configure_nq_live_logging
from v4.nq.models import FuturesContractSpec, NqQuadConfig, cme_nq_spec
from v4.nq.ports import (
    IFuturesBrokerPort,
    IFuturesFeatureTracker,
    IFuturesFeedPort,
    IFuturesStrategy,
)
from v4.position_store import JsonPositionStore

logger = logging.getLogger("korea_market.v4.nq.factory")
_ET = ZoneInfo("US/Eastern")
_KST = ZoneInfo("Asia/Seoul")


def build_futures_broker(
    broker_type: str = "mock",
    capital: float = 50_000.0,
    host: str = "127.0.0.1",
    port: int = 7496,
    dry_run: Optional[bool] = None,
    contract_spec: Optional[FuturesContractSpec] = None,
) -> IFuturesBrokerPort:
    """Instantiates the selected `IFuturesBrokerPort` adapter (`mock`, `ibkr`, `kis`)."""
    eff_type = "mock" if dry_run is True else str(broker_type or "mock").strip().lower()
    if eff_type == "mock":
        from v4.adapters.mock_futures import MockFuturesBrokerAdapter
        return MockFuturesBrokerAdapter(initial_capital=capital, contract_spec=contract_spec)
    if eff_type == "ibkr":
        from v4.adapters.ibkr import IbkrFuturesBrokerAdapter
        return IbkrFuturesBrokerAdapter(host=host, port=port, client_id=12, initial_capital=capital)
    if eff_type == "kis":
        from v4.adapters.kis_futures import KisFuturesLiveBrokerAdapter
        return KisFuturesLiveBrokerAdapter(initial_capital=capital, dry_run=False)
    raise ValueError(f"Unsupported NQ broker_type={broker_type!r}; choose 'mock', 'ibkr', or 'kis'.")


def build_futures_feed(
    feed_type: str = "ibkr",
    *,
    symbol_root: str = "NQ",
    host: str = "127.0.0.1",
    port: int = 7496,
    on_watchdog_alert: Optional[Callable[[str], None]] = None,
    df: Optional[pd.DataFrame] = None,
    parquet_path: Optional[Union[str, Path]] = None,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    warmup_bars_count: int = 0,
    tz: str = "US/Eastern",
) -> IFuturesFeedPort:
    """Instantiates either live IBKR (`ibkr`) or local historical (`replay`) `IFuturesFeedPort`."""
    kind = str(feed_type or "ibkr").strip().lower()
    if kind == "ibkr":
        from v4.adapters.ibkr import IbkrFuturesFeed
        return IbkrFuturesFeed(symbol_root=symbol_root, host=host, port=port, on_watchdog_alert=on_watchdog_alert)
    if kind == "replay":
        from v4.adapters.replay_futures import ParquetReplayFeed
        return ParquetReplayFeed(
            df=df,
            parquet_path=parquet_path,
            symbol_root=symbol_root,
            start_date=start_date,
            end_date=end_date,
            warmup_bars_count=warmup_bars_count,
            tz=tz,
        )
    raise ValueError(f"Unsupported futures feed_type={feed_type!r}; choose 'ibkr' or 'replay'.")


def build_futures_plugin(
    feed: IFuturesFeedPort,
    broker: IFuturesBrokerPort,
    *,
    config: Optional[NqQuadConfig] = None,
    strategy: Optional[IFuturesStrategy] = None,
    tracker: Optional[IFuturesFeatureTracker] = None,
    contract_spec: Optional[FuturesContractSpec] = None,
    audit_sink: Optional[IAuditSink] = None,
    position_store: Optional[IPositionStore] = None,
    plugin_id: Optional[str] = None,
) -> FuturesEnginePlugin:
    """Assembles an `NqLiveTradingRunner` wrapped as a top-level `FuturesEnginePlugin`."""
    runner = NqLiveTradingRunner(
        feed=feed,
        broker=broker,
        config=config,
        audit_sink=audit_sink,
        position_store=position_store,
        strategy=strategy,
        tracker=tracker,
        contract_spec=contract_spec,
    )
    return FuturesEnginePlugin(runner, plugin_id=plugin_id)


def build_replay_futures_plugin(
    df: Optional[pd.DataFrame] = None,
    *,
    parquet_path: Optional[Union[str, Path]] = None,
    config: Optional[NqQuadConfig] = None,
    strategy: Optional[IFuturesStrategy] = None,
    tracker: Optional[IFuturesFeatureTracker] = None,
    contract_spec: Optional[FuturesContractSpec] = None,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None,
    warmup_bars_count: int = 0,
    slippage_mult: Optional[float] = None,
    plugin_id: Optional[str] = None,
) -> FuturesEnginePlugin:
    """Builds a zero-divergence replay `FuturesEnginePlugin` using `ParquetReplayFeed` + `MockFuturesBrokerAdapter`."""
    from v4.adapters.mock_futures import MockFuturesBrokerAdapter
    from v4.adapters.replay_futures import ParquetReplayFeed

    cfg = config or NqQuadConfig()
    spec = contract_spec or cme_nq_spec()
    eff_slip = cfg.slippage_mult if slippage_mult is None else float(slippage_mult)

    feed = ParquetReplayFeed(
        df=df,
        parquet_path=parquet_path,
        symbol_root=spec.primary_root,
        start_date=start_date,
        end_date=end_date,
        warmup_bars_count=warmup_bars_count,
        tz=spec.timezone,
    )
    broker = MockFuturesBrokerAdapter(
        initial_capital=cfg.initial_capital,
        slippage_mult=eff_slip,
        contract_spec=spec,
    )
    return build_futures_plugin(
        feed=feed,
        broker=broker,
        config=cfg,
        strategy=strategy,
        tracker=tracker,
        contract_spec=spec,
        plugin_id=plugin_id,
    )


async def run_nq_live_async(
    broker_type: str = "mock",
    dry_run: Optional[bool] = None,
    mnq_only: bool = False,
    moc_variant: str = "open_and_1430",
    capital: float = 50_000.0,
    host: str = "127.0.0.1",
    port: int = 7496,
    profile: str = "dual_core",
    risk_scale: float = 1.0,
    strategy: Optional[IFuturesStrategy] = None,
    tracker: Optional[IFuturesFeatureTracker] = None,
    contract_spec: Optional[FuturesContractSpec] = None,
) -> None:
    eff_type = "mock" if dry_run is True else str(broker_type or "mock").strip().lower()
    spec = contract_spec or cme_nq_spec()
    logs_dir = Path("logs")
    log_path = configure_nq_live_logging(logs_dir)
    telemetry.setup_file_logging(level=logging.INFO)
    date_str = datetime.now(_KST).strftime("%Y%m%d")

    if eff_type == "mock":
        audit_path = logs_dir / f"nq_mock_audit_{date_str}.jsonl"
        pos_path = logs_dir / "nq_mock_positions_ledger.json"
    elif eff_type == "ibkr":
        mode_tag = "paper" if int(port) == 7497 else "live"
        audit_path = logs_dir / f"nq_ibkr_audit_{date_str}.jsonl"
        pos_path = logs_dir / f"nq_ibkr_{mode_tag}_positions_ledger.json"
    else:
        audit_path = logs_dir / f"nq_live_audit_{date_str}.jsonl"
        pos_path = logs_dir / "nq_positions_ledger.json"

    cfg = NqQuadConfig.from_profile(
        profile=profile,
        risk_scale=risk_scale,
        initial_capital=capital,
        mnq_only=mnq_only,
        moc_variant=moc_variant,
    )
    audit_sink = JsonlAuditSink(audit_path)
    pos_store = JsonPositionStore(pos_path)

    plugin_ref: dict[str, FuturesEnginePlugin] = {}

    def _on_watchdog(msg: str) -> None:
        plugin_obj = plugin_ref.get("plugin")
        if plugin_obj is None:
            return
        runner_obj = plugin_obj.runner
        now_et = datetime.now(_ET)
        runner_obj._consecutive_watchdog_alerts += 1
        logger.error("WATCHDOG ALERT (#%d): %s", runner_obj._consecutive_watchdog_alerts, msg)
        audit_sink.emit(
            "NQ_WATCHDOG_ALERT",
            now_et,
            count=runner_obj._consecutive_watchdog_alerts,
            has_active_trade=runner_obj._active_trade is not None,
            message=msg,
            kst_time=now_et.astimezone(_KST).isoformat(),
        )
        if runner_obj._consecutive_watchdog_alerts >= 3 and runner_obj._active_trade is not None:
            logger.critical(
                "CRITICAL: %d consecutive RTH feed watchdog alerts while holding %s — exchange protective STOP remains armed!",
                runner_obj._consecutive_watchdog_alerts,
                runner_obj._active_trade.signal.engine,
            )

    feed = build_futures_feed(
        "ibkr",
        symbol_root=spec.primary_root,
        host=host,
        port=port,
        on_watchdog_alert=_on_watchdog,
    )
    broker = build_futures_broker(
        eff_type,
        capital=capital,
        host=host,
        port=port,
        contract_spec=spec,
    )
    plugin = build_futures_plugin(
        feed=feed,
        broker=broker,
        config=cfg,
        strategy=strategy,
        tracker=tracker,
        contract_spec=spec,
        audit_sink=audit_sink,
        position_store=pos_store,
    )
    plugin_ref["plugin"] = plugin

    logger.info(
        "NQ Live Persistence Files (%s) -> app_log=%s | audit_jsonl=%s | positions=%s | kis_api=%s",
        broker.broker_name,
        log_path,
        audit_path,
        pos_path,
        telemetry.live_api_file,
    )

    def _handle_sig(*_: object) -> None:
        plugin.request_stop()

    for s in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(s, _handle_sig)
        except Exception:
            pass

    try:
        await plugin.run()
    finally:
        telemetry.flush()
