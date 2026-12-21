"""Unit tests for magneto_live.py. Uses local SQLite and mock API; never sends live orders."""
from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import magneto_live as ml


def make_recorder_db(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(path))
    conn.executescript(
        """
        PRAGMA journal_mode=WAL;
        CREATE TABLE observations(
            ticker TEXT, event_id TEXT, event_ms INTEGER, imported_ms INTEGER,
            seen_ms INTEGER, value REAL, bootstrap INTEGER, raw_json TEXT,
            PRIMARY KEY(ticker, event_id));
        CREATE TABLE polls(
            ticker TEXT, started_ms INTEGER, received_ms INTEGER, url TEXT,
            http_date TEXT, age TEXT, n INTEGER, added INTEGER, error TEXT);
        CREATE TABLE focus_ticks(
            sample_id INTEGER PRIMARY KEY, ticker TEXT, address TEXT,
            started_ms INTEGER, received_ms INTEGER);
        CREATE TABLE samples(
            id INTEGER PRIMARY KEY, address TEXT, received_ms INTEGER, source_time TEXT,
            indexed_block TEXT, indexed_at TEXT, spot TEXT, fair TEXT, idx TEXT,
            funding_usd TEXT, funding_rate TEXT, oi_long TEXT, oi_short TEXT,
            liquidity TEXT, raw_json TEXT);
        """
    )
    return conn


def insert_tick(
    conn: sqlite3.Connection,
    sample_id: int,
    received_ms: int,
    spot: float,
    idx: float,
    funding_rate: float | None,
    funding_usd: float | None,
    address: str = ml.DEFAULT_ADDRESS,
) -> None:
    with conn:
        conn.execute(
            "INSERT INTO samples VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                sample_id,
                address,
                received_ms,
                "2026-12-20T06:00:00Z",
                "100",
                "2026-12-20T06:00:00Z",
                str(spot),
                str(spot),
                str(idx),
                None if funding_usd is None else str(funding_usd),
                None if funding_rate is None else str(funding_rate),
                "0",
                "0",
                "1000000000",
                "{}",
            ),
        )
        conn.execute(
            "INSERT INTO focus_ticks VALUES(?,?,?,?,?)",
            (sample_id, ml.TICKER, address, received_ms - 100, received_ms),
        )


def insert_obs(
    conn: sqlite3.Connection,
    event_id: str,
    event_ms: int,
    seen_ms: int,
    value: float,
    bootstrap: int = 0,
    raw: dict | None = None,
) -> None:
    raw_obj = raw if raw is not None else {"satellite": 19, "total": value}
    with conn:
        conn.execute(
            "INSERT INTO observations VALUES(?,?,?,?,?,?,?,?)",
            (ml.TICKER, event_id, event_ms, None, seen_ms, value, bootstrap, json.dumps(raw_obj)),
        )


def insert_poll(conn: sqlite3.Connection, received_ms: int, error: str | None = None) -> None:
    with conn:
        conn.execute(
            "INSERT INTO polls VALUES(?,?,?,?,?,?,?,?,?)",
            (ml.TICKER, received_ms - 200, received_ms, "https://noaa", None, None, 10, 1, error),
        )


class MagnetoLiveTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.rec_path = self.dir / "perpcity.sqlite"
        self.state_path = self.dir / "magneto_live.sqlite"
        self.log_path = self.dir / "magneto_live.log"
        self.rec_conn = make_recorder_db(self.rec_path)
        self.logger = logging.getLogger(f"test_{self._testMethodName}")
        self.logger.handlers.clear()
        self.logger.addHandler(logging.NullHandler())

    def tearDown(self) -> None:
        self.rec_conn.close()
        self.tmp.cleanup()

    def _make_args(self, live: bool = False, **overrides) -> object:
        argv = [
            "--live" if live else "--sim",
            "--strategy",
            "noaa",
            "--db",
            str(self.rec_path),
            "--state-db",
            str(self.state_path),
            "--log",
            str(self.log_path),
            "--margin",
            "10",
            "--leverage",
            "1",
            "--max-cost-bp",
            "150",
            "--max-loss-usdc",
            "2",
            "--daily-loss-limit",
            "5",
            "--hold-sec",
            "300",
        ]
        parser = ml.build_parser()
        args = parser.parse_args(argv)
        for k, v in overrides.items():
            setattr(args, k, v)
        return args

    def _mock_api(self, spot: float = 99.0, idx: float = 100.0, rate: float = -0.01) -> MagicMock:
        api = MagicMock(spec=ml.BotApiClient)
        api.get_time.return_value = {"server_time_ms": ml.now_ms()}
        api.get_me.return_value = {
            "api_key": {"id": 1, "name": "trader", "kind": "agent", "scopes": ["read", "trade"]},
            "can_trade": True,
            "trading_address": "0x1111111111111111111111111111111111111111",
            "trading_status": "bound",
            "approved_markets": [{"perp_address": ml.DEFAULT_ADDRESS, "ticker": ml.TICKER}],
        }
        api.get_market.return_value = {
            "market": {"perp_address": ml.DEFAULT_ADDRESS, "ticker": ml.TICKER},
            "live": {
                "spot_price": str(spot),
                "index_price": str(idx),
                "funding_rate_per_day": str(rate),
                "funding_per_day_usd": str(rate * spot),
            },
        }
        api.get_positions.return_value = {"items": [], "total": 0, "has_more": False}
        api.get_all_positions.side_effect = lambda **kw: ml.BotApiClient.get_all_positions(api, **kw)
        api.get_executions.return_value = {"items": [], "total": 0, "has_more": False}
        api.quote_open.return_value = {
            "simulation": "ok",
            "would_revert": None,
            "exceeds_liquidity": False,
            "fee_rate": 0.0051,
            "fill_price": spot * 1.0005,
            "perp_delta": 10.0 / (spot * 1.0005),
            "opening_fee": 0.05,
            "min_margin": 5.06,
            "max_margin": 50.0,
            "max_notional": 100.0,
        }
        return api

    # 1. Signal filters, lag, satellite switch, out-of-order, missing values
    def test_signal_filters_and_lag(self) -> None:
        base = ml.now_ms()
        obs = ml.NoaaObs("19/t1", base - 120_000, base, 100.8, {"satellite": 19})
        good_tick = ml.MarketTick(base - 2000, 99.5, 100.0, -0.01, -1.0, 99.5, 1e9, None, None)

        dec = ml.evaluate_signal(
            obs, good_tick, now_t=base + 1000, startup_ms=base - 5000,
            last_event_ms=None, threshold_nt=0.5, max_lag_ms=15_000, allow_satellite="19",
        )
        self.assertTrue(dec.accepted)
        self.assertEqual(dec.side, 1)

        # Stale tick (> 15s before seen_ms)
        stale_tick = ml.MarketTick(base - 20_000, 99.5, 100.0, -0.01, -1.0, 99.5, 1e9, None, None)
        dec = ml.evaluate_signal(
            obs, stale_tick, now_t=base + 1000, startup_ms=base - 5000,
            last_event_ms=None, threshold_nt=0.5, max_lag_ms=15_000, allow_satellite="19",
        )
        self.assertFalse(dec.accepted)
        self.assertEqual(dec.reason, "stale_tick")

        # Stale wall clock (> 15s after seen_ms)
        dec = ml.evaluate_signal(
            obs, good_tick, now_t=base + 20_000, startup_ms=base - 5000,
            last_event_ms=None, threshold_nt=0.5, max_lag_ms=15_000, allow_satellite="19",
        )
        self.assertFalse(dec.accepted)
        self.assertEqual(dec.reason, "stale_signal_wall")

        # Basis filter fails for long (spot >= idx)
        bad_basis = ml.MarketTick(base - 2000, 100.1, 100.0, -0.01, -1.0, 100.1, 1e9, None, None)
        dec = ml.evaluate_signal(
            obs, bad_basis, now_t=base + 1000, startup_ms=base - 5000,
            last_event_ms=None, threshold_nt=0.5, max_lag_ms=15_000, allow_satellite="19",
        )
        self.assertFalse(dec.accepted)
        self.assertEqual(dec.reason, "basis_filter")

        # Funding filter fails for long (funding_rate >= 0)
        bad_fund = ml.MarketTick(base - 2000, 99.5, 100.0, 0.01, 1.0, 99.5, 1e9, None, None)
        dec = ml.evaluate_signal(
            obs, bad_fund, now_t=base + 1000, startup_ms=base - 5000,
            last_event_ms=None, threshold_nt=0.5, max_lag_ms=15_000, allow_satellite="19",
        )
        self.assertFalse(dec.accepted)
        self.assertEqual(dec.reason, "funding_filter")

        # Missing funding rejected
        no_fund = ml.MarketTick(base - 2000, 99.5, 100.0, None, None, 99.5, 1e9, None, None)
        dec = ml.evaluate_signal(
            obs, no_fund, now_t=base + 1000, startup_ms=base - 5000,
            last_event_ms=None, threshold_nt=0.5, max_lag_ms=15_000, allow_satellite="19",
        )
        self.assertFalse(dec.accepted)
        self.assertEqual(dec.reason, "missing_funding")

        # Satellite mismatch rejected
        sat18 = ml.NoaaObs("18/t1", base - 120_000, base, 100.8, {"satellite": 18})
        dec = ml.evaluate_signal(
            sat18, good_tick, now_t=base + 1000, startup_ms=base - 5000,
            last_event_ms=None, threshold_nt=0.5, max_lag_ms=15_000, allow_satellite="19",
        )
        self.assertFalse(dec.accepted)
        self.assertIn("satellite_mismatch", dec.reason)

        # Out of order event_ms rejected
        dec = ml.evaluate_signal(
            obs, good_tick, now_t=base + 1000, startup_ms=base - 5000,
            last_event_ms=obs.event_ms, threshold_nt=0.5, max_lag_ms=15_000, allow_satellite="19",
        )
        self.assertFalse(dec.accepted)
        self.assertEqual(dec.reason, "out_of_order_event")

    # 2. Duplicate signal prevention across restarts
    def test_duplicate_signal_prevented_across_restart(self) -> None:
        t = ml.now_ms()
        insert_poll(self.rec_conn, t - 1000)
        insert_tick(self.rec_conn, 1, t - 1000, 99.0, 100.0, -0.01, -1.0)
        insert_obs(self.rec_conn, "19/dup-1", t - 60_000, t, 101.0)

        args = self._make_args(live=False, max_trades=5)
        store = ml.TradeStore(self.state_path)
        reader = ml.RecorderReader(self.rec_path, ml.DEFAULT_ADDRESS)
        trader = ml.MagnetoTrader(args, None, reader, store, self.logger)
        trader.startup_ms = t - 5000
        trader.last_seen_ms = t - 5000

        trader.step()
        pos = store.get_open_position("sim")
        self.assertIsNotNone(pos)
        self.assertTrue(store.is_event_processed("19/dup-1"))
        # Close sim position so trader could open again if duplicate wasn't blocked.
        store.mark_position_closed(pos["id"], close_reason="test", exit_price=99.5, close_tx_hash=None, realized_pnl_usdc=0.05)
        store.close()

        # Restart with reset cursor to simulate replay/restart on same DB.
        store2 = ml.TradeStore(self.state_path)
        store2.set_meta("last_seen_ms", str(t - 5000))
        trader2 = ml.MagnetoTrader(args, None, reader, store2, self.logger)
        trader2.startup_ms = t - 5000
        trader2.step()
        self.assertIsNone(store2.get_open_position("sim"))
        store2.close()

    # 3. Quote rejection (would_revert, min_margin, high cost)
    def test_quote_rejection_cases(self) -> None:
        # would_revert
        qa = ml.analyze_quote(
            {"simulation": "reverted", "would_revert": {"code": "price_impact_too_high"}},
            is_long=True, margin=10, leverage=1, slippage_pct=1, spot_price=100,
            max_cost_bp=150, max_loss_usdc=2,
        )
        self.assertFalse(qa.ok)
        self.assertIn("would_revert", qa.reason)

        # below min_margin
        qa = ml.analyze_quote(
            {"simulation": "ok", "would_revert": None, "fill_price": 100.1, "opening_fee": 0.05, "min_margin": 12.0},
            is_long=True, margin=10, leverage=1, slippage_pct=1, spot_price=100,
            max_cost_bp=150, max_loss_usdc=2,
        )
        self.assertFalse(qa.ok)
        self.assertIn("below_min_margin", qa.reason)

        # cost too high (round trip > max_cost_bp)
        qa = ml.analyze_quote(
            {"simulation": "ok", "would_revert": None, "fill_price": 100.5, "opening_fee": 0.06},
            is_long=True, margin=10, leverage=1, slippage_pct=1, spot_price=100,
            max_cost_bp=150, max_loss_usdc=2,
        )
        # entry_fee=60bp, impact=50bp -> round_trip=220bp > 150bp
        self.assertFalse(qa.ok)
        self.assertIn("cost_too_high", qa.reason)

        # Real Perp City /trade/quote payload format (fee_rate + usd_delta/effective_usd_delta)
        real_long = {
            "amt1_limit": "10005398",
            "effective_fill_price": 67.225189778681,
            "effective_usd_delta": "-9956857",
            "exceeds_liquidity": False,
            "fee_rate": 0.0051,
            "fill_price": 66.88408096575564,
            "max_margin": 306.67,
            "max_notional": 306.67,
            "max_perp_delta": "4542235",
            "min_margin": 5.03,
            "perp_delta": "148112",
            "price_impact_bound": 0.02,
            "simulation": "ok",
            "usd_delta": "-9906335",
            "would_revert": None,
        }
        qa = ml.analyze_quote(
            real_long,
            is_long=True, margin=10, leverage=1, slippage_pct=1, spot_price=66.8519499231,
            max_cost_bp=150, max_loss_usdc=2,
        )
        self.assertTrue(qa.ok)
        self.assertAlmostEqual(qa.entry_fee_bp, 51.0, places=4)
        self.assertAlmostEqual(qa.opening_fee_usdc, 0.050522, places=6)
        self.assertAlmostEqual(qa.est_round_trip_bp, 111.6126, places=2)

        # exceeds_liquidity rejected
        bad_liq = dict(real_long, exceeds_liquidity=True)
        qa_liq = ml.analyze_quote(
            bad_liq,
            is_long=True, margin=10, leverage=1, slippage_pct=1, spot_price=66.8519499231,
            max_cost_bp=150, max_loss_usdc=2,
        )
        self.assertFalse(qa_liq.ok)
        self.assertEqual(qa_liq.reason, "exceeds_liquidity")

    # 4. Open timeout (504/network) that actually filled on-chain -> reconciled via execution into open position
    def test_open_timeout_filled_on_chain_reconciled(self) -> None:
        t = ml.now_ms()
        insert_poll(self.rec_conn, t - 1000)
        insert_tick(self.rec_conn, 1, t - 1000, 99.0, 100.0, -0.01, -1.0)
        insert_obs(self.rec_conn, "19/timeout-1", t - 60_000, t, 101.0)

        api = self._mock_api(spot=99.0, idx=100.0, rate=-0.01)
        captured_key: dict[str, str] = {}

        def _fail_open(*args, **kwargs):
            captured_key["ikey"] = args[5]
            raise ml.ApiError(504, "execution_outcome_unknown", "timeout")

        api.open_position.side_effect = _fail_open
        opened_pos = {
            "id": 42,
            "open_timestamp": t // 1000,
            "perp_address": ml.DEFAULT_ADDRESS,
            "is_maker": False,
            "is_long": True,
            "is_closed": False,
            "margin": "10",
            "perp_delta": "0.101",
            "unrealized_pnl": "0.0",
            "effective_margin": "10.0",
        }
        api.get_positions.side_effect = [
            {"items": [], "total": 0, "has_more": False},  # step() reconcile
            {"items": [], "total": 0, "has_more": False},  # _open_live pre-send reconcile
            {"items": [opened_pos], "total": 1, "has_more": False},  # post-504 reconcile
        ]
        api.get_executions.side_effect = lambda **kw: {
            "items": [
                {
                    "id": 501,
                    "status": "succeeded",
                    "action": "open_taker",
                    "position_id": "42",
                    "idempotency_key": captured_key.get("ikey", ""),
                    "tx_hash": "0x504ok",
                }
            ]
            if "ikey" in captured_key
            else [],
            "total": 1 if "ikey" in captured_key else 0,
            "has_more": False,
        }

        args = self._make_args(live=True)
        store = ml.TradeStore(self.state_path)
        reader = ml.RecorderReader(self.rec_path, ml.DEFAULT_ADDRESS)
        trader = ml.MagnetoTrader(args, api, reader, store, self.logger, confirm_fn=lambda _: True)
        trader.startup_ms = t - 5000
        trader.last_seen_ms = t - 5000

        trader.step()

        # Must have called open_position ONLY ONCE (no retry with new key!)
        self.assertEqual(api.open_position.call_count, 1)
        pos = store.get_open_position("live")
        self.assertIsNotNone(pos)
        self.assertEqual(pos["position_id"], "42")
        self.assertEqual(pos["status"], "open")
        store.close()

    # 5. Restart recovery: restarts with an already-open position and closes it on deadline
    def test_restart_recovery_and_exit_management(self) -> None:
        t = ml.now_ms()
        store = ml.TradeStore(self.state_path)
        store.create_position(
            mode="live",
            position_id="77",
            open_idempotency_key="mag-open-prior",
            signal_id=1,
            event_id="19/prior",
            is_long=True,
            margin=10.0,
            leverage=1.0,
            perp_delta=0.1,
            entry_price=100.0,
            open_tx_hash="0xopen",
            opened_ms=t - 310_000,
            deadline_ms=t - 10_000,  # Already past deadline!
            est_fee_usdc=0.1,
        )
        store.close()

        api = self._mock_api()
        open_item = {
            "id": 77,
            "perp_address": ml.DEFAULT_ADDRESS,
            "is_long": True,
            "is_closed": False,
            "margin": "10",
            "effective_margin": "10.25",
            "unrealized_pnl": "0.25",
        }
        closed_item = {
            "id": 77,
            "perp_address": ml.DEFAULT_ADDRESS,
            "is_long": True,
            "is_closed": True,
            "close_timestamp": t // 1000,
            "margin": "10",
            "effective_margin": "10.25",
            "realized_pnl": "0.25",
            "spot_price": "102.5",
        }
        api.get_positions.side_effect = [
            {"items": [open_item], "total": 1, "has_more": False},  # _manage_live_position poll
            {"items": [], "total": 0, "has_more": False},           # _finalize check open=0
            {"items": [closed_item], "total": 1, "has_more": False},  # _finalize closed fetch
        ]
        api.close_position.return_value = {
            "id": 99,
            "status": "succeeded",
            "action": "close",
            "tx_hash": "0xclose77",
            "realized_pnl": "0.25",
        }

        # Note: NO NOAA data / NO polls in recorder DB — exit must STILL execute!
        args = self._make_args(live=True)
        store2 = ml.TradeStore(self.state_path)
        reader = ml.RecorderReader(self.rec_path, ml.DEFAULT_ADDRESS)
        trader = ml.MagnetoTrader(args, api, reader, store2, self.logger)
        trader.step()

        api.close_position.assert_called_once()
        self.assertIsNone(store2.get_open_position("live"))
        stats = store2.all_time_stats("live")
        self.assertEqual(stats["closed_positions"], 1)
        self.assertAlmostEqual(stats["realized_pnl_usdc"], 0.25)
        store2.close()

    # 6. Exit failure halts new opens and keeps position tracked
    def test_exit_failure_halts_new_opens(self) -> None:
        t = ml.now_ms()
        store = ml.TradeStore(self.state_path)
        store.create_position(
            mode="live",
            position_id="88",
            open_idempotency_key="mag-open-88",
            signal_id=1,
            event_id="19/e88",
            is_long=False,
            margin=10.0,
            leverage=1.0,
            perp_delta=-0.1,
            entry_price=100.0,
            open_tx_hash="0xopen88",
            opened_ms=t - 310_000,
            deadline_ms=t - 5_000,
            est_fee_usdc=0.1,
        )
        store.close()

        api = self._mock_api()
        api.get_positions.return_value = {
            "items": [{"id": 88, "perp_address": ml.DEFAULT_ADDRESS, "is_long": False, "is_closed": False, "margin": "10"}],
            "total": 1,
            "has_more": False,
        }
        api.close_position.side_effect = ml.ApiError(422, "price_impact_too_high", "reverted")

        args = self._make_args(live=True)
        store2 = ml.TradeStore(self.state_path)
        reader = ml.RecorderReader(self.rec_path, ml.DEFAULT_ADDRESS)
        trader = ml.MagnetoTrader(args, api, reader, store2, self.logger)
        trader.step()

        self.assertIsNotNone(trader.halted_reason)
        self.assertIn("close_failed:88", trader.halted_reason)
        self.assertIsNotNone(store2.get_open_position("live"))
        self.assertFalse(trader.reconcile_live())
        store2.close()

    # 7. Slow liquidity-aware reduction: waits when thin, adjusts partial slice, closes final piece
    def test_slow_reduce_liquidity_probe_slice_and_final_close(self) -> None:
        api = self._mock_api(spot=67.0, idx=67.0, rate=0.0)
        # Position 101: LONG ~67 USDC (human perp_delta = 1.0, usd_delta = -67.0)
        big_pos = {
            "id": 101,
            "perp_address": ml.DEFAULT_ADDRESS,
            "is_maker": False,
            "is_long": True,
            "is_closed": False,
            "margin": "30",
            "perp_delta": "1.0",
            "usd_delta": "-67.0",
        }
        small_pos = dict(big_pos, perp_delta="0.2", usd_delta="-13.4")  # ~13.4 USDC remaining -> triggers full close

        args = self._make_args(
            live=True,
            reduce_slice_usdc=15.0,
            reduce_interval_sec=120,
            reduce_check_sec=20,
            max_exit_impact_bp=80.0,
            reduce_min_notional=12.0,
            dry_run=False,
        )
        store = ml.TradeStore(self.state_path)
        reader = ml.RecorderReader(self.rec_path, ml.DEFAULT_ADDRESS)
        trader = ml.MagnetoTrader(args, api, reader, store, self.logger, confirm_fn=lambda _: True)

        # Case A: liquidity too thin (would_revert & max_notional < 8) -> waits without sending order!
        api.get_positions.return_value = {"items": [big_pos], "total": 1, "has_more": False}
        api.quote_open.return_value = {
            "simulation": "reverted",
            "would_revert": {"code": "price_impact_too_high"},
            "exceeds_liquidity": True,
            "max_notional": 4.0,
        }
        status, wait_s = trader.reduce_step(["101"])
        self.assertEqual(status, "waiting")
        self.assertEqual(wait_s, 20)
        api.adjust_position.assert_not_called()
        api.close_position.assert_not_called()

        # Case B: liquidity recovers -> sends partial adjust with NEGATIVE raw perp_delta to reduce LONG!
        api.quote_open.return_value = {
            "simulation": "ok",
            "would_revert": None,
            "exceeds_liquidity": False,
            "fill_price": 66.85,  # ~22.4 bp short impact < 80 bp
            "max_notional": 50.0,
        }
        api.adjust_position.return_value = {"id": 201, "status": "succeeded", "tx_hash": "0xadj1"}
        status, wait_s = trader.reduce_step(["101"])
        self.assertEqual(status, "reduced")
        self.assertEqual(wait_s, 120)
        api.adjust_position.assert_called_once()
        # Verify opposite sign (negative raw integer to reduce LONG): round(15 / 67 * 1e6) = 223881 -> -223881
        call_args = api.adjust_position.call_args[0]
        self.assertEqual(call_args[1], "101")
        self.assertLess(call_args[2], 0)
        self.assertAlmostEqual(abs(call_args[2]), round(15.0 / 67.0 * 1e6), delta=5)

        # Case C: remaining notional <= 1.25 * slice -> switches to full POST /trade/close!
        api.get_positions.return_value = {"items": [small_pos], "total": 1, "has_more": False}
        api.close_position.return_value = {"id": 202, "status": "succeeded", "tx_hash": "0xcls1"}
        status, _ = trader.reduce_step(["101"])
        self.assertEqual(status, "closed")
        api.close_position.assert_called_once()
        store.close()

    # 8. Open auto-shrink and exit-liquidity guard
    def test_open_auto_shrink_and_exit_liquidity_guard(self) -> None:
        api = self._mock_api(spot=67.0, idx=68.0, rate=-0.01)
        args = self._make_args(live=True, margin=50.0, leverage=1.0, max_cost_bp=150.0, max_exit_impact_bp=80.0)
        store = ml.TradeStore(self.state_path)
        reader = ml.RecorderReader(self.rec_path, ml.DEFAULT_ADDRESS)
        trader = ml.MagnetoTrader(args, api, reader, store, self.logger)

        # Requested 50 USDC exceeds entry max_margin (20 USDC) -> auto-shrinks to 14.0 USDC, then exit probe passes!
        api.quote_open.side_effect = [
            {"simulation": "reverted", "would_revert": {"code": "price_impact_too_high"}, "exceeds_liquidity": True, "min_margin": 5.03, "max_margin": 20.0},
            {"simulation": "ok", "would_revert": None, "exceeds_liquidity": False, "fee_rate": 0.0051, "fill_price": 67.05, "min_margin": 5.03, "max_margin": 20.0},
            {"simulation": "ok", "would_revert": None, "exceeds_liquidity": False, "fee_rate": 0.0051, "fill_price": 66.95, "max_notional": 20.0},
        ]
        qa, eff_m = trader._fit_open_quote(True, 67.0)
        self.assertIsNotNone(qa)
        self.assertTrue(qa.ok)
        self.assertAlmostEqual(eff_m, 14.0, places=2)

        # Entry ok, but exit direction is completely illiquid -> refuses to open so we don't get trapped!
        api.quote_open.side_effect = [
            {"simulation": "ok", "would_revert": None, "exceeds_liquidity": False, "fee_rate": 0.0051, "fill_price": 67.05, "min_margin": 5.03, "max_margin": 100.0},
            {"simulation": "reverted", "would_revert": {"code": "price_impact_too_high"}, "exceeds_liquidity": True, "max_notional": 4.0},
        ]
        qa2, _ = trader._fit_open_quote(True, 67.0)
        self.assertIsNotNone(qa2)
        self.assertFalse(qa2.ok)
        self.assertIn("exit_liquidity_blocked", qa2.reason)
        store.close()

    # 9. Geomagnetic diurnal-cycle schedule (default: short 23:00-10:00 overnight, long 11:00-22:00 BJT)
    def test_diurnal_cycle_schedule_and_dedup(self) -> None:
        # 23:10 BJT Dec 20 -> SHORT window anchored to Dec 20, deadline 10:00 BJT Dec 21
        t_short_eve = int(datetime(2026, 12, 20, 23, 10, 0, tzinfo=ml.BJT).timestamp() * 1000)
        cw1 = ml.evaluate_cycle_window(t_short_eve, short_start_bjt=23, short_end_bjt=10, long_start_bjt=11, long_end_bjt=22)
        self.assertIsNotNone(cw1)
        self.assertEqual(cw1.side, -1)
        self.assertEqual(cw1.slot_id, "cycle-2026-12-20-SHORT")
        dl1 = datetime.fromtimestamp(cw1.deadline_ms / 1000, ml.BJT)
        self.assertEqual((dl1.day, dl1.hour), (21, 10))

        # 01:05 BJT Dec 21 (after midnight) -> SAME slot_id so it never double-opens!
        t_short_am = int(datetime(2026, 12, 21, 1, 5, 0, tzinfo=ml.BJT).timestamp() * 1000)
        cw2 = ml.evaluate_cycle_window(t_short_am, short_start_bjt=23, short_end_bjt=10, long_start_bjt=11, long_end_bjt=22)
        self.assertIsNotNone(cw2)
        self.assertEqual(cw2.slot_id, "cycle-2026-12-20-SHORT")
        self.assertEqual(cw2.deadline_ms, cw1.deadline_ms)

        # 10:30 BJT -> transition buffer (no trade)
        t_buf = int(datetime(2026, 12, 21, 10, 30, 0, tzinfo=ml.BJT).timestamp() * 1000)
        self.assertIsNone(ml.evaluate_cycle_window(t_buf, short_start_bjt=23, short_end_bjt=10, long_start_bjt=11, long_end_bjt=22))

        # 11:05 BJT -> LONG window with 22:00 BJT deadline
        t_long = int(datetime(2026, 12, 21, 11, 5, 0, tzinfo=ml.BJT).timestamp() * 1000)
        cw_l = ml.evaluate_cycle_window(t_long, short_start_bjt=23, short_end_bjt=10, long_start_bjt=11, long_end_bjt=22)
        self.assertIsNotNone(cw_l)
        self.assertEqual(cw_l.side, 1)
        self.assertEqual(cw_l.slot_id, "cycle-2026-12-21-LONG")
        self.assertEqual(datetime.fromtimestamp(cw_l.deadline_ms / 1000, ml.BJT).hour, 22)

        # 22:30 BJT -> evening transition buffer (no trade)
        t_eve_buf = int(datetime(2026, 12, 21, 22, 30, 0, tzinfo=ml.BJT).timestamp() * 1000)
        self.assertIsNone(ml.evaluate_cycle_window(t_eve_buf, short_start_bjt=23, short_end_bjt=10, long_start_bjt=11, long_end_bjt=22))

        # Verify default CLI strategy & hours
        default_args = ml.build_parser().parse_args([])
        self.assertEqual(default_args.strategy, "cycle")
        self.assertEqual((default_args.short_start_bjt, default_args.short_end_bjt), (23, 10))
        self.assertEqual((default_args.long_start_bjt, default_args.long_end_bjt), (11, 22))

    # P0-1: Empty open & closed lists keep position in verifying state; page 2 history settles once
    def test_p0_1_verifying_on_empty_lists_and_page2_settlement(self) -> None:
        t = ml.now_ms()
        store = ml.TradeStore(self.state_path)
        store.create_position(
            mode="live", position_id="301", open_idempotency_key="k301", signal_id=None,
            event_id="cycle-2026-12-20-SHORT", strategy="cycle", is_long=False,
            margin=10.0, leverage=1.0, perp_delta=-0.1, entry_price=100.0,
            open_tx_hash="0x1", opened_ms=t - 60_000, deadline_ms=t + 3600_000, est_fee_usdc=0.1,
        )
        api = self._mock_api()
        # Twice: both open and closed return empty -> must stay verifying, no new open!
        api.get_positions.side_effect = [
            {"items": [], "total": 0, "has_more": False},
            {"items": [], "total": 0, "has_more": False},
            {"items": [], "total": 0, "has_more": False},
            {"items": [], "total": 0, "has_more": False},
            # 3rd call: open restores position 301
            {"items": [{"id": 301, "perp_address": ml.DEFAULT_ADDRESS, "is_long": False, "is_closed": False}], "total": 1, "has_more": False},
        ]
        args = self._make_args(live=True, strategy="cycle")
        reader = ml.RecorderReader(self.rec_path, ml.DEFAULT_ADDRESS)
        trader = ml.MagnetoTrader(args, api, reader, store, self.logger)

        self.assertFalse(trader.reconcile_live())
        self.assertEqual(store.get_open_position("live")["status"], "verifying")
        self.assertFalse(trader.reconcile_live())
        self.assertEqual(store.get_open_position("live")["status"], "verifying")
        self.assertFalse(trader.reconcile_live())
        self.assertEqual(store.get_open_position("live")["status"], "open")
        api.open_position.assert_not_called()

        # Now target appears on CLOSED HISTORY PAGE 2 (has_more=True on page 1) -> settles ONLY ONCE!
        closed_p2 = {
            "id": 301, "perp_address": ml.DEFAULT_ADDRESS, "is_closed": True,
            "close_timestamp": t // 1000, "realized_pnl": "-1.25", "spot_price": "101.0",
        }
        def _paged_positions(**kw):
            if kw.get("is_open") is True:
                return {"items": [], "total": 0, "has_more": False}
            if kw.get("offset", 0) == 0:
                return {"items": [{"id": 999, "perp_address": ml.DEFAULT_ADDRESS, "is_closed": True}], "total": 2, "has_more": True}
            return {"items": [closed_p2], "total": 2, "has_more": False}

        api.get_positions.side_effect = _paged_positions
        self.assertTrue(trader.reconcile_live())
        self.assertIsNone(store.get_open_position("live"))
        self.assertAlmostEqual(store.all_time_stats("live")["realized_pnl_usdc"], -1.25)
        # Re-running reconcile does not double-count settlement
        self.assertTrue(trader.reconcile_live())
        self.assertAlmostEqual(store.all_time_stats("live")["realized_pnl_usdc"], -1.25)
        store.close()

    # P0-2: Overnight cycle recovery preserves original 10:00 BJT deadline and slot dedup
    def test_p0_2_overnight_cycle_recovery_preserves_deadline_and_slot(self) -> None:
        t_open = int(datetime(2026, 12, 20, 23, 10, 0, tzinfo=ml.BJT).timestamp() * 1000)
        t_restart = int(datetime(2026, 12, 21, 1, 5, 0, tzinfo=ml.BJT).timestamp() * 1000)
        expected_deadline = int(datetime(2026, 12, 21, 10, 0, 0, tzinfo=ml.BJT).timestamp() * 1000)

        api = self._mock_api(spot=112.0, idx=112.0, rate=0.0)
        captured: dict[str, str] = {}
        def _timeout_open(*args, **kwargs):
            captured["ikey"] = args[5]
            raise ml.ApiError(504, "execution_outcome_unknown", "timeout")
        api.open_position.side_effect = _timeout_open
        api.get_executions.return_value = {"items": [], "total": 0, "has_more": False}

        args = self._make_args(live=True, strategy="cycle", auto=True, max_trades=5)
        store = ml.TradeStore(self.state_path)
        reader = ml.RecorderReader(self.rec_path, ml.DEFAULT_ADDRESS)
        with patch.object(ml, "now_ms", return_value=t_open):
            trader = ml.MagnetoTrader(args, api, reader, store, self.logger)
            trader.step()
        self.assertIn("ikey", captured)
        store.close()

        # Restart at 01:05 BJT next day; execution succeeded on chain with position 404
        store2 = ml.TradeStore(self.state_path)
        api2 = self._mock_api(spot=105.0, idx=105.0, rate=0.0)
        api2.get_executions.return_value = {
            "items": [{
                "id": 701, "status": "succeeded", "action": "open_taker",
                "position_id": "404", "idempotency_key": captured["ikey"], "tx_hash": "0xrec",
            }],
            "total": 1, "has_more": False,
        }
        api2.get_positions.return_value = {
            "items": [{
                "id": 404, "perp_address": ml.DEFAULT_ADDRESS, "is_long": False,
                "is_closed": False, "margin": "10", "open_timestamp": t_open // 1000,
            }],
            "total": 1, "has_more": False,
        }
        with patch.object(ml, "now_ms", return_value=t_restart):
            trader2 = ml.MagnetoTrader(args, api2, reader, store2, self.logger)
            trader2.reconcile_live()
        pos = store2.get_open_position("live")
        self.assertIsNotNone(pos)
        self.assertEqual(pos["position_id"], "404")
        self.assertEqual(pos["deadline_ms"], expected_deadline)
        self.assertEqual(pos["event_id"], "cycle-2026-12-20-SHORT")
        self.assertTrue(store2.is_slot_consumed(trader2._account_key(), "live", ml.DEFAULT_ADDRESS, "cycle-2026-12-20-SHORT"))
        self.assertGreaterEqual(trader2.session_trades, 1)
        store2.close()

    # P0-3: Opened before UTC midnight, closed after UTC midnight -> separate UTC-day attribution + loss block
    def test_p0_3_cross_utc_day_opened_vs_realized_loss(self) -> None:
        day1_start = int(datetime(2026, 12, 20, 0, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        day2_start = int(datetime(2026, 12, 21, 0, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        t_open = day2_start - 3600_000   # 23:00 UTC Dec 20
        t_close = day2_start + 3600_000  # 01:00 UTC Dec 21

        store = ml.TradeStore(self.state_path)
        row_id = store.create_position(
            mode="live", position_id="505", open_idempotency_key="k505", signal_id=None,
            event_id="slot1", strategy="cycle", is_long=False, margin=20.0, leverage=2.0,
            perp_delta=-0.4, entry_price=100.0, open_tx_hash="0x1",
            opened_ms=t_open, deadline_ms=t_close, est_fee_usdc=0.2,
        )
        store.mark_position_closed(
            row_id, close_reason="timeout", exit_price=117.5, close_tx_hash="0x2",
            realized_pnl_usdc=-7.0, settled_ms=t_close, settlement_confirmed=True,
            settlement_key="pos:505:close",
        )
        d1 = store.daily_stats("live", day_start_ms=day1_start)
        d2 = store.daily_stats("live", day_start_ms=day2_start)
        self.assertAlmostEqual(d1["opened_notional_usdc"], 40.0)
        self.assertAlmostEqual(d1["realized_pnl_usdc"], 0.0)
        self.assertAlmostEqual(d2["opened_notional_usdc"], 0.0)
        self.assertAlmostEqual(d2["realized_pnl_usdc"], -7.0)
        store.close()

    # P1-1 & P1-2: 500/502/503/504/truncated JSON all stay unknown; manual position NOT auto-claimed
    def test_p1_1_uncertain_errors_and_p1_2_no_manual_claim(self) -> None:
        for code in (0, 500, 502, 503, 504):
            self.assertTrue(ml.is_uncertain_order_error(ml.ApiError(code, "err", "msg")))
        self.assertTrue(ml.is_uncertain_order_error(ml.ApiError(0, "invalid_response_json", "truncated")))
        self.assertFalse(ml.is_uncertain_order_error(ml.ApiError(422, "margin_too_low", "rejected")))

        # P1-2: Unrelated manual position in same direction is NOT claimed!
        store = ml.TradeStore(self.state_path)
        store.create_intent(
            idempotency_key="k-uncertain", action="open_taker", mode="live", signal_id=None,
            position_id=None, perp_address=ml.DEFAULT_ADDRESS,
            request_payload={"is_long": True, "margin": 10.0, "leverage": 1.0},
            strategy="cycle", slot_id="cycle-2026-12-20-LONG", deadline_ms=ml.now_ms() + 3600_000,
        )
        store.update_intent("k-uncertain", status="unknown")
        api = self._mock_api()
        api.get_executions.return_value = {"items": [], "total": 0, "has_more": False}
        api.get_positions.return_value = {
            "items": [{"id": 888, "perp_address": ml.DEFAULT_ADDRESS, "is_long": True, "is_closed": False, "margin": "10"}],
            "total": 1, "has_more": False,
        }
        args = self._make_args(live=True, strategy="cycle")
        reader = ml.RecorderReader(self.rec_path, ml.DEFAULT_ADDRESS)
        trader = ml.MagnetoTrader(args, api, reader, store, self.logger)
        self.assertFalse(trader.reconcile_live())
        self.assertIsNone(store.get_open_position("live"))
        self.assertIn("unknown_open_positions:888", trader.halted_reason or "")
        api.close_position.assert_not_called()
        store.close()

    # P1-4, P2-1 & Strategy regression: missing quote fields blocked; max-entry-delay-min; cycle ignores funding
    def test_p1_4_p2_1_and_cycle_ignores_funding(self) -> None:
        # P1-4: missing simulation field must reject!
        qa = ml.analyze_quote(
            {"would_revert": None, "fee_rate": 0.0051, "fill_price": 67.0},
            is_long=True, margin=10, leverage=1, slippage_pct=1, spot_price=67.0,
            max_cost_bp=150, max_loss_usdc=2,
        )
        self.assertFalse(qa.ok)
        self.assertEqual(qa.reason, "simulation_missing")

        # P2-1: max_entry_delay_min=30 allows 23:10 BJT, blocks 01:05 BJT and 09:20 BJT
        t_2310 = int(datetime(2026, 12, 20, 23, 10, 0, tzinfo=ml.BJT).timestamp() * 1000)
        t_0105 = int(datetime(2026, 12, 21, 1, 5, 0, tzinfo=ml.BJT).timestamp() * 1000)
        t_0920 = int(datetime(2026, 12, 21, 9, 20, 0, tzinfo=ml.BJT).timestamp() * 1000)
        self.assertIsNotNone(ml.evaluate_cycle_window(t_2310, short_start_bjt=23, short_end_bjt=10, long_start_bjt=11, long_end_bjt=22, max_entry_delay_min=30))
        self.assertIsNone(ml.evaluate_cycle_window(t_0105, short_start_bjt=23, short_end_bjt=10, long_start_bjt=11, long_end_bjt=22, max_entry_delay_min=30))
        self.assertIsNone(ml.evaluate_cycle_window(t_0920, short_start_bjt=23, short_end_bjt=10, long_start_bjt=11, long_end_bjt=22, max_entry_delay_min=30))

        # Cycle ignores funding_rate (+, -, 0, None) and keeps sim/live isolated
        for fr in ("0.05", "-0.05", "0", None):
            sub_state = self.dir / f"state_{fr}.sqlite"
            st = ml.TradeStore(sub_state)
            api = self._mock_api(spot=110.0, idx=110.0, rate=0.0)
            api.get_market.return_value["live"]["funding_rate_per_day"] = fr
            api.open_position.return_value = {"id": 1, "status": "succeeded", "position_id": "901", "tx_hash": "0x1"}
            args = self._make_args(live=True, strategy="cycle", auto=True)
            reader = ml.RecorderReader(self.rec_path, ml.DEFAULT_ADDRESS)
            with patch.object(ml, "now_ms", return_value=t_2310):
                tr = ml.MagnetoTrader(args, api, reader, st, self.logger)
                tr.step()
            pos = st.get_open_position("live")
            self.assertIsNotNone(pos)
            self.assertEqual(pos["is_long"], 0)  # Always SHORT at 23:10 BJT regardless of funding!
            self.assertIsNone(st.get_open_position("sim"))  # Sim state untouched
            st.close()

    # 10. --snipe exit: waits when illiquid, peels partial slice when partial liquidity appears, retries 422, closes cleanly
    def test_snipe_exit_partial_then_422_retry_then_full_close(self) -> None:
        t = ml.now_ms()
        store = ml.TradeStore(self.state_path)
        store.create_position(
            mode="live", position_id="606", open_idempotency_key="k606", signal_id=None,
            event_id="cycle-2026-12-20-SHORT", strategy="cycle", is_long=True,
            margin=30.0, leverage=2.0, perp_delta=1.0, entry_price=67.0,
            open_tx_hash="0x606", opened_ms=t - 600_000, deadline_ms=t - 10_000, est_fee_usdc=0.3,
        )
        api = self._mock_api(spot=67.0, idx=67.0, rate=0.0)
        args = self._make_args(live=True, strategy="cycle", snipe=True, snipe_poll_sec=2.0, reduce_slice_usdc=15.0, max_exit_impact_bp=80.0)
        reader = ml.RecorderReader(self.rec_path, ml.DEFAULT_ADDRESS)
        trader = ml.MagnetoTrader(args, api, reader, store, self.logger)

        open_big = {"id": 606, "perp_address": ml.DEFAULT_ADDRESS, "is_long": True, "is_closed": False, "margin": "30", "perp_delta": "1.0", "usd_delta": "-67.0"}
        open_small = {"id": 606, "perp_address": ml.DEFAULT_ADDRESS, "is_long": True, "is_closed": False, "margin": "30", "perp_delta": "0.2", "usd_delta": "-13.4"}
        closed_606 = {"id": 606, "perp_address": ml.DEFAULT_ADDRESS, "is_long": True, "is_closed": True, "close_timestamp": t // 1000, "realized_pnl": "0.50", "spot_price": "67.5"}

        # Step 1: Completely illiquid -> waits without halting or sending order
        api.get_positions.return_value = {"items": [open_big], "total": 1, "has_more": False}
        api.quote_open.return_value = {"simulation": "reverted", "would_revert": {"code": "price_impact_too_high"}, "exceeds_liquidity": True, "max_notional": 4.0}
        trader.step()
        self.assertIsNone(trader.halted_reason)
        api.adjust_position.assert_not_called()
        api.close_position.assert_not_called()

        # Step 2: Partial liquidity (max_notional=25) -> peels 15 USDC via POST /trade/adjust!
        api.quote_open.side_effect = [
            {"simulation": "reverted", "would_revert": {"code": "price_impact_too_high"}, "exceeds_liquidity": True, "max_notional": 25.0},
            {"simulation": "ok", "would_revert": None, "exceeds_liquidity": False, "fill_price": 66.85, "max_notional": 25.0},
        ]
        api.adjust_position.return_value = {"id": 701, "status": "succeeded", "tx_hash": "0xadj606", "realized_pnl": "0.10"}
        trader.step()
        self.assertEqual(api.adjust_position.call_count, 1)
        self.assertIsNone(trader.halted_reason)

        # Step 3: Remaining is small (13.4 USDC), full quote ok, but close hits 422 (snatched mid-flight) -> does NOT halt!
        api.get_positions.return_value = {"items": [open_small], "total": 1, "has_more": False}
        api.quote_open.side_effect = None
        api.quote_open.return_value = {"simulation": "ok", "would_revert": None, "exceeds_liquidity": False, "fill_price": 66.90, "max_notional": 30.0}
        api.close_position.side_effect = ml.ApiError(422, "price_impact_too_high", "liquidity vanished")
        trader.step()
        self.assertIsNone(trader.halted_reason)
        self.assertEqual(store.get_open_position("live")["status"], "open")

        # Step 4: Next snipe poll succeeds -> closes cleanly and settles!
        api.close_position.side_effect = None
        api.close_position.return_value = {"id": 702, "status": "succeeded", "tx_hash": "0xcls606", "realized_pnl": "0.50"}
        api.get_positions.side_effect = [
            {"items": [open_small], "total": 1, "has_more": False},
            {"items": [], "total": 0, "has_more": False},
            {"items": [closed_606], "total": 1, "has_more": False},
        ]
        trader.step()
        self.assertIsNone(store.get_open_position("live"))
        self.assertAlmostEqual(store.all_time_stats("live")["realized_pnl_usdc"], 0.60)  # 0.10 partial + 0.50 final!
        store.close()


if __name__ == "__main__":
    unittest.main()
