"""Unit tests for elon_live.py. Local SQLite + mock API only; never sends live orders."""
from __future__ import annotations

from datetime import datetime, timezone
import logging
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import MagicMock

import elon_live as el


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
) -> None:
    with conn:
        conn.execute(
            "INSERT INTO samples VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                sample_id,
                el.DEFAULT_ADDRESS,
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
            (sample_id, el.TICKER, el.DEFAULT_ADDRESS, received_ms - 100, received_ms),
        )


def insert_post(
    conn: sqlite3.Connection,
    event_id: str,
    created_ms: int,
    imported_ms: int,
    seen_ms: int,
    bootstrap: int = 0,
) -> None:
    with conn:
        conn.execute(
            "INSERT INTO observations VALUES(?,?,?,?,?,?,?,?)",
            (el.TICKER, event_id, created_ms, imported_ms, seen_ms, 1.0, bootstrap, "{}"),
        )


def insert_poll(conn: sqlite3.Connection, received_ms: int) -> None:
    with conn:
        conn.execute(
            "INSERT INTO polls VALUES(?,?,?,?,?,?,?,?,?)",
            (el.TICKER, received_ms - 200, received_ms, "https://xtracker", None, None, 10, 1, None),
        )


class ElonLiveTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.rec_path = self.dir / "perpcity.sqlite"
        self.state_path = self.dir / "elon_live.sqlite"
        self.log_path = self.dir / "elon_live.log"
        self.rec_conn = make_recorder_db(self.rec_path)
        self.logger = logging.getLogger(f"test_{self._testMethodName}")
        self.logger.handlers.clear()
        self.logger.addHandler(logging.NullHandler())

    def tearDown(self) -> None:
        self.rec_conn.close()
        self.tmp.cleanup()

    def _make_args(self, live: bool = False, **overrides):
        argv = [
            "--live" if live else "--sim",
            "--db", str(self.rec_path),
            "--state-db", str(self.state_path),
            "--log", str(self.log_path),
            "--margin", "10",
            "--leverage", "2",
            "--min-hold-sec", "60",
            "--hold-sec", "180",
            "--cooldown-sec", "60",
            "--max-cost-bp", "150",
            "--max-loss-usdc", "2",
            "--daily-loss-limit", "10",
            "--rollover-guard-min", "0",
        ]
        args = el.build_parser().parse_args(argv)
        for k, v in overrides.items():
            setattr(args, k, v)
        return args

    def _mock_api(self, spot: float = 290.0, idx: float = 300.0, rate: float = -0.02) -> MagicMock:
        api = MagicMock(spec=el.BotApiClient)
        api.get_time.return_value = {"server_time_ms": el.now_ms()}
        api.get_me.return_value = {
            "api_key": {"id": 1, "name": "trader", "kind": "agent", "scopes": ["read", "trade"]},
            "can_trade": True,
            "trading_address": "0x1111111111111111111111111111111111111111",
            "trading_status": "bound",
            "approved_markets": [{"perp_address": el.DEFAULT_ADDRESS, "ticker": el.TICKER}],
        }
        api.get_market.return_value = {
            "market": {"perp_address": el.DEFAULT_ADDRESS, "ticker": el.TICKER},
            "live": {
                "spot_price": str(spot),
                "index_price": str(idx),
                "funding_rate_per_day": str(rate),
                "funding_per_day_usd": str(rate * spot),
            },
        }
        api.get_positions.return_value = {"items": [], "total": 0, "has_more": False}
        api.get_all_positions.side_effect = lambda **kw: el.BotApiClient.get_all_positions(api, **kw)
        api.get_executions.return_value = {"items": [], "total": 0, "has_more": False}
        api.quote_open.return_value = {
            "simulation": "ok",
            "would_revert": None,
            "exceeds_liquidity": False,
            "fee_rate": 0.0051,
            "fill_price": spot * 1.0005,
            "effective_fill_price": spot * 1.0056,
            "usd_delta": "-20000000",
            "effective_usd_delta": "-20102000",
            "perp_delta": "68965",
            "min_margin": 5.03,
            "max_margin": 100.0,
            "max_notional": 200.0,
        }
        return api

    def test_post_filters_and_priced_in(self) -> None:
        base = el.now_ms()
        batch = el.PostBatch(base, 1, base - 20_000, base - 60_000, ("p1",))
        tick = el.MarketTick(base - 2000, 295.0, 300.0, -0.01, -3.0, 295.0, 1e9, None, None)
        hist_ok = [(base - 25_000, 300.0), (base - 2000, 300.1)]

        # Strict passes when both basis and funding favorable
        dec = el.evaluate_post_signal(
            batch, tick, hist_ok, now_t=base + 1000, startup_ms=base - 5000, profile="strict", max_lag_ms=15_000
        )
        self.assertTrue(dec.accepted)

        # Priced-in rejected when index already jumped > 0.5 since import
        hist_jumped = [(base - 25_000, 300.0), (base - 2000, 301.0)]
        dec = el.evaluate_post_signal(
            batch, tick, hist_jumped, now_t=base + 1000, startup_ms=base - 5000, profile="volume", max_lag_ms=15_000
        )
        self.assertFalse(dec.accepted)
        self.assertEqual(dec.reason, "priced_in")

        # Volume profile allows basis-only edge; strict rejects it
        pos_fund_tick = el.MarketTick(base - 2000, 295.0, 300.0, 0.01, 3.0, 295.0, 1e9, None, None)
        self.assertFalse(
            el.evaluate_post_signal(
                batch, pos_fund_tick, hist_ok, now_t=base + 1000, startup_ms=base - 5000, profile="strict", max_lag_ms=15_000
            ).accepted
        )
        self.assertTrue(
            el.evaluate_post_signal(
                batch, pos_fund_tick, hist_ok, now_t=base + 1000, startup_ms=base - 5000, profile="volume", max_lag_ms=15_000
            ).accepted
        )

    def test_rollover_guard_friday_noon_ny(self) -> None:
        # 2026-12-25 is Friday; EST is UTC-5, so 12:00 EST = 17:00 UTC.
        fri_noon = int(datetime(2026, 12, 25, 17, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        self.assertTrue(el.is_in_rollover_window(fri_noon, 30))
        thu_noon = int(datetime(2026, 12, 24, 17, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        self.assertFalse(el.is_in_rollover_window(thu_noon, 30))

    def test_quote_cost_per_1k_volume_and_rejections(self) -> None:
        raw = {
            "simulation": "ok",
            "would_revert": None,
            "exceeds_liquidity": False,
            "fee_rate": 0.0051,
            "fill_price": 300.15,
            "effective_fill_price": 301.68,
            "usd_delta": "-20000000",
            "effective_usd_delta": "-20102000",
            "min_margin": 5.03,
            "max_margin": 100.0,
            "max_notional": 200.0,
        }
        qa = el.analyze_quote(
            raw, is_long=True, margin=10, leverage=2, slippage_pct=1, spot_price=300.0,
            max_cost_bp=150, max_loss_usdc=2,
        )
        self.assertTrue(qa.ok)
        self.assertAlmostEqual(qa.entry_fee_bp, 51.0, places=3)
        self.assertAlmostEqual(qa.entry_impact_bp, 5.0, places=2)
        self.assertAlmostEqual(qa.est_round_trip_bp, 112.0, places=2)
        # Round-trip volume = 40 USDC, cost = 20 * 112bp = 0.224 USDC -> 5.6 USDC per 1000 USDC volume.
        self.assertAlmostEqual(qa.cost_per_1k_vol_usdc, 5.6, places=2)

        bad_liq = dict(raw, exceeds_liquidity=True)
        self.assertFalse(
            el.analyze_quote(
                bad_liq, is_long=True, margin=10, leverage=2, slippage_pct=1, spot_price=300.0,
                max_cost_bp=150, max_loss_usdc=2,
            ).ok
        )

    def test_basis_carry_min_hold_converged_and_cooldown(self) -> None:
        t = el.now_ms()
        # Tick with 100 bp discount (spot=297, idx=300) and negative funding
        insert_tick(self.rec_conn, 1, t - 1000, 297.0, 300.0, -0.02, -6.0)
        args = self._make_args(live=False, enable_basis_carry=True, min_basis_bp=60.0, max_trades=5)
        store = el.TradeStore(self.state_path)
        reader = el.RecorderReader(self.rec_path, el.DEFAULT_ADDRESS)
        trader = el.ElonTrader(args, None, reader, store, self.logger)
        trader.step()

        pos = store.get_open_position("sim")
        self.assertIsNotNone(pos)
        self.assertEqual(pos["trigger"], "basis_carry")

        # Price converges immediately, but min_hold_sec hasn't passed -> must NOT close yet!
        insert_tick(self.rec_conn, 2, t + 500, 300.5, 300.0, -0.02, -6.0)
        trader.step()
        self.assertIsNotNone(store.get_open_position("sim"))

        # Advance past min_exit_ms -> now converged triggers clean early exit!
        with store.conn:
            store.conn.execute("UPDATE positions SET min_exit_ms=? WHERE id=?", (t - 1000, pos["id"]))
        trader.step()
        self.assertIsNone(store.get_open_position("sim"))

        # Volume & stats recorded (2 * notional = 40 USDC)
        st = store.stats("sim")
        self.assertEqual(st["closed"], 1)
        self.assertAlmostEqual(st["total_volume_usdc"], 40.0)

        # Immediately after close, cooldown blocks re-entry even if discount returns!
        insert_tick(self.rec_conn, 3, t + 1000, 296.0, 300.0, -0.02, -6.0)
        trader.step()
        self.assertIsNone(store.get_open_position("sim"))
        store.close()

    def test_open_timeout_reconciled_and_exit_failure_halts(self) -> None:
        t = el.now_ms()
        insert_poll(self.rec_conn, t - 1000)
        insert_tick(self.rec_conn, 1, t - 25_000, 290.0, 300.0, -0.02, -5.8)
        insert_tick(self.rec_conn, 2, t - 1000, 290.0, 300.0, -0.02, -5.8)
        insert_post(self.rec_conn, "post-504", t - 40_000, t - 20_000, t)

        api = self._mock_api(spot=290.0, idx=300.0, rate=-0.02)
        captured: dict[str, str] = {}

        def _timeout_open(*args, **kwargs):
            captured["ikey"] = args[5]
            raise el.ApiError(504, "execution_outcome_unknown", "timeout")

        api.open_position.side_effect = _timeout_open
        opened = {
            "id": 55,
            "open_timestamp": t // 1000,
            "perp_address": el.DEFAULT_ADDRESS,
            "is_long": True,
            "is_closed": False,
            "margin": "10",
            "perp_delta": "0.0689",
        }
        api.get_positions.side_effect = [
            {"items": [], "total": 0, "has_more": False},
            {"items": [], "total": 0, "has_more": False},
            {"items": [opened], "total": 1, "has_more": False},
            {"items": [opened], "total": 1, "has_more": False},
        ]
        api.get_executions.side_effect = lambda **kw: {
            "items": [
                {
                    "id": 601,
                    "status": "succeeded",
                    "action": "open_taker",
                    "position_id": "55",
                    "idempotency_key": captured.get("ikey", ""),
                    "tx_hash": "0x504elon",
                }
            ]
            if "ikey" in captured
            else [],
            "total": 1 if "ikey" in captured else 0,
            "has_more": False,
        }

        args = self._make_args(live=True, auto=True)
        store = el.TradeStore(self.state_path)
        reader = el.RecorderReader(self.rec_path, el.DEFAULT_ADDRESS)
        trader = el.ElonTrader(args, api, reader, store, self.logger)
        trader.startup_ms = t - 5000
        trader.last_seen_ms = t - 5000

        trader.step()
        self.assertEqual(api.open_position.call_count, 1)
        pos = store.get_open_position("live")
        self.assertIsNotNone(pos)
        self.assertEqual(pos["position_id"], "55")

        # Now force deadline expired and simulate explicit 422 close failure -> must halt new opens.
        with store.conn:
            store.conn.execute("UPDATE positions SET deadline_ms=? WHERE id=?", (t - 1000, pos["id"]))
        api.close_position.side_effect = el.ApiError(422, "price_impact_too_high", "reverted")
        trader.step()
        self.assertIsNotNone(trader.halted_reason)
        self.assertIn("close_failed:55", trader.halted_reason)
        store.close()

    def test_open_auto_shrink_for_exit_liquidity(self) -> None:
        api = self._mock_api(spot=300.0, idx=305.0, rate=-0.02)
        args = self._make_args(live=True, margin=30.0, leverage=2.0, max_cost_bp=150.0, max_exit_impact_bp=80.0)
        store = el.TradeStore(self.state_path)
        reader = el.RecorderReader(self.rec_path, el.DEFAULT_ADDRESS)
        trader = el.ElonTrader(args, api, reader, store, self.logger)

        # Entry 60 USDC ok, but exit SHORT max_notional is only 30 USDC -> shrinks margin to 30*0.7/2 = 10.5 USDC!
        api.quote_open.side_effect = [
            {"simulation": "ok", "would_revert": None, "exceeds_liquidity": False, "fee_rate": 0.0051, "fill_price": 300.2, "min_margin": 5.06, "max_margin": 100.0},
            {"simulation": "reverted", "would_revert": {"code": "price_impact_too_high"}, "exceeds_liquidity": True, "max_notional": 30.0},
            {"simulation": "ok", "would_revert": None, "exceeds_liquidity": False, "fee_rate": 0.0051, "fill_price": 300.1, "min_margin": 5.06, "max_margin": 100.0},
            {"simulation": "ok", "would_revert": None, "exceeds_liquidity": False, "fee_rate": 0.0051, "fill_price": 299.8, "max_notional": 30.0},
        ]
        qa, eff_m = trader._fit_open_quote(300.0)
        self.assertIsNotNone(qa)
        self.assertTrue(qa.ok)
        self.assertAlmostEqual(eff_m, 10.5, places=2)
        store.close()

    def test_daily_notional_target_and_clamping(self) -> None:
        t = el.now_ms()
        args = self._make_args(
            live=False,
            margin=20.0,
            leverage=2.0,  # 40 USDC per trade
            daily_target_notional=100.0,
            daily_max_notional=120.0,
            max_trades=10,
            continuous=False,
        )
        store = el.TradeStore(self.state_path)
        reader = el.RecorderReader(self.rec_path, el.DEFAULT_ADDRESS)
        trader = el.ElonTrader(args, None, reader, store, self.logger)

        # Simulate 95 USDC already opened today -> remaining to max (120) is 25 USDC -> margin clamped to 12.5 USDC!
        store.create_position(
            mode="sim", trigger="post", position_id="p1", open_idempotency_key="k1",
            signal_id=1, margin=47.5, leverage=2.0, perp_delta=0.3, entry_price=300.0,
            open_tx_hash=None, opened_ms=t, min_exit_ms=t, deadline_ms=t, est_fee_usdc=0.1,
        )
        store.mark_position_closed(1, close_reason="test", exit_price=300.0, close_tx_hash=None, realized_pnl_usdc=0.0)
        eff_m = trader._effective_margin_for_daily_budget(20.0)
        self.assertAlmostEqual(eff_m, 12.5, places=2)

        # Add another 25 USDC -> total 120 >= target 100 -> budget returns None and step() exits cleanly (returns False)
        store.create_position(
            mode="sim", trigger="post", position_id="p2", open_idempotency_key="k2",
            signal_id=2, margin=12.5, leverage=2.0, perp_delta=0.1, entry_price=300.0,
            open_tx_hash=None, opened_ms=t, min_exit_ms=t, deadline_ms=t, est_fee_usdc=0.1,
        )
        store.mark_position_closed(2, close_reason="test", exit_price=300.0, close_tx_hash=None, realized_pnl_usdc=0.0)
        self.assertIsNone(trader._effective_margin_for_daily_budget(20.0))
        args.cooldown_sec = 0
        self.assertFalse(trader.step())
        # With --continuous, step() returns True (idles until next UTC day) instead of exiting
        args.continuous = True
        self.assertTrue(trader.step())
        store.close()

    # P1-5: Recorder DB deleted/corrupted -> open live position still exits on hard timeout!
    def test_p1_5_recorder_db_outage_still_manages_exit(self) -> None:
        t = el.now_ms()
        store = el.TradeStore(self.state_path)
        store.create_position(
            mode="live", trigger="post", position_id="777", open_idempotency_key="ke777",
            signal_id=1, margin=10.0, leverage=2.0, perp_delta=0.06, entry_price=300.0,
            open_tx_hash="0xopen", opened_ms=t - 200_000, min_exit_ms=t - 140_000,
            deadline_ms=t - 10_000, est_fee_usdc=0.2,
        )
        # Delete the recorder DB to simulate outage!
        self.rec_conn.close()
        self.rec_path.unlink()

        api = self._mock_api()
        open_item = {"id": 777, "perp_address": el.DEFAULT_ADDRESS, "is_long": True, "is_closed": False, "margin": "10"}
        closed_item = {
            "id": 777, "perp_address": el.DEFAULT_ADDRESS, "is_long": True, "is_closed": True,
            "close_timestamp": t // 1000, "realized_pnl": "0.15", "spot_price": "302.0",
        }
        api.get_positions.side_effect = [
            {"items": [open_item], "total": 1, "has_more": False},
            {"items": [], "total": 0, "has_more": False},
            {"items": [closed_item], "total": 1, "has_more": False},
        ]
        api.close_position.return_value = {"id": 888, "status": "succeeded", "tx_hash": "0xcls777", "realized_pnl": "0.15"}

        args = self._make_args(live=True, auto=True)
        reader = el.RecorderReader(self.rec_path, el.DEFAULT_ADDRESS)
        trader = el.ElonTrader(args, api, reader, store, self.logger)
        trader.step()

        api.close_position.assert_called_once()
        self.assertIsNone(store.get_open_position("live"))
        self.assertAlmostEqual(store.stats("live")["realized_pnl_usdc"], 0.15)
        store.close()
        # Re-open dummy conn so tearDown succeeds cleanly
        self.rec_conn = make_recorder_db(self.rec_path)


if __name__ == "__main__":
    unittest.main()
