"""Single-file MAGNETO live & simulated trading script for Perp City.

Default mode is read-only/simulation. Live order submission requires --live,
a trading-scoped PERPCITY_TRADING_KEY, and explicit user confirmation before
opening a position. Does not modify focus.py, perpcity.sqlite, or mag_trial.py.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from http.client import HTTPException
import json
import logging
import math
import os
from pathlib import Path
import re
import sqlite3
import sys
import time
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener
import uuid

API_BASE = "https://bot-api.perp.city"
TICKER = "MAGNETO"
DEFAULT_ADDRESS = "0x8a0b685eff47548ca33dc57dacec2391e3d9eef9"
CHAIN_ID = 42161
Q96 = 1 << 96


def now_ms() -> int:
    return time.time_ns() // 1_000_000


def utc_iso(ms: int | None = None) -> str:
    t = now_ms() if ms is None else ms
    return datetime.fromtimestamp(t / 1000, timezone.utc).isoformat(timespec="milliseconds")


def utc_day_start_ms(ms: int | None = None) -> int:
    t = now_ms() if ms is None else ms
    dt = datetime.fromtimestamp(t / 1000, timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    return int(dt.timestamp() * 1000)


BJT = timezone(timedelta(hours=8))


@dataclass(frozen=True)
class CycleWindow:
    slot_id: str
    side: int  # 1 = long, -1 = short
    deadline_ms: int
    bjt_hour: int


def evaluate_cycle_window(
    ts_ms: int,
    *,
    short_start_bjt: int,
    short_end_bjt: int,
    long_start_bjt: int,
    long_end_bjt: int,
    cycle_sides: str = "both",
    min_remaining_min: int = 30,
    max_entry_delay_min: int = 0,
) -> CycleWindow | None:
    """Return active geomagnetic diurnal-cycle trading window (Beijing Time, UTC+8) or None.

    Supports both same-day windows (start < end, e.g. 11 -> 22) and overnight wrap-around
    windows (start > end, e.g. 23 -> 10 next day) with a stable slot_id anchored to start day.
    When max_entry_delay_min > 0, new entries are only allowed within that many minutes of the
    window start (anchored to wall-clock start, never reset by restarts).
    """
    dt = datetime.fromtimestamp(ts_ms / 1000, BJT)
    day_start = dt.replace(hour=0, minute=0, second=0, microsecond=0)

    def _active_interval(start_h: int, end_h: int) -> tuple[str, int] | None:
        for day_offset in (0, -1):
            anchor = day_start + timedelta(days=day_offset)
            s = anchor + timedelta(hours=start_h)
            e = anchor + timedelta(hours=end_h if end_h > start_h else end_h + 24)
            s_ms = int(s.timestamp() * 1000)
            e_ms = int(e.timestamp() * 1000)
            latest_entry_ms = e_ms - min_remaining_min * 60_000
            if max_entry_delay_min > 0:
                latest_entry_ms = min(latest_entry_ms, s_ms + max_entry_delay_min * 60_000)
            if s_ms <= ts_ms < latest_entry_ms:
                return anchor.strftime("%Y-%m-%d"), e_ms
        return None

    if cycle_sides in ("both", "short"):
        hit = _active_interval(short_start_bjt, short_end_bjt)
        if hit is not None:
            anchor_day, e_ms = hit
            return CycleWindow(slot_id=f"cycle-{anchor_day}-SHORT", side=-1, deadline_ms=e_ms, bjt_hour=dt.hour)

    if cycle_sides in ("both", "long"):
        hit = _active_interval(long_start_bjt, long_end_bjt)
        if hit is not None:
            anchor_day, e_ms = hit
            return CycleWindow(slot_id=f"cycle-{anchor_day}-LONG", side=1, deadline_ms=e_ms, bjt_hour=dt.hour)

    return None


def parse_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        num = float(val)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def parse_int(val: Any) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def decode_x96_price(val: Any) -> float | None:
    raw = parse_int(val)
    if raw is None or raw <= 0:
        return None
    p = (raw / Q96) ** 2
    return p if math.isfinite(p) and p > 0 else None


def setup_logging(log_path: Path, verbose: bool = False) -> logging.Logger:
    logger = logging.getLogger("magneto_live")
    logger.setLevel(logging.DEBUG if verbose else logging.INFO)
    logger.handlers.clear()
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    logger.addHandler(sh)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    fh = logging.FileHandler(log_path, encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(fh)
    return logger


# ---------------------------------------------------------------------------
# HTTP Client (fixed official host, no redirects, no secret logging)
# ---------------------------------------------------------------------------

class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


class ApiError(RuntimeError):
    def __init__(
        self,
        status: int,
        code: str,
        message: str,
        details: Any = None,
        body: Any = None,
    ) -> None:
        super().__init__(f"HTTP {status} [{code}]: {message}")
        self.status = status
        self.code = code
        self.message = message
        self.details = details
        self.body = body


def is_uncertain_order_error(exc: ApiError) -> bool:
    """Return True when an order API failure may have executed on-chain and must be reconciled."""
    if exc.status in (0, 500, 502, 503, 504):
        return True
    if exc.code in ("network_error", "invalid_response_json", "execution_outcome_unknown", "execution_in_progress"):
        return True
    return False


class BotApiClient:
    def __init__(
        self,
        api_key: str | None,
        base_url: str = API_BASE,
        timeout: float = 20.0,
    ) -> None:
        if base_url != API_BASE:
            raise ValueError(f"Refusing non-official API host: {base_url}")
        self.base_url = base_url
        self._api_key = api_key
        self.timeout = timeout
        self._opener = build_opener(NoRedirect)

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
        idempotency_key: str | None = None,
        auth: bool = True,
        retry_429: bool = False,
    ) -> Any:
        url = self.base_url + path
        if params:
            clean = {k: v for k, v in params.items() if v is not None}
            if clean:
                url += "?" + urlencode(clean)
        headers: dict[str, str] = {
            "Accept": "application/json",
            "User-Agent": "MagnetoLive/1.0",
        }
        if auth:
            if not self._api_key:
                raise ApiError(401, "missing_api_key", "API key not configured")
            headers["X-API-Key"] = self._api_key
        if idempotency_key is not None:
            headers["Idempotency-Key"] = idempotency_key
        data = None
        if body is not None:
            data = json.dumps(body, separators=(",", ":")).encode("utf-8")
            headers["Content-Type"] = "application/json"

        attempts = 3 if retry_429 else 1
        for attempt in range(attempts):
            req = Request(url, data=data, headers=headers, method=method)
            try:
                with self._opener.open(req, timeout=self.timeout) as resp:
                    raw = resp.read().decode("utf-8")
                    if not raw:
                        return {}
                    try:
                        return json.loads(raw)
                    except json.JSONDecodeError as exc:
                        raise ApiError(0, "invalid_response_json", f"Truncated or invalid JSON response: {exc}") from None
            except HTTPError as exc:
                raw_err = ""
                try:
                    raw_err = exc.read().decode("utf-8", errors="replace")
                finally:
                    exc.close()
                if exc.code == 429 and retry_429 and attempt + 1 < attempts:
                    retry_after = parse_int(exc.headers.get("Retry-After")) or 2
                    time.sleep(min(max(retry_after, 1), 15))
                    continue
                parsed: Any = None
                try:
                    parsed = json.loads(raw_err) if raw_err else None
                except json.JSONDecodeError:
                    parsed = None
                err_obj = parsed.get("error") if isinstance(parsed, dict) else None
                if isinstance(err_obj, dict):
                    code = str(err_obj.get("code") or f"http_{exc.code}")
                    msg = str(err_obj.get("message") or parsed.get("detail") or exc.reason)
                    details = err_obj.get("details")
                else:
                    code = f"http_{exc.code}"
                    msg = str(parsed.get("detail") if isinstance(parsed, dict) else raw_err or exc.reason)
                    details = None
                raise ApiError(exc.code, code, msg, details=details, body=parsed) from None
            except (URLError, OSError, HTTPException, TimeoutError) as exc:
                raise ApiError(0, "network_error", str(exc)) from None

    def get_time(self) -> dict[str, Any]:
        return self._request("GET", "/time", auth=False, retry_429=True)

    def get_me(self) -> dict[str, Any]:
        return self._request("GET", "/me", retry_429=True)

    def get_market(self, perp_address: str) -> dict[str, Any]:
        return self._request("GET", f"/markets/{perp_address}", retry_429=True)

    def get_positions(
        self,
        *,
        perp_address: str | None = None,
        is_open: bool | None = True,
        limit: int = 100,
        offset: int = 0,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"limit": limit, "offset": offset}
        if perp_address is not None:
            params["perp_address"] = perp_address
        if is_open is not None:
            params["is_open"] = "true" if is_open else "false"
        return self._request("GET", "/me/positions", params=params, retry_429=True)

    def get_all_positions(
        self,
        *,
        perp_address: str | None = None,
        is_open: bool | None = True,
        limit: int = 100,
        max_pages: int = 20,
    ) -> tuple[list[dict[str, Any]], bool]:
        """Paginate /me/positions completely. Returns (items, is_complete)."""
        all_items: list[dict[str, Any]] = []
        offset = 0
        for _ in range(max_pages):
            if offset == 0:
                resp = self.get_positions(perp_address=perp_address, is_open=is_open, limit=limit)
            else:
                resp = self.get_positions(perp_address=perp_address, is_open=is_open, limit=limit, offset=offset)
            items = resp.get("items") or []
            all_items.extend(items)
            if not resp.get("has_more"):
                return all_items, True
            if not items:
                return all_items, False
            offset += len(items)
        return all_items, False

    def get_executions(self, limit: int = 20, offset: int = 0) -> dict[str, Any]:
        return self._request(
            "GET", "/trade/executions", params={"limit": limit, "offset": offset}, retry_429=True
        )

    def get_execution(self, execution_id: int) -> dict[str, Any]:
        return self._request("GET", f"/trade/executions/{execution_id}", retry_429=True)

    def quote_open(
        self,
        perp_address: str,
        is_long: bool,
        margin: float,
        leverage: float,
        slippage_pct: float,
    ) -> dict[str, Any]:
        payload = {
            "perp_address": perp_address,
            "is_long": bool(is_long),
            "margin": float(margin),
            "leverage": float(leverage),
            "slippage_pct": float(slippage_pct),
        }
        return self._request("POST", "/trade/quote", body=payload, retry_429=True)

    def open_position(
        self,
        perp_address: str,
        is_long: bool,
        margin: float,
        leverage: float,
        slippage_pct: float,
        idempotency_key: str,
    ) -> dict[str, Any]:
        payload = {
            "perp_address": perp_address,
            "is_long": bool(is_long),
            "margin": float(margin),
            "leverage": float(leverage),
            "slippage_pct": float(slippage_pct),
        }
        return self._request(
            "POST", "/trade/open", body=payload, idempotency_key=idempotency_key, retry_429=False
        )

    def close_position(
        self,
        perp_address: str,
        position_id: str | int,
        slippage_pct: float,
        idempotency_key: str,
    ) -> dict[str, Any]:
        payload = {
            "perp_address": perp_address,
            "position_id": str(position_id),
            "slippage_pct": float(slippage_pct),
        }
        return self._request(
            "POST", "/trade/close", body=payload, idempotency_key=idempotency_key, retry_429=False
        )

    def adjust_position(
        self,
        perp_address: str,
        position_id: str | int,
        perp_delta: int,
        slippage_pct: float,
        idempotency_key: str,
        margin_delta: float = 0.0,
    ) -> dict[str, Any]:
        payload = {
            "perp_address": perp_address,
            "position_id": str(position_id),
            "margin_delta": float(margin_delta),
            "perp_delta": str(int(perp_delta)),
            "slippage_pct": float(slippage_pct),
        }
        return self._request(
            "POST", "/trade/adjust", body=payload, idempotency_key=idempotency_key, retry_429=False
        )


# ---------------------------------------------------------------------------
# Read-only Recorder DB Reader (perpcity.sqlite, URI mode=ro, short queries)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class NoaaObs:
    event_id: str
    event_ms: int
    seen_ms: int
    value: float
    raw: dict[str, Any]


@dataclass(frozen=True)
class MarketTick:
    received_ms: int
    spot: float
    idx: float
    funding_rate: float | None
    funding_usd: float | None
    fair: float | None
    liquidity: float | None
    source_time: str | None
    indexed_at: str | None


class RecorderReader:
    def __init__(self, db_path: Path, address: str) -> None:
        self.db_path = db_path
        self.address = address.lower()

    def _connect(self) -> sqlite3.Connection:
        uri = self.db_path.resolve().as_uri() + "?mode=ro"
        return sqlite3.connect(uri, uri=True, timeout=5)

    def health(self) -> dict[str, Any]:
        if not self.db_path.exists():
            return {"exists": False, "path": str(self.db_path)}
        conn = self._connect()
        try:
            conn.execute("BEGIN")
            poll_ok = conn.execute(
                "SELECT started_ms, received_ms, n, added FROM polls "
                "WHERE ticker=? AND error IS NULL ORDER BY received_ms DESC LIMIT 1",
                (TICKER,),
            ).fetchone()
            poll_any = conn.execute(
                "SELECT started_ms, received_ms, error FROM polls "
                "WHERE ticker=? ORDER BY received_ms DESC LIMIT 1",
                (TICKER,),
            ).fetchone()
            obs = conn.execute(
                "SELECT event_id, event_ms, seen_ms, value FROM observations "
                "WHERE ticker=? AND bootstrap=0 ORDER BY seen_ms DESC, event_ms DESC LIMIT 1",
                (TICKER,),
            ).fetchone()
            tick = conn.execute(
                "SELECT f.received_ms, s.spot, s.idx, s.funding_rate, s.funding_usd, s.source_time "
                "FROM focus_ticks f JOIN samples s ON s.id=f.sample_id AND f.address=s.address "
                "WHERE f.ticker=? AND f.address=? ORDER BY f.received_ms DESC LIMIT 1",
                (TICKER, self.address),
            ).fetchone()
            conn.rollback()
            return {
                "exists": True,
                "path": str(self.db_path),
                "last_ok_poll": poll_ok,
                "last_poll": poll_any,
                "last_obs": obs,
                "last_tick": tick,
            }
        finally:
            conn.close()

    def latest_ok_poll_ms(self) -> int | None:
        conn = self._connect()
        try:
            conn.execute("BEGIN")
            row = conn.execute(
                "SELECT max(received_ms) FROM polls WHERE ticker=? AND error IS NULL",
                (TICKER,),
            ).fetchone()
            conn.rollback()
            return int(row[0]) if row and row[0] is not None else None
        finally:
            conn.close()

    def new_noaa_batches(self, after_seen_ms: int) -> list[NoaaObs]:
        """Return the latest-event_ms observation for each seen_ms batch > after_seen_ms."""
        conn = self._connect()
        try:
            conn.execute("BEGIN")
            rows = conn.execute(
                "SELECT event_id, event_ms, seen_ms, value, raw_json FROM observations "
                "WHERE ticker=? AND bootstrap=0 AND seen_ms>? "
                "ORDER BY seen_ms ASC, event_ms DESC",
                (TICKER, after_seen_ms),
            ).fetchall()
            conn.rollback()
        finally:
            conn.close()

        result: list[NoaaObs] = []
        seen_batches: set[int] = set()
        for event_id, event_ms, seen_ms, value, raw_json in rows:
            if seen_ms in seen_batches:
                continue
            seen_batches.add(seen_ms)
            raw = {}
            if raw_json:
                try:
                    raw = json.loads(raw_json)
                except json.JSONDecodeError:
                    raw = {}
            val = parse_float(value)
            if val is None:
                continue
            result.append(
                NoaaObs(
                    event_id=str(event_id),
                    event_ms=int(event_ms),
                    seen_ms=int(seen_ms),
                    value=val,
                    raw=raw,
                )
            )
        return result

    def tick_at_or_before(self, ts_ms: int) -> MarketTick | None:
        conn = self._connect()
        try:
            conn.execute("BEGIN")
            row = conn.execute(
                "SELECT f.received_ms, s.spot, s.idx, s.funding_rate, s.funding_usd, "
                "       s.fair, s.liquidity, s.source_time, s.indexed_at "
                "FROM focus_ticks f JOIN samples s ON s.id=f.sample_id AND f.address=s.address "
                "WHERE f.ticker=? AND f.address=? AND f.received_ms<=? "
                "ORDER BY f.received_ms DESC LIMIT 1",
                (TICKER, self.address, ts_ms),
            ).fetchone()
            conn.rollback()
        finally:
            conn.close()
        return self._row_to_tick(row)

    def latest_tick(self) -> MarketTick | None:
        return self.tick_at_or_before(2**62)

    @staticmethod
    def _row_to_tick(row: Any) -> MarketTick | None:
        if not row:
            return None
        spot = parse_float(row[1])
        idx = parse_float(row[2])
        if spot is None or idx is None or spot <= 0 or idx <= 0:
            return None
        return MarketTick(
            received_ms=int(row[0]),
            spot=spot,
            idx=idx,
            funding_rate=parse_float(row[3]),
            funding_usd=parse_float(row[4]),
            fair=parse_float(row[5]),
            liquidity=parse_float(row[6]),
            source_time=row[7],
            indexed_at=row[8],
        )


# ---------------------------------------------------------------------------
# Signal & Quote Evaluation
# ---------------------------------------------------------------------------

@dataclass
class SignalDecision:
    accepted: bool
    reason: str
    side: int | None = None  # 1 = long, -1 = short
    diff_nt: float | None = None
    obs_lag_ms: int | None = None
    tick_lag_ms: int | None = None
    satellite: str | None = None


def evaluate_signal(
    obs: NoaaObs,
    tick: MarketTick | None,
    *,
    now_t: int,
    startup_ms: int,
    last_event_ms: int | None,
    threshold_nt: float,
    max_lag_ms: int,
    allow_satellite: str,
    ignore_wall_staleness: bool = False,
) -> SignalDecision:
    obs_lag_ms = obs.seen_ms - obs.event_ms
    sat = str(obs.raw.get("satellite")) if obs.raw.get("satellite") is not None else None
    if sat is None and "/" in obs.event_id:
        sat = obs.event_id.split("/", 1)[0]

    if obs.seen_ms < startup_ms:
        return SignalDecision(False, "pre_startup_signal", obs_lag_ms=obs_lag_ms, satellite=sat)
    if last_event_ms is not None and obs.event_ms <= last_event_ms:
        return SignalDecision(False, "out_of_order_event", obs_lag_ms=obs_lag_ms, satellite=sat)
    if not ignore_wall_staleness and (now_t - obs.seen_ms) > max_lag_ms:
        return SignalDecision(False, "stale_signal_wall", obs_lag_ms=obs_lag_ms, satellite=sat)
    if allow_satellite and sat and sat != allow_satellite:
        return SignalDecision(
            False, f"satellite_mismatch:{sat}!={allow_satellite}", obs_lag_ms=obs_lag_ms, satellite=sat
        )
    # Check optional NOAA quality / flag fields if present and non-zero/bad.
    for qk in ("quality", "flag", "arcjet_flag"):
        qv = obs.raw.get(qk)
        if isinstance(qv, bool) and qv:
            return SignalDecision(False, f"noaa_quality_flag:{qk}", obs_lag_ms=obs_lag_ms, satellite=sat)
        if isinstance(qv, (int, float)) and qv != 0:
            return SignalDecision(False, f"noaa_quality_flag:{qk}={qv}", obs_lag_ms=obs_lag_ms, satellite=sat)

    if tick is None:
        return SignalDecision(False, "missing_tick", obs_lag_ms=obs_lag_ms, satellite=sat)
    tick_lag_ms = obs.seen_ms - tick.received_ms
    if tick_lag_ms < 0 or tick_lag_ms > max_lag_ms:
        return SignalDecision(
            False, "stale_tick", obs_lag_ms=obs_lag_ms, tick_lag_ms=tick_lag_ms, satellite=sat
        )
    if tick.funding_rate is None:
        return SignalDecision(
            False, "missing_funding", obs_lag_ms=obs_lag_ms, tick_lag_ms=tick_lag_ms, satellite=sat
        )

    diff = obs.value - tick.idx
    if abs(diff) < threshold_nt:
        return SignalDecision(
            False, "below_threshold", diff_nt=diff, obs_lag_ms=obs_lag_ms, tick_lag_ms=tick_lag_ms, satellite=sat
        )
    side = 1 if diff > 0 else -1

    # Conservative filter:
    # Long: spot < idx and funding_rate < 0
    # Short: spot > idx and funding_rate > 0
    basis_ok = (tick.spot < tick.idx) if side == 1 else (tick.spot > tick.idx)
    if not basis_ok:
        return SignalDecision(
            False, "basis_filter", side=side, diff_nt=diff, obs_lag_ms=obs_lag_ms, tick_lag_ms=tick_lag_ms, satellite=sat
        )
    funding_ok = (tick.funding_rate < 0) if side == 1 else (tick.funding_rate > 0)
    if not funding_ok:
        return SignalDecision(
            False, "funding_filter", side=side, diff_nt=diff, obs_lag_ms=obs_lag_ms, tick_lag_ms=tick_lag_ms, satellite=sat
        )

    return SignalDecision(
        True, "accepted", side=side, diff_nt=diff, obs_lag_ms=obs_lag_ms, tick_lag_ms=tick_lag_ms, satellite=sat
    )


@dataclass
class QuoteAnalysis:
    ok: bool
    reason: str
    is_long: bool
    margin: float
    leverage: float
    notional: float
    slippage_pct: float
    simulation: str | None
    would_revert: Any
    fill_price: float | None
    spot_price: float | None
    perp_delta: float | None
    min_margin: float | None
    max_margin: float | None
    max_notional: float | None
    opening_fee_usdc: float | None
    entry_fee_bp: float | None
    entry_impact_bp: float | None
    est_round_trip_bp: float | None
    est_round_trip_usdc: float | None
    worst_case_loss_usdc: float | None
    raw: dict[str, Any]


def _pick_float(d: dict[str, Any], *keys: str) -> float | None:
    for k in keys:
        if k in d:
            v = parse_float(d[k])
            if v is not None:
                return v
    return None


def analyze_quote(
    raw: dict[str, Any],
    *,
    is_long: bool,
    margin: float,
    leverage: float,
    slippage_pct: float,
    spot_price: float | None,
    max_cost_bp: float,
    max_loss_usdc: float,
) -> QuoteAnalysis:
    notional = margin * leverage
    simulation = raw.get("simulation")
    would_revert = raw.get("would_revert")

    min_margin = _pick_float(raw, "min_margin")
    max_margin = _pick_float(raw, "max_margin")
    max_notional = _pick_float(raw, "max_notional")
    exceeds_liquidity = bool(raw.get("exceeds_liquidity"))
    perp_delta = _pick_float(raw, "perp_delta", "size", "units")
    fill_price = _pick_float(raw, "fill_price", "avg_fill_price", "execution_price", "entry_price", "price")
    effective_fill_price = _pick_float(raw, "effective_fill_price")
    ref_spot = spot_price or _pick_float(raw, "spot_price", "mark_price", "current_price")

    # Extract opening fee in USDC and bps from actual Perp City /trade/quote fields
    # (fee_rate as decimal fraction, usd_delta & effective_usd_delta in 6-decimal USDC).
    opening_fee_usdc = _pick_float(raw, "opening_fee", "open_fee", "fee_usd", "fee_usdc", "total_fee", "fee")
    if opening_fee_usdc is None:
        usd_delta = _pick_float(raw, "usd_delta")
        eff_usd_delta = _pick_float(raw, "effective_usd_delta")
        if usd_delta is not None and eff_usd_delta is not None:
            opening_fee_usdc = abs(eff_usd_delta - usd_delta) / 1e6
    if opening_fee_usdc is None and isinstance(raw.get("fees"), dict):
        fees_obj = raw["fees"]
        opening_fee_usdc = _pick_float(fees_obj, "total", "total_usd", "total_usdc", "opening_fee")
        if opening_fee_usdc is None:
            parts = [parse_float(v) for v in fees_obj.values()]
            nums = [x for x in parts if x is not None and x >= 0]
            if nums:
                opening_fee_usdc = sum(nums)

    entry_fee_bp = _pick_float(raw, "fee_bps", "fee_bp")
    if entry_fee_bp is None:
        fee_rate = _pick_float(raw, "fee_rate")
        if fee_rate is not None:
            entry_fee_bp = fee_rate * 1e4
    if entry_fee_bp is None and fill_price is not None and effective_fill_price is not None and fill_price > 0:
        entry_fee_bp = abs(effective_fill_price / fill_price - 1.0) * 1e4
    if entry_fee_bp is None and opening_fee_usdc is not None and notional > 0:
        entry_fee_bp = (opening_fee_usdc / notional) * 1e4
    elif opening_fee_usdc is None and entry_fee_bp is not None and notional > 0:
        opening_fee_usdc = notional * entry_fee_bp / 1e4

    entry_impact_bp = _pick_float(raw, "price_impact_bps", "price_impact_bp")
    if entry_impact_bp is None:
        impact_pct = _pick_float(raw, "price_impact_pct")
        if impact_pct is not None:
            entry_impact_bp = abs(impact_pct) * 100.0
    if entry_impact_bp is None and fill_price is not None and ref_spot is not None and ref_spot > 0:
        side = 1 if is_long else -1
        entry_impact_bp = side * (fill_price / ref_spot - 1.0) * 1e4

    est_round_trip_bp: float | None = None
    est_round_trip_usdc: float | None = None
    if entry_fee_bp is not None and entry_impact_bp is not None:
        est_round_trip_bp = 2.0 * max(entry_fee_bp, 0.0) + 2.0 * max(entry_impact_bp, 0.0)
        est_round_trip_usdc = notional * est_round_trip_bp / 1e4

    worst_case_loss = min(
        margin,
        max_loss_usdc + (est_round_trip_usdc or 0.0) + notional * (slippage_pct / 100.0),
    )

    ok = True
    reason = "ok"
    if would_revert:
        ok = False
        rv_code = would_revert.get("code") if isinstance(would_revert, dict) else str(would_revert)
        reason = f"would_revert:{rv_code}"
    elif exceeds_liquidity:
        ok = False
        reason = "exceeds_liquidity"
    elif simulation != "ok":
        ok = False
        reason = f"simulation_{simulation or 'missing'}"
    elif min_margin is not None and margin < min_margin:
        ok = False
        reason = f"below_min_margin:{margin}<{min_margin}"
    elif max_margin is not None and margin > max_margin:
        ok = False
        reason = f"above_max_margin:{margin}>{max_margin}"
    elif max_notional is not None and notional > max_notional:
        ok = False
        reason = f"above_max_notional:{notional}>{max_notional}"
    elif fill_price is None or fill_price <= 0 or not math.isfinite(fill_price):
        ok = False
        reason = "missing_fill_price"
    elif entry_fee_bp is None or entry_impact_bp is None or est_round_trip_bp is None or not math.isfinite(est_round_trip_bp):
        ok = False
        reason = "unreliable_cost_bound"
    elif est_round_trip_bp > max_cost_bp:
        ok = False
        reason = f"cost_too_high:{est_round_trip_bp:.2f}bp>{max_cost_bp:.2f}bp"

    return QuoteAnalysis(
        ok=ok,
        reason=reason,
        is_long=is_long,
        margin=margin,
        leverage=leverage,
        notional=notional,
        slippage_pct=slippage_pct,
        simulation=simulation,
        would_revert=would_revert,
        fill_price=fill_price,
        spot_price=ref_spot,
        perp_delta=perp_delta,
        min_margin=min_margin,
        max_margin=max_margin,
        max_notional=max_notional,
        opening_fee_usdc=opening_fee_usdc,
        entry_fee_bp=entry_fee_bp,
        entry_impact_bp=entry_impact_bp,
        est_round_trip_bp=est_round_trip_bp,
        est_round_trip_usdc=est_round_trip_usdc,
        worst_case_loss_usdc=worst_case_loss,
        raw=raw,
    )


# ---------------------------------------------------------------------------
# State & Trade Persistence (magneto_live.sqlite)
# ---------------------------------------------------------------------------

class TradeStore:
    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(db_path), timeout=20)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS meta(
                key TEXT PRIMARY KEY,
                value TEXT
            );
            CREATE TABLE IF NOT EXISTS processed_events(
                event_id TEXT PRIMARY KEY,
                seen_ms INTEGER NOT NULL,
                event_ms INTEGER NOT NULL,
                decision TEXT NOT NULL,
                reason TEXT,
                created_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS signals(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                seen_ms INTEGER NOT NULL,
                event_ms INTEGER NOT NULL,
                event_id TEXT NOT NULL,
                noaa_total REAL NOT NULL,
                spot REAL,
                idx REAL,
                diff_nt REAL,
                funding_rate REAL,
                funding_usd REAL,
                side INTEGER,
                decision TEXT NOT NULL,
                reason TEXT,
                raw_json TEXT,
                created_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS quotes(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                signal_id INTEGER,
                mode TEXT NOT NULL,
                is_long INTEGER NOT NULL,
                margin REAL NOT NULL,
                leverage REAL NOT NULL,
                slippage_pct REAL NOT NULL,
                ok INTEGER NOT NULL,
                reject_reason TEXT,
                fill_price REAL,
                est_fee_bp REAL,
                est_impact_bp REAL,
                est_round_trip_bp REAL,
                raw_json TEXT,
                created_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS intents(
                idempotency_key TEXT PRIMARY KEY,
                action TEXT NOT NULL,
                mode TEXT NOT NULL,
                signal_id INTEGER,
                position_id TEXT,
                perp_address TEXT NOT NULL,
                request_json TEXT NOT NULL,
                status TEXT NOT NULL,
                execution_id INTEGER,
                user_op_hash TEXT,
                tx_hash TEXT,
                response_json TEXT,
                error TEXT,
                strategy TEXT,
                slot_id TEXT,
                deadline_ms INTEGER,
                trading_address TEXT,
                created_ms INTEGER NOT NULL,
                updated_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS positions(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                mode TEXT NOT NULL,
                position_id TEXT,
                open_idempotency_key TEXT UNIQUE,
                close_idempotency_key TEXT,
                signal_id INTEGER,
                event_id TEXT,
                strategy TEXT,
                trading_address TEXT,
                is_long INTEGER NOT NULL,
                margin REAL NOT NULL,
                leverage REAL NOT NULL,
                notional REAL NOT NULL,
                perp_delta REAL,
                entry_price REAL,
                exit_price REAL,
                open_tx_hash TEXT,
                close_tx_hash TEXT,
                opened_ms INTEGER NOT NULL,
                deadline_ms INTEGER NOT NULL,
                closed_ms INTEGER,
                close_reason TEXT,
                status TEXT NOT NULL,
                settlement_status TEXT DEFAULT 'open',
                est_fee_usdc REAL,
                est_pnl_usdc REAL,
                realized_pnl_usdc REAL,
                open_raw_json TEXT,
                close_raw_json TEXT
            );
            CREATE TABLE IF NOT EXISTS consumed_slots(
                trading_address TEXT NOT NULL,
                mode TEXT NOT NULL,
                perp_address TEXT NOT NULL,
                slot_id TEXT NOT NULL,
                status TEXT NOT NULL,
                created_ms INTEGER NOT NULL,
                PRIMARY KEY(trading_address, mode, perp_address, slot_id)
            );
            CREATE TABLE IF NOT EXISTS settlements(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                settlement_key TEXT UNIQUE NOT NULL,
                mode TEXT NOT NULL,
                position_id TEXT,
                execution_id INTEGER,
                action TEXT NOT NULL,
                settled_ms INTEGER NOT NULL,
                realized_pnl_usdc REAL,
                est_pnl_usdc REAL,
                fee_usdc REAL,
                funding_usdc REAL,
                margin_delta_usdc REAL,
                is_confirmed INTEGER NOT NULL,
                source TEXT NOT NULL,
                raw_json TEXT
            );
            """
        )
        self._migrate_columns()

    def _migrate_columns(self) -> None:
        migrations = {
            "intents": [
                ("strategy", "TEXT"),
                ("slot_id", "TEXT"),
                ("deadline_ms", "INTEGER"),
                ("trading_address", "TEXT"),
            ],
            "positions": [
                ("strategy", "TEXT"),
                ("trading_address", "TEXT"),
                ("settlement_status", "TEXT DEFAULT 'open'"),
                ("est_pnl_usdc", "REAL"),
            ],
        }
        with self.conn:
            for table, cols in migrations.items():
                existing = {r["name"] for r in self.conn.execute(f"PRAGMA table_info({table})").fetchall()}
                for col, col_type in cols:
                    if col not in existing:
                        self.conn.execute(f"ALTER TABLE {table} ADD COLUMN {col} {col_type}")

    def close(self) -> None:
        self.conn.close()

    def get_meta(self, key: str, default: str | None = None) -> str | None:
        row = self.conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row["value"] if row else default

    def set_meta(self, key: str, value: str) -> None:
        with self.conn:
            self.conn.execute("INSERT OR REPLACE INTO meta(key, value) VALUES(?, ?)", (key, value))

    def is_event_processed(self, event_id: str) -> bool:
        row = self.conn.execute(
            "SELECT 1 FROM processed_events WHERE event_id=?", (event_id,)
        ).fetchone()
        return row is not None

    def mark_event_processed(
        self, event_id: str, seen_ms: int, event_ms: int, decision: str, reason: str
    ) -> None:
        with self.conn:
            self.conn.execute(
                "INSERT OR IGNORE INTO processed_events VALUES(?,?,?,?,?,?)",
                (event_id, seen_ms, event_ms, decision, reason, now_ms()),
            )

    def record_signal(
        self, obs: NoaaObs, tick: MarketTick | None, dec: SignalDecision
    ) -> int:
        with self.conn:
            cur = self.conn.execute(
                "INSERT INTO signals(seen_ms,event_ms,event_id,noaa_total,spot,idx,diff_nt,"
                "funding_rate,funding_usd,side,decision,reason,raw_json,created_ms) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    obs.seen_ms,
                    obs.event_ms,
                    obs.event_id,
                    obs.value,
                    tick.spot if tick else None,
                    tick.idx if tick else None,
                    dec.diff_nt,
                    tick.funding_rate if tick else None,
                    tick.funding_usd if tick else None,
                    dec.side,
                    "accepted" if dec.accepted else "rejected",
                    dec.reason,
                    json.dumps(obs.raw, ensure_ascii=False, separators=(",", ":")),
                    now_ms(),
                ),
            )
            return int(cur.lastrowid)

    def record_quote(self, signal_id: int | None, mode: str, qa: QuoteAnalysis) -> int:
        with self.conn:
            cur = self.conn.execute(
                "INSERT INTO quotes(signal_id,mode,is_long,margin,leverage,slippage_pct,ok,"
                "reject_reason,fill_price,est_fee_bp,est_impact_bp,est_round_trip_bp,raw_json,created_ms) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    signal_id,
                    mode,
                    int(qa.is_long),
                    qa.margin,
                    qa.leverage,
                    qa.slippage_pct,
                    int(qa.ok),
                    None if qa.ok else qa.reason,
                    qa.fill_price,
                    qa.entry_fee_bp,
                    qa.entry_impact_bp,
                    qa.est_round_trip_bp,
                    json.dumps(qa.raw, ensure_ascii=False, separators=(",", ":")),
                    now_ms(),
                ),
            )
            return int(cur.lastrowid)

    def is_slot_consumed(self, trading_address: str, mode: str, perp_address: str, slot_id: str) -> bool:
        row = self.conn.execute(
            "SELECT 1 FROM consumed_slots WHERE trading_address=? AND mode=? AND perp_address=? AND slot_id=?",
            (trading_address.lower(), mode, perp_address.lower(), slot_id),
        ).fetchone()
        return row is not None

    def consume_slot(self, trading_address: str, mode: str, perp_address: str, slot_id: str, status: str) -> None:
        with self.conn:
            self.conn.execute(
                "INSERT OR IGNORE INTO consumed_slots(trading_address,mode,perp_address,slot_id,status,created_ms) "
                "VALUES(?,?,?,?,?,?)",
                (trading_address.lower(), mode, perp_address.lower(), slot_id, status, now_ms()),
            )

    def create_intent(
        self,
        *,
        idempotency_key: str,
        action: str,
        mode: str,
        signal_id: int | None,
        position_id: str | None,
        perp_address: str,
        request_payload: dict[str, Any],
        strategy: str | None = None,
        slot_id: str | None = None,
        deadline_ms: int | None = None,
        trading_address: str | None = None,
    ) -> None:
        t = now_ms()
        with self.conn:
            self.conn.execute(
                "INSERT INTO intents(idempotency_key,action,mode,signal_id,position_id,perp_address,"
                "request_json,status,strategy,slot_id,deadline_ms,trading_address,created_ms,updated_ms) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    idempotency_key,
                    action,
                    mode,
                    signal_id,
                    position_id,
                    perp_address.lower(),
                    json.dumps(request_payload, separators=(",", ":")),
                    "created",
                    strategy,
                    slot_id,
                    deadline_ms,
                    trading_address.lower() if trading_address else None,
                    t,
                    t,
                ),
            )

    def update_intent(
        self,
        idempotency_key: str,
        *,
        status: str,
        execution_id: int | None = None,
        user_op_hash: str | None = None,
        tx_hash: str | None = None,
        position_id: str | None = None,
        response: Any = None,
        error: str | None = None,
    ) -> None:
        with self.conn:
            self.conn.execute(
                "UPDATE intents SET status=?, execution_id=COALESCE(?, execution_id), "
                "user_op_hash=COALESCE(?, user_op_hash), tx_hash=COALESCE(?, tx_hash), "
                "position_id=COALESCE(?, position_id), response_json=COALESCE(?, response_json), "
                "error=?, updated_ms=? WHERE idempotency_key=?",
                (
                    status,
                    execution_id,
                    user_op_hash,
                    tx_hash,
                    position_id,
                    json.dumps(response, ensure_ascii=False, separators=(",", ":")) if response is not None else None,
                    error,
                    now_ms(),
                    idempotency_key,
                ),
            )

    def unresolved_intents(self, mode: str) -> list[sqlite3.Row]:
        return list(
            self.conn.execute(
                "SELECT * FROM intents WHERE mode=? AND status IN ('created','submitted','pending','unknown') "
                "ORDER BY created_ms ASC",
                (mode,),
            ).fetchall()
        )

    def get_open_position(self, mode: str) -> sqlite3.Row | None:
        return self.conn.execute(
            "SELECT * FROM positions WHERE mode=? AND status IN ('open','closing','verifying') ORDER BY id DESC LIMIT 1",
            (mode,),
        ).fetchone()

    def get_pending_settlement_positions(self, mode: str) -> list[sqlite3.Row]:
        return list(
            self.conn.execute(
                "SELECT * FROM positions WHERE mode=? AND status='pending_settlement' ORDER BY id ASC",
                (mode,),
            ).fetchall()
        )

    def mark_position_status(self, row_id: int, status: str) -> None:
        with self.conn:
            self.conn.execute("UPDATE positions SET status=? WHERE id=?", (status, row_id))

    def create_position(
        self,
        *,
        mode: str,
        position_id: str | None,
        open_idempotency_key: str,
        signal_id: int | None,
        event_id: str | None,
        is_long: bool,
        margin: float,
        leverage: float,
        perp_delta: float | None,
        entry_price: float | None,
        open_tx_hash: str | None,
        opened_ms: int,
        deadline_ms: int,
        est_fee_usdc: float | None,
        open_raw: Any = None,
        strategy: str | None = None,
        trading_address: str | None = None,
    ) -> int:
        with self.conn:
            cur = self.conn.execute(
                "INSERT INTO positions(mode,position_id,open_idempotency_key,signal_id,event_id,"
                "strategy,trading_address,is_long,margin,leverage,notional,perp_delta,entry_price,"
                "open_tx_hash,opened_ms,deadline_ms,status,settlement_status,est_fee_usdc,open_raw_json) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    mode,
                    position_id,
                    open_idempotency_key,
                    signal_id,
                    event_id,
                    strategy,
                    trading_address.lower() if trading_address else None,
                    int(is_long),
                    margin,
                    leverage,
                    margin * leverage,
                    perp_delta,
                    entry_price,
                    open_tx_hash,
                    opened_ms,
                    deadline_ms,
                    "open",
                    "open",
                    est_fee_usdc,
                    json.dumps(open_raw, ensure_ascii=False, separators=(",", ":")) if open_raw is not None else None,
                ),
            )
            return int(cur.lastrowid)

    def recover_position_atomic(
        self,
        *,
        intent: sqlite3.Row,
        position_id: str,
        is_long: bool,
        margin: float,
        leverage: float,
        perp_delta: float | None,
        entry_price: float | None,
        tx_hash: str | None,
        opened_ms: int,
        deadline_ms: int,
        open_raw: Any,
        trading_address: str,
        perp_address: str,
        execution_id: int | None = None,
        user_op_hash: str | None = None,
    ) -> int:
        """Atomically persist recovered position, intent status, and consumed slot."""
        slot_id = intent["slot_id"]
        strategy = intent["strategy"]
        t = now_ms()
        with self.conn:
            self.conn.execute(
                "UPDATE intents SET status='succeeded', execution_id=COALESCE(?, execution_id), "
                "user_op_hash=COALESCE(?, user_op_hash), tx_hash=COALESCE(?, tx_hash), "
                "position_id=?, updated_ms=? WHERE idempotency_key=?",
                (execution_id, user_op_hash, tx_hash, position_id, t, intent["idempotency_key"]),
            )
            existing = self.conn.execute(
                "SELECT id FROM positions WHERE open_idempotency_key=?",
                (intent["idempotency_key"],),
            ).fetchone()
            if existing:
                row_id = int(existing["id"])
            else:
                cur = self.conn.execute(
                    "INSERT INTO positions(mode,position_id,open_idempotency_key,signal_id,event_id,"
                    "strategy,trading_address,is_long,margin,leverage,notional,perp_delta,entry_price,"
                    "open_tx_hash,opened_ms,deadline_ms,status,settlement_status,est_fee_usdc,open_raw_json) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        intent["mode"],
                        position_id,
                        intent["idempotency_key"],
                        intent["signal_id"],
                        slot_id,
                        strategy,
                        trading_address.lower(),
                        int(is_long),
                        margin,
                        leverage,
                        margin * leverage,
                        perp_delta,
                        entry_price,
                        tx_hash,
                        opened_ms,
                        deadline_ms,
                        "open",
                        "open",
                        None,
                        json.dumps(open_raw, ensure_ascii=False, separators=(",", ":")) if open_raw is not None else None,
                    ),
                )
                row_id = int(cur.lastrowid)
            if slot_id:
                self.conn.execute(
                    "INSERT OR IGNORE INTO consumed_slots(trading_address,mode,perp_address,slot_id,status,created_ms) "
                    "VALUES(?,?,?,?,?,?)",
                    (trading_address.lower(), intent["mode"], perp_address.lower(), slot_id, "recovered", t),
                )
                self.conn.execute(
                    "INSERT OR IGNORE INTO processed_events VALUES(?,?,?,?,?,?)",
                    (slot_id, opened_ms, opened_ms, "accepted", "recovered", t),
                )
            return row_id

    def record_settlement(
        self,
        *,
        settlement_key: str,
        mode: str,
        position_id: str | None,
        execution_id: int | None,
        action: str,
        settled_ms: int,
        realized_pnl_usdc: float | None,
        est_pnl_usdc: float | None = None,
        fee_usdc: float | None = None,
        funding_usdc: float | None = None,
        margin_delta_usdc: float | None = None,
        is_confirmed: bool = True,
        source: str = "exchange",
        raw: Any = None,
    ) -> bool:
        with self.conn:
            before = self.conn.total_changes
            self.conn.execute(
                "INSERT OR IGNORE INTO settlements(settlement_key,mode,position_id,execution_id,action,"
                "settled_ms,realized_pnl_usdc,est_pnl_usdc,fee_usdc,funding_usdc,margin_delta_usdc,"
                "is_confirmed,source,raw_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    settlement_key,
                    mode,
                    position_id,
                    execution_id,
                    action,
                    settled_ms,
                    realized_pnl_usdc,
                    est_pnl_usdc,
                    fee_usdc,
                    funding_usdc,
                    margin_delta_usdc,
                    int(is_confirmed),
                    source,
                    json.dumps(raw, ensure_ascii=False, separators=(",", ":")) if raw is not None else None,
                ),
            )
            return (self.conn.total_changes - before) > 0

    def mark_position_closing(self, row_id: int, close_idempotency_key: str) -> None:
        with self.conn:
            self.conn.execute(
                "UPDATE positions SET status='closing', close_idempotency_key=? WHERE id=?",
                (close_idempotency_key, row_id),
            )

    def mark_position_closed(
        self,
        row_id: int,
        *,
        close_reason: str,
        exit_price: float | None,
        close_tx_hash: str | None,
        realized_pnl_usdc: float | None,
        close_raw: Any = None,
        settled_ms: int | None = None,
        est_pnl_usdc: float | None = None,
        settlement_confirmed: bool = True,
        settlement_key: str | None = None,
        execution_id: int | None = None,
        fee_usdc: float | None = None,
        funding_usdc: float | None = None,
    ) -> None:
        t = now_ms() if settled_ms is None else settled_ms
        pos = self.conn.execute("SELECT mode, position_id FROM positions WHERE id=?", (row_id,)).fetchone()
        new_status = "closed" if settlement_confirmed else "pending_settlement"
        sett_status = "settled" if settlement_confirmed else "pending"
        with self.conn:
            self.conn.execute(
                "UPDATE positions SET status=?, settlement_status=?, close_reason=?, exit_price=?, "
                "close_tx_hash=COALESCE(?, close_tx_hash), closed_ms=?, realized_pnl_usdc=?, "
                "est_pnl_usdc=COALESCE(?, est_pnl_usdc), close_raw_json=COALESCE(?, close_raw_json) WHERE id=?",
                (
                    new_status,
                    sett_status,
                    close_reason,
                    exit_price,
                    close_tx_hash,
                    t,
                    realized_pnl_usdc,
                    est_pnl_usdc,
                    json.dumps(close_raw, ensure_ascii=False, separators=(",", ":")) if close_raw is not None else None,
                    row_id,
                ),
            )
            if pos is not None:
                skey = settlement_key or (f"exec:{execution_id}" if execution_id is not None else f"posrow:{row_id}:close")
                if settlement_confirmed:
                    # Replace any earlier pending settlement row for this position/key if settling now.
                    self.conn.execute(
                        "INSERT INTO settlements(settlement_key,mode,position_id,execution_id,action,"
                        "settled_ms,realized_pnl_usdc,est_pnl_usdc,fee_usdc,funding_usdc,margin_delta_usdc,"
                        "is_confirmed,source,raw_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
                        "ON CONFLICT(settlement_key) DO UPDATE SET "
                        "settled_ms=excluded.settled_ms, realized_pnl_usdc=excluded.realized_pnl_usdc, "
                        "est_pnl_usdc=COALESCE(excluded.est_pnl_usdc, settlements.est_pnl_usdc), "
                        "fee_usdc=COALESCE(excluded.fee_usdc, settlements.fee_usdc), "
                        "funding_usdc=COALESCE(excluded.funding_usdc, settlements.funding_usdc), "
                        "is_confirmed=1, raw_json=COALESCE(excluded.raw_json, settlements.raw_json)",
                        (
                            skey,
                            pos["mode"],
                            pos["position_id"],
                            execution_id,
                            "close",
                            t,
                            realized_pnl_usdc,
                            est_pnl_usdc,
                            fee_usdc,
                            funding_usdc,
                            None,
                            1,
                            "close",
                            json.dumps(close_raw, ensure_ascii=False, separators=(",", ":")) if close_raw is not None else None,
                        ),
                    )
                else:
                    self.conn.execute(
                        "INSERT OR IGNORE INTO settlements(settlement_key,mode,position_id,execution_id,action,"
                        "settled_ms,realized_pnl_usdc,est_pnl_usdc,fee_usdc,funding_usdc,margin_delta_usdc,"
                        "is_confirmed,source,raw_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            skey,
                            pos["mode"],
                            pos["position_id"],
                            execution_id,
                            "close",
                            t,
                            None,
                            est_pnl_usdc,
                            fee_usdc,
                            funding_usdc,
                            None,
                            0,
                            "pending_close",
                            json.dumps(close_raw, ensure_ascii=False, separators=(",", ":")) if close_raw is not None else None,
                        ),
                    )

    def daily_stats(self, mode: str, day_start_ms: int | None = None) -> dict[str, Any]:
        """Return UTC-day risk stats: opened exposure by opened_ms, realized PnL by settled_ms."""
        start = utc_day_start_ms() if day_start_ms is None else day_start_ms
        end = start + 86_400_000
        opened_rows = self.conn.execute(
            "SELECT status, notional, est_fee_usdc FROM positions WHERE mode=? AND opened_ms>=? AND opened_ms<?",
            (mode, start, end),
        ).fetchall()
        settled_rows = self.conn.execute(
            "SELECT realized_pnl_usdc, is_confirmed FROM settlements WHERE mode=? AND settled_ms>=? AND settled_ms<?",
            (mode, start, end),
        ).fetchall()
        confirmed_pnls = [
            r["realized_pnl_usdc"]
            for r in settled_rows
            if r["is_confirmed"] == 1 and r["realized_pnl_usdc"] is not None
        ]
        pending_pos = self.conn.execute(
            "SELECT count(*) AS c FROM positions WHERE mode=? AND status='pending_settlement'",
            (mode,),
        ).fetchone()["c"]
        unconfirmed_sett = self.conn.execute(
            "SELECT count(*) AS c FROM settlements WHERE mode=? AND is_confirmed=0",
            (mode,),
        ).fetchone()["c"]
        return {
            "trades_today": len(opened_rows),
            "closed_today": len(confirmed_pnls),
            "wins": sum(1 for x in confirmed_pnls if x > 0),
            "losses": sum(1 for x in confirmed_pnls if x < 0),
            "opened_notional_usdc": round(sum(r["notional"] or 0.0 for r in opened_rows), 2),
            "realized_pnl_usdc": sum(confirmed_pnls),
            "est_fees_usdc": sum(r["est_fee_usdc"] or 0.0 for r in opened_rows),
            "unconfirmed_settlements": int(pending_pos) + int(unconfirmed_sett),
        }

    def all_time_stats(self, mode: str | None = None) -> dict[str, Any]:
        if mode:
            rows = self.conn.execute(
                "SELECT mode, status, est_fee_usdc FROM positions WHERE mode=?",
                (mode,),
            ).fetchall()
            sett = self.conn.execute(
                "SELECT realized_pnl_usdc, is_confirmed FROM settlements WHERE mode=?",
                (mode,),
            ).fetchall()
        else:
            rows = self.conn.execute("SELECT mode, status, est_fee_usdc FROM positions").fetchall()
            sett = self.conn.execute("SELECT realized_pnl_usdc, is_confirmed FROM settlements").fetchall()
        pnls = [r["realized_pnl_usdc"] for r in sett if r["is_confirmed"] == 1 and r["realized_pnl_usdc"] is not None]
        return {
            "total_positions": len(rows),
            "open_positions": sum(1 for r in rows if r["status"] in ("open", "closing", "verifying")),
            "pending_settlement": sum(1 for r in rows if r["status"] == "pending_settlement"),
            "closed_positions": sum(1 for r in rows if r["status"] == "closed"),
            "wins": sum(1 for x in pnls if x > 0),
            "losses": sum(1 for x in pnls if x < 0),
            "realized_pnl_usdc": sum(pnls),
            "est_fees_usdc": sum(r["est_fee_usdc"] or 0.0 for r in rows),
        }


# ---------------------------------------------------------------------------
# Engine: Check, Quote, Reconcile, Sim & Live Execution
# ---------------------------------------------------------------------------

def format_quote_summary(qa: QuoteAnalysis) -> str:
    side_str = "LONG" if qa.is_long else "SHORT"
    lines = [
        f"Quote [{side_str}] ok={qa.ok} ({qa.reason})",
        f"  margin={qa.margin:.2f} USDC, leverage={qa.leverage:.2f}x, notional={qa.notional:.2f} USDC, slippage={qa.slippage_pct:.2f}%",
        f"  simulation={qa.simulation}, would_revert={qa.would_revert}",
        f"  spot={qa.spot_price}, fill_price={qa.fill_price}, perp_delta={qa.perp_delta}",
        f"  bounds: min_margin={qa.min_margin}, max_margin={qa.max_margin}, max_notional={qa.max_notional}",
        f"  entry_fee={qa.opening_fee_usdc} USDC ({qa.entry_fee_bp} bp), entry_impact={qa.entry_impact_bp} bp",
        f"  est_round_trip_cost={qa.est_round_trip_bp} bp ({qa.est_round_trip_usdc} USDC) [exit cost is estimated; excludes gas/utilization]",
        f"  worst_case_loss_assumption={qa.worst_case_loss_usdc:.4f} USDC",
    ]
    return "\n".join(lines)


class MagnetoTrader:
    def __init__(
        self,
        args: argparse.Namespace,
        api: BotApiClient | None,
        reader: RecorderReader,
        store: TradeStore,
        logger: logging.Logger,
        confirm_fn: Any = None,
    ) -> None:
        self.args = args
        self.api = api
        self.reader = reader
        self.store = store
        self.log = logger
        self.address = args.address.lower()
        self.mode = "live" if args.live else "sim"
        self.confirm_fn = confirm_fn or self._default_confirm
        self.halted_reason: str | None = None
        self.trading_address: str = (store.get_meta("trading_address") or "").lower()
        self.session_trades = 0
        self.startup_ms = now_ms()
        self.last_seen_ms = parse_int(store.get_meta("last_seen_ms")) or self.startup_ms
        self.last_event_ms = parse_int(store.get_meta("last_event_ms"))

    def _default_confirm(self, prompt: str) -> bool:
        if getattr(self.args, "auto", False):
            return True
        if not sys.stdin.isatty():
            self.log.error("Non-interactive terminal without --auto: refusing live order")
            return False
        print("\n" + "=" * 72)
        print(prompt)
        print("=" * 72)
        ans = input("Type 'YES' to submit this LIVE order (anything else cancels): ").strip()
        return ans == "YES"

    # -- Preflight & Read-Only Checks --------------------------------------

    def verify_clock_skew(self) -> int | None:
        if not self.api:
            return None
        t0 = now_ms()
        resp = self.api.get_time()
        t1 = now_ms()
        server_ms = parse_int(resp.get("server_time_ms"))
        if server_ms is None:
            return None
        local_mid = (t0 + t1) // 2
        skew = abs(local_mid - server_ms)
        self.log.info("Clock check: local=%d server=%d skew=%dms", local_mid, server_ms, skew)
        return skew

    def verify_market_and_account(self, require_trade_scope: bool) -> dict[str, Any]:
        if not self.api:
            raise RuntimeError("API client not configured (set PERPCITY_TRADING_KEY or PERPCITY_API_KEY)")

        skew = self.verify_clock_skew()
        if skew is not None and skew > self.args.max_clock_skew_ms:
            raise RuntimeError(f"Clock skew too large: {skew}ms > {self.args.max_clock_skew_ms}ms")

        me = self.api.get_me()
        key_info = me.get("api_key") or {}
        scopes = set(key_info.get("scopes") or [])
        can_trade = bool(me.get("can_trade"))
        trading_addr = me.get("trading_address")
        if trading_addr:
            self.trading_address = str(trading_addr).lower()
            self.store.set_meta("trading_address", self.trading_address)
        approved = me.get("approved_markets")

        self.log.info(
            "Key: name=%s kind=%s scopes=%s can_trade=%s trading_address=%s status=%s",
            key_info.get("name"),
            key_info.get("kind"),
            sorted(scopes),
            can_trade,
            trading_addr,
            me.get("trading_status"),
        )
        if me.get("trading_hint"):
            self.log.warning("Trading hint: %s", me.get("trading_hint"))

        detail = self.api.get_market(self.address)
        market = detail.get("market") or {}
        live = detail.get("live") or {}
        if (market.get("perp_address") or "").lower() != self.address:
            raise RuntimeError(f"Market address mismatch: {market.get('perp_address')} != {self.address}")
        if (market.get("ticker") or "").upper() != TICKER:
            raise RuntimeError(f"Market ticker mismatch: {market.get('ticker')} != {TICKER}")

        self.log.info(
            "Market verified: %s (%s) spot=%s index=%s fair=%s funding_rate=%s funding_usd=%s",
            market.get("ticker"),
            self.address,
            live.get("spot_price") or live.get("mark_price"),
            live.get("index_price"),
            live.get("fair_mark_price"),
            live.get("funding_rate_per_day"),
            live.get("funding_per_day_usd"),
        )

        if approved is not None:
            approved_addrs = {(m.get("perp_address") or "").lower() for m in approved}
            if self.address not in approved_addrs:
                msg = f"Market {self.address} ({TICKER}) is not in key's approved_markets"
                if require_trade_scope:
                    raise RuntimeError(msg)
                self.log.warning(msg)

        if require_trade_scope:
            if "trade" not in scopes or not can_trade or not trading_addr:
                raise RuntimeError(
                    "Trading key lacks 'trade' scope or trading binding. "
                    "Pair a trading key with `npx -y @strobelabs/perpcity-cli login` and set PERPCITY_TRADING_KEY."
                )

        positions: list[dict[str, Any]] = []
        executions: list[dict[str, Any]] = []
        if trading_addr:
            try:
                pos_resp = self.api.get_positions(perp_address=self.address, is_open=True)
                positions = pos_resp.get("items") or []
                self.log.info("Open MAGNETO positions on exchange: %d", len(positions))
            except ApiError as exc:
                self.log.warning("Could not query /me/positions: %s", exc)
        if "trade" in scopes:
            try:
                exec_resp = self.api.get_executions(limit=10)
                executions = exec_resp.get("items") or []
                self.log.info("Recent executions: %d", len(executions))
            except ApiError as exc:
                self.log.warning("Could not query /trade/executions: %s", exc)

        return {
            "me": me,
            "market": market,
            "live": live,
            "positions": positions,
            "executions": executions,
        }

    def run_check(self) -> int:
        db_info = self.reader.health()
        if not db_info["exists"]:
            self.log.warning("Recorder DB not found at %s", db_info["path"])
        else:
            now_t = now_ms()
            last_ok = db_info["last_ok_poll"]
            last_obs = db_info["last_obs"]
            last_tick = db_info["last_tick"]
            self.log.info("Recorder DB: %s", db_info["path"])
            if last_ok:
                self.log.info(
                    "  NOAA last OK poll: %s (age %.1fs, n=%s, added=%s)",
                    utc_iso(last_ok[1]),
                    (now_t - last_ok[1]) / 1000,
                    last_ok[2],
                    last_ok[3],
                )
            if last_obs:
                self.log.info(
                    "  NOAA latest obs: id=%s value=%s seen=%s (age %.1fs) obs_lag=%.1fs",
                    last_obs[0],
                    last_obs[3],
                    utc_iso(last_obs[2]),
                    (now_t - last_obs[2]) / 1000,
                    (last_obs[2] - last_obs[1]) / 1000,
                )
            if last_tick:
                self.log.info(
                    "  Latest tick: %s (age %.1fs) spot=%s idx=%s rate=%s usd=%s",
                    utc_iso(last_tick[0]),
                    (now_t - last_tick[0]) / 1000,
                    last_tick[1],
                    last_tick[2],
                    last_tick[3],
                    last_tick[4],
                )

        if self.api:
            try:
                info = self.verify_market_and_account(require_trade_scope=False)
                for p in info["positions"]:
                    self.log.warning(
                        "  OPEN POSITION id=%s is_long=%s margin=%s perp_delta=%s unrealized_pnl=%s",
                        p.get("id"),
                        p.get("is_long"),
                        p.get("margin"),
                        p.get("perp_delta"),
                        p.get("unrealized_pnl"),
                    )
                for ex in info["executions"][:5]:
                    self.log.info(
                        "  EXEC id=%s action=%s status=%s pos_id=%s tx=%s key=%s",
                        ex.get("id"),
                        ex.get("action"),
                        ex.get("status"),
                        ex.get("position_id"),
                        ex.get("tx_hash"),
                        ex.get("idempotency_key"),
                    )
            except (ApiError, RuntimeError) as exc:
                self.log.error("API check failed: %s", exc)
                return 1
        else:
            self.log.warning("No PERPCITY_TRADING_KEY or PERPCITY_API_KEY set; skipped API check.")

        stats = self.store.all_time_stats()
        self.log.info("Local store stats (%s): %s", self.store.db_path, stats)
        return 0

    def run_quote_only(self) -> int:
        info = self.verify_market_and_account(require_trade_scope=True)
        live = info["live"]
        spot = parse_float(live.get("spot_price") or live.get("mark_price"))
        sides = [True, False] if self.args.side == "both" else [self.args.side == "long"]
        exit_code = 0
        for is_long in sides:
            assert self.api is not None
            try:
                raw = self.api.quote_open(
                    self.address,
                    is_long,
                    self.args.margin,
                    self.args.leverage,
                    self.args.slippage_pct,
                )
                qa = analyze_quote(
                    raw,
                    is_long=is_long,
                    margin=self.args.margin,
                    leverage=self.args.leverage,
                    slippage_pct=self.args.slippage_pct,
                    spot_price=spot,
                    max_cost_bp=self.args.max_cost_bp,
                    max_loss_usdc=self.args.max_loss_usdc,
                )
                self.store.record_quote(None, "quote_only", qa)
                self.log.info("\n%s", format_quote_summary(qa))
                self.log.info("Raw quote JSON: %s", json.dumps(raw, ensure_ascii=False))
                if not qa.ok:
                    exit_code = 2
            except ApiError as exc:
                self.log.error("Quote failed (%s): %s", "LONG" if is_long else "SHORT", exc)
                exit_code = 1
        return exit_code

    # -- Reconciliation & Recovery (Live) ----------------------------------

    def _account_key(self) -> str:
        return self.trading_address or "default"

    def _position_matches_account(self, pos_obj: dict[str, Any], pid: str | None = None) -> bool:
        if pid is not None and str(pos_obj.get("id")) != str(pid):
            return False
        p_addr = (pos_obj.get("perp_address") or "").lower()
        if p_addr and p_addr != self.address:
            return False
        holder = (pos_obj.get("holder") or "").lower()
        if self.trading_address and holder and holder != self.trading_address:
            return False
        return True

    @staticmethod
    def _has_explicit_close_evidence(pos_obj: dict[str, Any] | None) -> bool:
        if not isinstance(pos_obj, dict):
            return False
        return bool(
            pos_obj.get("is_closed") is True
            or pos_obj.get("was_liquidated") is True
            or pos_obj.get("close_timestamp") is not None
        )

    @staticmethod
    def _extract_settlement(
        closed_pos: dict[str, Any] | None, ex: dict[str, Any] | None
    ) -> dict[str, Any]:
        """Distinguish confirmed settlement PnL from estimated PnL without double-counting fees."""
        confirmed_pnl: float | None = None
        fee_usdc: float | None = None
        funding_usdc: float | None = None
        est_pnl: float | None = None
        settled_ms: int | None = None

        for src in (ex, closed_pos):
            if not isinstance(src, dict):
                continue
            if confirmed_pnl is None:
                confirmed_pnl = _pick_float(src, "realized_pnl", "settled_pnl", "net_pnl", "realized_pnl_usdc")
                if confirmed_pnl is None and isinstance(src.get("settlement"), dict):
                    confirmed_pnl = _pick_float(src["settlement"], "realized_pnl", "net_pnl", "settled_pnl")
            if fee_usdc is None:
                fee_usdc = _pick_float(src, "fee_usdc", "fee_usd", "total_fee", "fee")
            if funding_usdc is None:
                funding_usdc = _pick_float(src, "funding_pnl", "funding_usdc", "cumulative_funding", "funding")

        if isinstance(closed_pos, dict):
            eff = parse_float(closed_pos.get("effective_margin"))
            m = parse_float(closed_pos.get("margin"))
            if eff is not None and m is not None:
                est_pnl = eff - m
            elif parse_float(closed_pos.get("unrealized_pnl")) is not None:
                est_pnl = parse_float(closed_pos.get("unrealized_pnl"))
            ct = parse_int(closed_pos.get("close_timestamp"))
            if ct is not None and ct > 0:
                settled_ms = ct * 1000 if ct < 10**12 else ct

        if settled_ms is None and isinstance(ex, dict) and isinstance(ex.get("updated_at"), str):
            try:
                dt = datetime.fromisoformat(ex["updated_at"].replace("Z", "+00:00"))
                settled_ms = int(dt.timestamp() * 1000)
            except ValueError:
                settled_ms = None

        return {
            "confirmed": confirmed_pnl is not None,
            "realized_pnl_usdc": confirmed_pnl,
            "est_pnl_usdc": est_pnl,
            "fee_usdc": fee_usdc,
            "funding_usdc": funding_usdc,
            "settled_ms": settled_ms or now_ms(),
        }

    def _recover_open_position(
        self,
        intent: sqlite3.Row,
        ex: dict[str, Any] | None,
        exch_pos: dict[str, Any] | None,
    ) -> bool:
        """Shared atomic recovery path preserving original strategy, slot_id, and deadline_ms."""
        req = json.loads(intent["request_json"])
        pid = None
        if ex and ex.get("position_id") is not None:
            pid = str(ex["position_id"])
        elif exch_pos and exch_pos.get("id") is not None:
            pid = str(exch_pos["id"])
        elif intent["position_id"] is not None:
            pid = str(intent["position_id"])
        if not pid:
            self.halted_reason = f"recover_missing_position_id:{intent['idempotency_key']}"
            self.log.error("HALT: Cannot recover intent %s without verified position_id", intent["idempotency_key"])
            return False

        strategy = intent["strategy"]
        deadline_ms = parse_int(intent["deadline_ms"])
        if not strategy or deadline_ms is None:
            self.halted_reason = f"legacy_intent_needs_manual_review:{intent['idempotency_key']}"
            self.log.error(
                "HALT: Legacy intent %s lacks strategy or deadline_ms; refusing to guess hold duration. Review manually.",
                intent["idempotency_key"],
            )
            return False

        opened = intent["created_ms"]
        if exch_pos and exch_pos.get("open_timestamp"):
            ts = parse_int(exch_pos.get("open_timestamp"))
            if ts:
                opened = ts * 1000 if ts < 10**12 else ts

        acct = intent["trading_address"] or self._account_key()
        self.store.recover_position_atomic(
            intent=intent,
            position_id=pid,
            is_long=bool(exch_pos.get("is_long")) if exch_pos and exch_pos.get("is_long") is not None else bool(req["is_long"]),
            margin=(parse_float(exch_pos.get("margin")) if exch_pos else None) or float(req["margin"]),
            leverage=float(req["leverage"]),
            perp_delta=parse_float(exch_pos.get("perp_delta")) if exch_pos else None,
            entry_price=decode_x96_price(exch_pos.get("avg_entry_amm_price_x96")) if exch_pos else None,
            tx_hash=(ex.get("tx_hash") if ex else None) or intent["tx_hash"],
            opened_ms=opened,
            deadline_ms=deadline_ms,
            open_raw={"execution": ex, "position": exch_pos},
            trading_address=acct,
            perp_address=self.address,
            execution_id=parse_int(ex.get("id")) if ex else parse_int(intent["execution_id"]),
            user_op_hash=ex.get("user_op_hash") if ex else intent["user_op_hash"],
        )
        self.session_trades = max(self.session_trades, 1)
        self.log.warning(
            "Recovered open position id=%s strategy=%s slot=%s deadline=%s",
            pid,
            strategy,
            intent["slot_id"],
            utc_iso(deadline_ms),
        )
        return True

    def reconcile_live(self) -> bool:
        """Reconcile local intents, positions, and pending settlements against exchange.

        Returns True only when safe to open a new trade.
        """
        if not self.api:
            self.halted_reason = "missing_api_client"
            return False

        # 0. Fetch full open positions page(s) first (fail closed on query error or incomplete pagination).
        try:
            exch_positions, open_complete = self.api.get_all_positions(perp_address=self.address, is_open=True)
        except ApiError as exc:
            self.log.warning("Reconcile failed to query open positions: %s (preserving local state)", exc)
            return False

        # 1. Reconcile any unresolved local intents using execution records only (strict linkage).
        unresolved = self.store.unresolved_intents("live")
        executions_cache: list[dict[str, Any]] | None = None
        for intent in unresolved:
            ikey = intent["idempotency_key"]
            ex: dict[str, Any] | None = None
            if intent["execution_id"] is not None:
                try:
                    ex = self.api.get_execution(int(intent["execution_id"]))
                except ApiError as exc:
                    self.log.warning("Failed to fetch execution %s: %s", intent["execution_id"], exc)
            if ex is None:
                try:
                    if executions_cache is None:
                        executions_cache = (self.api.get_executions(limit=50).get("items")) or []
                    ex = next((e for e in executions_cache if e.get("idempotency_key") == ikey), None)
                except ApiError as exc:
                    self.log.warning("Failed to list executions for %s: %s", ikey, exc)
                    return False

            if ex is not None:
                st = ex.get("status", "unknown")
                ex_pid = str(ex["position_id"]) if ex.get("position_id") is not None else None
                self.store.update_intent(
                    ikey,
                    status=st,
                    execution_id=parse_int(ex.get("id")),
                    user_op_hash=ex.get("user_op_hash"),
                    tx_hash=ex.get("tx_hash"),
                    position_id=ex_pid,
                    response=ex,
                    error=ex.get("error"),
                )
                if intent["action"] == "open_taker" and st == "succeeded":
                    matched_pos = next(
                        (p for p in exch_positions if ex_pid and self._position_matches_account(p, ex_pid)),
                        None,
                    )
                    if self.store.get_open_position("live") is None:
                        self._recover_open_position(intent, ex, matched_pos)
                elif intent["action"] == "close" and st == "succeeded":
                    pos = self.store.get_open_position("live")
                    if pos and (pos["close_idempotency_key"] == ikey or str(pos["position_id"]) == str(intent["position_id"])):
                        self._finalize_closed_live_position(pos, ex, close_reason="reconciled_close")
                elif st in ("pending", "unknown"):
                    self.log.warning("Intent %s still %s on exchange; blocking new opens", ikey, st)
                    return False
            else:
                if intent["status"] == "created":
                    self.store.update_intent(ikey, status="failed", error="never_sent_before_restart")
                elif intent["action"] == "open_taker" and intent["position_id"]:
                    # Strict recovery by already-known position_id + account + contract only.
                    matched_pos = next(
                        (p for p in exch_positions if self._position_matches_account(p, str(intent["position_id"]))),
                        None,
                    )
                    if matched_pos is not None and self.store.get_open_position("live") is None:
                        self._recover_open_position(intent, None, matched_pos)
                else:
                    self.log.warning(
                        "Intent %s (%s) not yet visible in /trade/executions; refusing loose claim and blocking new opens",
                        ikey,
                        intent["status"],
                    )

        # 2. Reconcile any pending_settlement positions against full closed history.
        for ppos in self.store.get_pending_settlement_positions("live"):
            self._finalize_closed_live_position(ppos, None, close_reason=ppos["close_reason"] or "reconciled_settlement")

        # 3. Check open positions on exchange vs local state.
        local_pos = self.store.get_open_position("live")
        if not open_complete:
            if local_pos is not None and local_pos["status"] != "verifying":
                self.store.mark_position_status(local_pos["id"], "verifying")
            self.log.warning("Open positions pagination incomplete; preserving state and blocking new opens")
            return False

        if local_pos is None and exch_positions:
            # Never auto-claim an untracked/manual position merely because direction matches!
            ids = [str(p.get("id")) for p in exch_positions]
            self.halted_reason = f"unknown_open_positions:{','.join(ids)}"
            self.log.error(
                "HALT: Found %d untracked/manual open MAGNETO position(s): %s. "
                "Will NOT auto-claim or auto-close. Refusing new opens.",
                len(exch_positions),
                ids,
            )
            return False

        if local_pos is not None:
            pid = local_pos["position_id"]
            match = next((p for p in exch_positions if self._position_matches_account(p, pid)), None)
            if match is not None:
                if local_pos["status"] == "verifying":
                    self.store.mark_position_status(local_pos["id"], "open")
                    self.log.info("Position %s confirmed still open on exchange; restored to open state", pid)
                return False

            # Not found in open list: check FULL paginated closed history for explicit closure evidence!
            try:
                closed_items, closed_complete = self.api.get_all_positions(perp_address=self.address, is_open=False)
            except ApiError as exc:
                self.store.mark_position_status(local_pos["id"], "verifying")
                self.log.warning("Failed to query closed history for pos %s: %s (retaining management)", pid, exc)
                return False

            closed_match = next(
                (p for p in closed_items if self._position_matches_account(p, pid) and self._has_explicit_close_evidence(p)),
                None,
            )
            if closed_match is None:
                # Indexer lag or empty response: DO NOT mark closed! Keep management & deadline intact!
                if local_pos["status"] != "verifying":
                    self.store.mark_position_status(local_pos["id"], "verifying")
                self.log.warning(
                    "Position %s missing from open & closed pages (closed_complete=%s); "
                    "entering verifying state and blocking new opens",
                    pid,
                    closed_complete,
                )
                return False

            reason = "liquidated" if closed_match.get("was_liquidated") else "closed_on_exchange"
            self._finalize_closed_live_position(local_pos, None, close_reason=reason, closed_pos=closed_match)
            # Only allow new opens if settlement is confirmed and no other blockers exist.
            return self.store.get_open_position("live") is None and not self.store.get_pending_settlement_positions("live")

        if self.store.unresolved_intents("live") or self.store.get_pending_settlement_positions("live"):
            self.log.warning("Unresolved intents or pending settlements remain; blocking new opens")
            return False

        return self.halted_reason is None

    def _finalize_closed_live_position(
        self,
        pos: sqlite3.Row,
        ex: dict[str, Any] | None,
        close_reason: str,
        closed_pos: dict[str, Any] | None = None,
    ) -> None:
        assert self.api is not None
        pid = pos["position_id"]
        if closed_pos is None:
            try:
                exch_open, open_complete = self.api.get_all_positions(perp_address=self.address, is_open=True)
            except ApiError as exc:
                self.store.mark_position_status(pos["id"], "verifying")
                self.log.warning("Could not verify open positions after close for %s: %s", pid, exc)
                return
            if any(self._position_matches_account(p, pid) for p in exch_open):
                self.log.error("Position %s still appears open after close execution!", pid)
                return
            if not open_complete:
                self.store.mark_position_status(pos["id"], "verifying")
                return
            try:
                closed_items, _ = self.api.get_all_positions(perp_address=self.address, is_open=False)
            except ApiError as exc:
                self.store.mark_position_status(pos["id"], "verifying")
                self.log.warning("Could not fetch closed history for %s: %s", pid, exc)
                return
            closed_pos = next(
                (p for p in closed_items if self._position_matches_account(p, pid) and self._has_explicit_close_evidence(p)),
                None,
            )

        if closed_pos is None:
            # Even if close execution returned succeeded, without closed-position evidence keep verifying!
            self.store.mark_position_status(pos["id"], "verifying")
            self.log.warning("Close for pos %s not yet reflected in closed history; staying in verifying state", pid)
            return

        if closed_pos.get("was_liquidated"):
            close_reason = "liquidated"

        sett = self._extract_settlement(closed_pos, ex)
        exit_price = parse_float(closed_pos.get("spot_price"))
        exec_id = parse_int(ex.get("id")) if isinstance(ex, dict) else None
        skey = f"pos:{pid}:close"

        self.store.mark_position_closed(
            pos["id"],
            close_reason=close_reason,
            exit_price=exit_price,
            close_tx_hash=ex.get("tx_hash") if isinstance(ex, dict) else None,
            realized_pnl_usdc=sett["realized_pnl_usdc"],
            est_pnl_usdc=sett["est_pnl_usdc"],
            settled_ms=sett["settled_ms"],
            settlement_confirmed=sett["confirmed"],
            settlement_key=skey,
            execution_id=exec_id,
            fee_usdc=sett["fee_usdc"],
            funding_usdc=sett["funding_usdc"],
            close_raw={"execution": ex, "position": closed_pos},
        )
        if sett["confirmed"]:
            self.log.info(
                "CLOSED LIVE position id=%s reason=%s tx=%s exit_price=%s realized_pnl=%s (est=%s)",
                pid,
                close_reason,
                ex.get("tx_hash") if isinstance(ex, dict) else None,
                exit_price,
                sett["realized_pnl_usdc"],
                sett["est_pnl_usdc"],
            )
        else:
            self.log.warning(
                "PENDING SETTLEMENT position id=%s reason=%s (closed confirmed, realized_pnl missing; est=%s). Blocking new opens until settled.",
                pid,
                close_reason,
                sett["est_pnl_usdc"],
            )

    # -- Open & Close Execution --------------------------------------------

    def _pre_open_fresh_check(self, obs: NoaaObs, side: int) -> tuple[bool, str, float | None]:
        """Re-check latest market state right before quoting/opening."""
        if self.mode == "live":
            assert self.api is not None
            detail = self.api.get_market(self.address)
            market = detail.get("market") or {}
            live = detail.get("live") or {}
            if (market.get("ticker") or "").upper() != TICKER:
                return False, "ticker_mismatch_pre_open", None
            spot = parse_float(live.get("spot_price") or live.get("mark_price"))
            idx = parse_float(live.get("index_price"))
            rate = parse_float(live.get("funding_rate_per_day"))
        else:
            tick = self.reader.latest_tick()
            if not tick:
                return False, "missing_latest_tick", None
            spot, idx, rate = tick.spot, tick.idx, tick.funding_rate

        if spot is None or idx is None or rate is None or spot <= 0 or idx <= 0:
            return False, "incomplete_live_market", spot
        diff = obs.value - idx
        if (side == 1 and diff < self.args.threshold) or (side == -1 and diff > -self.args.threshold):
            return False, f"signal_priced_in_or_reversed:diff={diff:.4f}", spot
        basis_ok = (spot < idx) if side == 1 else (spot > idx)
        if not basis_ok:
            return False, "basis_lost_pre_open", spot
        funding_ok = (rate < 0) if side == 1 else (rate > 0)
        if not funding_ok:
            return False, "funding_lost_pre_open", spot
        return True, "ok", spot

    def _open_sim(self, signal_id: int, obs: NoaaObs, tick: MarketTick, side: int) -> None:
        is_long = side == 1
        notional = self.args.margin * self.args.leverage
        # Use real quote if API client with trading scope is explicitly requested, else simulate from spot + fee/impact.
        fee_bp = self.args.sim_fee_bp
        impact_bp = self.args.sim_impact_bp
        fill_price = tick.spot * (1.0 + side * impact_bp / 1e4)
        est_rt_bp = 2.0 * fee_bp + 2.0 * impact_bp
        qa = QuoteAnalysis(
            ok=est_rt_bp <= self.args.max_cost_bp,
            reason="ok" if est_rt_bp <= self.args.max_cost_bp else f"cost_too_high:{est_rt_bp:.2f}bp",
            is_long=is_long,
            margin=self.args.margin,
            leverage=self.args.leverage,
            notional=notional,
            slippage_pct=self.args.slippage_pct,
            simulation="sim",
            would_revert=None,
            fill_price=fill_price,
            spot_price=tick.spot,
            perp_delta=(notional / fill_price) * side,
            min_margin=5.0,
            max_margin=None,
            max_notional=None,
            opening_fee_usdc=notional * fee_bp / 1e4,
            entry_fee_bp=fee_bp,
            entry_impact_bp=impact_bp,
            est_round_trip_bp=est_rt_bp,
            est_round_trip_usdc=notional * est_rt_bp / 1e4,
            worst_case_loss_usdc=min(self.args.margin, self.args.max_loss_usdc + notional * est_rt_bp / 1e4),
            raw={"sim": True, "spot": tick.spot, "fee_bp": fee_bp, "impact_bp": impact_bp},
        )
        self.store.record_quote(signal_id, "sim", qa)
        if not qa.ok:
            self.log.info("SIM rejected quote: %s", qa.reason)
            return

        ikey = f"sim-open-{obs.seen_ms}-{uuid.uuid4().hex[:8]}"
        self.store.create_intent(
            idempotency_key=ikey,
            action="open_taker",
            mode="sim",
            signal_id=signal_id,
            position_id=None,
            perp_address=self.address,
            request_payload={"is_long": is_long, "margin": self.args.margin, "leverage": self.args.leverage},
        )
        sim_pid = f"sim-{signal_id}"
        self.store.update_intent(ikey, status="succeeded", position_id=sim_pid)
        opened_t = now_ms()
        deadline = obs.seen_ms + self.args.hold_sec * 1000
        if deadline <= opened_t:
            deadline = opened_t + self.args.hold_sec * 1000
        self.store.create_position(
            mode="sim",
            position_id=sim_pid,
            open_idempotency_key=ikey,
            signal_id=signal_id,
            event_id=obs.event_id,
            is_long=is_long,
            margin=self.args.margin,
            leverage=self.args.leverage,
            perp_delta=qa.perp_delta,
            entry_price=fill_price,
            open_tx_hash=None,
            opened_ms=opened_t,
            deadline_ms=deadline,
            est_fee_usdc=(qa.opening_fee_usdc or 0.0) * 2.0,
            open_raw={"obs": obs.event_id, "tick_spot": tick.spot, "tick_idx": tick.idx},
        )
        self.session_trades += 1
        self.log.info(
            "SIM OPEN %s pos=%s fill=%.6f margin=%.2f lev=%.2fx deadline=%s",
            "LONG" if is_long else "SHORT",
            sim_pid,
            fill_price,
            self.args.margin,
            self.args.leverage,
            utc_iso(deadline),
        )

    def _effective_margin_for_daily_budget(self, base_margin: float) -> float | None:
        day = self.store.daily_stats(self.mode)
        opened = day["opened_notional_usdc"]
        if opened >= self.args.daily_target_notional:
            return None
        rem_notional = self.args.daily_max_notional - opened
        if rem_notional <= 0:
            return None
        eff_m = min(base_margin, round(rem_notional / self.args.leverage, 2))
        return eff_m if eff_m >= 5.1 else None

    def _fit_open_quote(self, is_long: bool, spot: float | None, start_margin: float | None = None) -> tuple[QuoteAnalysis | None, float]:
        """Quote open with automatic size shrinking and exit-direction liquidity verification.

        Ensures we never open a size larger than current entry OR exit liquidity can absorb.
        Returns (QuoteAnalysis or None, effective_margin).
        """
        assert self.api is not None
        margin = self.args.margin if start_margin is None else start_margin
        lev = self.args.leverage

        for _attempt in range(3):
            try:
                raw_quote = self.api.quote_open(self.address, is_long, margin, lev, self.args.slippage_pct)
            except ApiError as exc:
                self.log.warning("LIVE quote API error: %s", exc)
                return None, margin

            qa = analyze_quote(
                raw_quote,
                is_long=is_long,
                margin=margin,
                leverage=lev,
                slippage_pct=self.args.slippage_pct,
                spot_price=spot,
                max_cost_bp=self.args.max_cost_bp,
                max_loss_usdc=self.args.max_loss_usdc,
            )

            min_m = max((qa.min_margin or 5.05) + 0.05, 5.1)
            # 1. If entry quote rejected due to liquidity/impact/max size, try shrinking margin.
            if not qa.ok:
                cap_m = qa.max_margin
                if cap_m is None and qa.max_notional is not None and lev > 0:
                    cap_m = qa.max_notional / lev
                if cap_m is not None and cap_m * 0.7 >= min_m and margin > cap_m * 0.7:
                    new_m = round(cap_m * 0.7, 2)
                    self.log.info(
                        "LIVE open auto-shrink: margin %.2f -> %.2f USDC (reason=%s, max_margin=%.2f)",
                        margin,
                        new_m,
                        qa.reason,
                        cap_m,
                    )
                    margin = new_m
                    continue
                return qa, margin

            # 2. Verify exit-direction liquidity BEFORE opening so we don't get trapped!
            ref_spot = spot or qa.spot_price or qa.fill_price or 0.0
            if ref_spot > 0:
                exit_ok, exit_reason, exit_imp, exit_max_notional = self._probe_exit_liquidity(
                    is_long, margin * lev, ref_spot
                )
                if not exit_ok:
                    if exit_max_notional is not None and lev > 0:
                        exit_cap_m = round((exit_max_notional * 0.7) / lev, 2)
                        if exit_cap_m >= min_m and margin > exit_cap_m:
                            self.log.info(
                                "LIVE open auto-shrink for exit liquidity: margin %.2f -> %.2f USDC (%s, exit_max_notional=%.2f)",
                                margin,
                                exit_cap_m,
                                exit_reason,
                                exit_max_notional,
                            )
                            margin = exit_cap_m
                            continue
                    qa.ok = False
                    qa.reason = f"exit_liquidity_blocked:{exit_reason}"
                    self.log.warning(
                        "LIVE open rejected: exit liquidity check failed (%s, exit_impact=%s bp, exit_max_notional=%s)",
                        exit_reason,
                        f"{exit_imp:.2f}" if exit_imp is not None else "n/a",
                        f"{exit_max_notional:.2f}" if exit_max_notional is not None else "n/a",
                    )
                    return qa, margin

            return qa, margin

        return None, margin

    def _open_live(self, signal_id: int, obs: NoaaObs, side: int) -> None:
        assert self.api is not None
        is_long = side == 1
        ok_fresh, fresh_reason, spot = self._pre_open_fresh_check(obs, side)
        if not ok_fresh:
            self.log.info("LIVE pre-open check rejected: %s", fresh_reason)
            return

        # Quote loop (re-quotes if confirmation takes longer than quote_ttl_ms).
        budget_margin = self._effective_margin_for_daily_budget(self.args.margin)
        if budget_margin is None:
            self.log.info("LIVE skipped open: daily exposure budget reached")
            return
        eff_margin = budget_margin
        while True:
            quote_t = now_ms()
            qa, eff_margin = self._fit_open_quote(is_long, spot, start_margin=budget_margin)
            if qa is None:
                return
            self.store.record_quote(signal_id, "live", qa)
            self.log.info("\n%s", format_quote_summary(qa))
            if not qa.ok:
                self.log.warning("LIVE quote rejected: %s", qa.reason)
                return

            deadline = obs.seen_ms + self.args.hold_sec * 1000
            prompt = (
                f"LIVE ORDER CONFIRMATION ({TICKER} {self.address})\n"
                f"Signal: event_id={obs.event_id} NOAA={obs.value:.4f} seen={utc_iso(obs.seen_ms)}\n"
                f"{format_quote_summary(qa)}\n"
                f"Auto-exit plan: close at {utc_iso(deadline)} ({self.args.hold_sec}s hold) "
                f"or if unrealized loss >= {self.args.max_loss_usdc:.2f} USDC."
            )
            if not self.confirm_fn(prompt):
                self.log.info("LIVE order cancelled by user.")
                return

            if (now_ms() - quote_t) > self.args.quote_ttl_ms:
                self.log.warning("Confirmation expired (>%dms); re-checking and re-quoting...", self.args.quote_ttl_ms)
                ok_fresh, fresh_reason, spot = self._pre_open_fresh_check(obs, side)
                if not ok_fresh:
                    self.log.info("LIVE re-check rejected after expired confirmation: %s", fresh_reason)
                    return
                continue
            break

        # Final single-position guard before persisting intent.
        if not self.reconcile_live():
            self.log.error("LIVE aborted before send: reconciliation blocked new open")
            return
        # P1-3: Re-verify quote TTL, signal freshness, and budget right before sending.
        if (now_ms() - quote_t) > self.args.quote_ttl_ms:
            self.log.warning("LIVE aborted before send: quote expired after reconcile")
            return
        if (now_ms() - obs.seen_ms) > self.args.max_lag_ms:
            self.log.warning("LIVE aborted before send: signal became stale")
            return
        if self._effective_margin_for_daily_budget(eff_margin) is None:
            self.log.warning("LIVE aborted before send: daily budget/loss limit reached")
            return

        opened_est = now_ms()
        planned_deadline = max(obs.seen_ms + self.args.hold_sec * 1000, opened_est + 5000)
        ikey = f"mag-open-{signal_id}-{uuid.uuid4().hex[:12]}"
        req_payload = {
            "perp_address": self.address,
            "is_long": is_long,
            "margin": eff_margin,
            "leverage": self.args.leverage,
            "slippage_pct": self.args.slippage_pct,
        }
        # Persist intent BEFORE sending HTTP request!
        self.store.create_intent(
            idempotency_key=ikey,
            action="open_taker",
            mode="live",
            signal_id=signal_id,
            position_id=None,
            perp_address=self.address,
            request_payload=req_payload,
            strategy="noaa",
            slot_id=obs.event_id,
            deadline_ms=planned_deadline,
            trading_address=self._account_key(),
        )
        self.store.update_intent(ikey, status="submitted")

        try:
            ex = self.api.open_position(
                self.address,
                is_long,
                eff_margin,
                self.args.leverage,
                self.args.slippage_pct,
                ikey,
            )
        except ApiError as exc:
            if is_uncertain_order_error(exc):
                # Uncertain 5xx / timeout / truncated JSON: NEVER resend with a new key!
                self.store.update_intent(ikey, status="unknown", error=str(exc))
                self.log.error(
                    "LIVE open outcome UNKNOWN (%s) for key=%s. Reconciling before any further action.",
                    exc,
                    ikey,
                )
                self.reconcile_live()
                return
            self.store.update_intent(ikey, status="failed", error=str(exc), response=exc.body)
            self.log.error("LIVE open refused/failed (%s): %s", ikey, exc)
            return

        st = ex.get("status", "unknown")
        pid = str(ex["position_id"]) if ex.get("position_id") is not None else None
        self.store.update_intent(
            ikey,
            status=st,
            execution_id=parse_int(ex.get("id")),
            user_op_hash=ex.get("user_op_hash"),
            tx_hash=ex.get("tx_hash"),
            position_id=pid,
            response=ex,
            error=ex.get("error"),
        )
        if st != "succeeded":
            self.log.error("LIVE open execution status=%s (id=%s, err=%s)", st, ex.get("id"), ex.get("error"))
            if st in ("pending", "unknown"):
                self.reconcile_live()
            return

        # Verify actual on-chain position details before entering holding state.
        exch_pos = None
        for _ in range(3):
            items = (self.api.get_positions(perp_address=self.address, is_open=True).get("items")) or []
            if pid:
                exch_pos = next((p for p in items if str(p.get("id")) == pid), None)
            elif len(items) == 1:
                exch_pos = items[0]
                pid = str(exch_pos.get("id"))
            if exch_pos:
                break
            time.sleep(1.0)

        entry_price = (
            decode_x96_price(exch_pos.get("avg_entry_amm_price_x96")) if exch_pos else None
        ) or qa.fill_price
        perp_delta = (parse_float(exch_pos.get("perp_delta")) if exch_pos else None) or qa.perp_delta
        opened_t = now_ms()
        deadline = max(obs.seen_ms + self.args.hold_sec * 1000, opened_t + 5000)

        self.store.create_position(
            mode="live",
            position_id=pid,
            open_idempotency_key=ikey,
            signal_id=signal_id,
            event_id=obs.event_id,
            is_long=is_long,
            margin=eff_margin,
            leverage=self.args.leverage,
            perp_delta=perp_delta,
            entry_price=entry_price,
            open_tx_hash=ex.get("tx_hash"),
            opened_ms=opened_t,
            deadline_ms=deadline,
            est_fee_usdc=(qa.opening_fee_usdc or 0.0) * 2.0,
            open_raw={"execution": ex, "position": exch_pos},
        )
        self.session_trades += 1
        self.log.info(
            "LIVE OPENED %s pos_id=%s tx=%s entry=%s delta=%s deadline=%s",
            "LONG" if is_long else "SHORT",
            pid,
            ex.get("tx_hash"),
            entry_price,
            perp_delta,
            utc_iso(deadline),
        )

    def _manage_sim_position(self, pos: sqlite3.Row) -> None:
        t = now_ms()
        tick = self.reader.latest_tick()
        side = 1 if pos["is_long"] else -1
        reason: str | None = None
        unrealized = 0.0
        exit_price = pos["entry_price"]

        if tick is not None:
            exit_price = tick.spot * (1.0 - side * self.args.sim_impact_bp / 1e4)
            if pos["perp_delta"] is not None and pos["entry_price"] is not None:
                unrealized = (exit_price - pos["entry_price"]) * pos["perp_delta"]
            if unrealized <= -self.args.max_loss_usdc:
                reason = "stop_loss"
        if reason is None and t >= pos["deadline_ms"]:
            reason = "timeout"

        if reason is None:
            return

        fee = pos["est_fee_usdc"] or 0.0
        net_pnl = unrealized - fee
        self.store.mark_position_closed(
            pos["id"],
            close_reason=reason,
            exit_price=exit_price,
            close_tx_hash=None,
            realized_pnl_usdc=net_pnl,
            close_raw={"tick_spot": tick.spot if tick else None, "unrealized": unrealized, "fee": fee},
        )
        self.log.info(
            "SIM CLOSED pos=%s reason=%s entry=%.6f exit=%.6f net_pnl=%.4f USDC",
            pos["position_id"],
            reason,
            pos["entry_price"] or 0.0,
            exit_price or 0.0,
            net_pnl,
        )

    def _manage_live_position(self, pos: sqlite3.Row) -> None:
        """Manage live open position exit even if NOAA/recorder DB stops updating."""
        assert self.api is not None
        pid = pos["position_id"]
        t = now_ms()
        reason: str | None = None

        exch_pos = None
        try:
            items, open_complete = self.api.get_all_positions(perp_address=self.address, is_open=True)
            exch_pos = next((p for p in items if self._position_matches_account(p, pid)), None)
            if exch_pos is not None:
                if pos["status"] == "verifying":
                    self.store.mark_position_status(pos["id"], "open")
                eff = parse_float(exch_pos.get("effective_margin"))
                margin = parse_float(exch_pos.get("margin")) or pos["margin"]
                upnl = parse_float(exch_pos.get("unrealized_pnl"))
                loss_metric = (eff - margin) if eff is not None else upnl
                if loss_metric is not None and loss_metric <= -self.args.max_loss_usdc:
                    reason = f"stop_loss:{loss_metric:.4f}"
            elif open_complete:
                # Check closed history before concluding position is closed (P0-1).
                self._finalize_closed_live_position(pos, None, close_reason="closed_externally")
                if self.store.get_open_position("live") is None:
                    return
            else:
                self.store.mark_position_status(pos["id"], "verifying")
        except ApiError as exc:
            self.log.warning("Position poll failed while holding %s: %s", pid, exc)

        if reason is None and t >= pos["deadline_ms"]:
            reason = "timeout"

        if reason is None:
            return

        if getattr(self.args, "snipe", False):
            self._snipe_exit_live_position(pos, exch_pos, reason)
            return

        self._close_live_position(pos, reason)

    def _snipe_exit_live_position(
        self, pos: sqlite3.Row, exch_pos: dict[str, Any] | None, reason: str
    ) -> None:
        """Continuously watch exit liquidity and grab full close or partial adjust slice as soon as available."""
        assert self.api is not None
        pid = pos["position_id"]
        if not pid:
            self.halted_reason = "missing_position_id_for_close"
            self.log.error("CRITICAL: Cannot snipe-exit row=%s without position_id!", pos["id"])
            return

        existing = [
            i for i in self.store.unresolved_intents("live")
            if i["action"] in ("close", "adjust_taker") and str(i["position_id"]) == str(pid)
        ]
        if existing:
            self.reconcile_live()
            return

        try:
            detail = self.api.get_market(self.address)
            live = detail.get("live") or {}
            spot = parse_float(live.get("spot_price") or live.get("mark_price"))
        except ApiError as exc:
            self.log.warning("Snipe-exit market poll failed for pos=%s: %s", pid, exc)
            return
        if spot is None or spot <= 0:
            return

        is_long = bool(pos["is_long"])
        if exch_pos is not None:
            rem_notional, raw_delta, _ = self._position_notional_and_raw_delta(exch_pos, spot)
        else:
            rem_notional = float(pos["notional"] or 0.0)
            raw_delta = int(round((rem_notional / spot) * 1e6)) * (1 if is_long else -1)
        if rem_notional <= 0 or raw_delta == 0:
            self.reconcile_live()
            return

        # 1. Probe if full close fits right now!
        ok_full, full_reason, full_imp, max_notional = self._probe_exit_liquidity(is_long, rem_notional, spot)
        if ok_full:
            self.log.info(
                "SNIPE EXIT FULL CLOSE pos=%s (%s rem=%.2f USDC, impact=%.2f bp, reason=%s)",
                pid,
                "LONG" if is_long else "SHORT",
                rem_notional,
                full_imp or 0.0,
                reason,
            )
            ikey = f"mag-snipeclose-{pid}-{uuid.uuid4().hex[:10]}"
            self.store.create_intent(
                idempotency_key=ikey,
                action="close",
                mode="live",
                signal_id=pos["signal_id"],
                position_id=str(pid),
                perp_address=self.address,
                request_payload={"perp_address": self.address, "position_id": str(pid), "slippage_pct": self.args.close_slippage_pct},
            )
            self.store.mark_position_closing(pos["id"], ikey)
            self.store.update_intent(ikey, status="submitted")
            try:
                ex = self.api.close_position(self.address, pid, self.args.close_slippage_pct, ikey)
            except ApiError as exc:
                if is_uncertain_order_error(exc):
                    self.store.update_intent(ikey, status="unknown", error=str(exc))
                    self.halted_reason = f"close_unknown:{pid}"
                    self.log.error("CRITICAL: Snipe-close outcome UNKNOWN for pos=%s: %s", pid, exc)
                    return
                # Explicit 422 (e.g. liquidity vanished mid-flight): do NOT halt, keep sniping!
                self.store.update_intent(ikey, status="failed", error=str(exc), response=exc.body)
                self.store.mark_position_status(pos["id"], "open")
                self.log.warning("Snipe-close rejected (%s) for pos=%s; will keep watching liquidity", exc.code, pid)
                return
            st = ex.get("status", "unknown")
            self.store.update_intent(
                ikey,
                status=st,
                execution_id=parse_int(ex.get("id")),
                user_op_hash=ex.get("user_op_hash"),
                tx_hash=ex.get("tx_hash"),
                response=ex,
                error=ex.get("error"),
            )
            if st == "succeeded":
                self._finalize_closed_live_position(pos, ex, close_reason=reason)
            return

        # 2. Full close doesn't fit: check if a partial slice fits right now so we can peel off size!
        if max_notional is not None and max_notional >= 5.2 and rem_notional >= 10.5:
            slice_usdc = min(self.args.reduce_slice_usdc, round(max_notional * 0.7, 2), rem_notional - 5.5)
            if slice_usdc >= 5.0:
                ok_part, part_reason, part_imp, _ = self._probe_exit_liquidity(is_long, slice_usdc, spot)
                if ok_part:
                    slice_raw = min(abs(raw_delta) - 1, max(1, int(round((slice_usdc / spot) * 1e6))))
                    adjust_delta = -slice_raw if raw_delta > 0 else slice_raw
                    self.log.info(
                        "SNIPE EXIT PARTIAL SLICE pos=%s (%s rem=%.2f USDC -> peel ~%.2f USDC, impact=%.2f bp)",
                        pid,
                        "LONG" if is_long else "SHORT",
                        rem_notional,
                        slice_usdc,
                        part_imp or 0.0,
                    )
                    ikey = f"mag-snipeadj-{pid}-{uuid.uuid4().hex[:10]}"
                    self.store.create_intent(
                        idempotency_key=ikey,
                        action="adjust_taker",
                        mode="live",
                        signal_id=pos["signal_id"],
                        position_id=str(pid),
                        perp_address=self.address,
                        request_payload={
                            "perp_address": self.address,
                            "position_id": str(pid),
                            "margin_delta": 0.0,
                            "perp_delta": str(adjust_delta),
                            "slippage_pct": self.args.close_slippage_pct,
                        },
                    )
                    self.store.update_intent(ikey, status="submitted")
                    try:
                        ex = self.api.adjust_position(self.address, pid, adjust_delta, self.args.close_slippage_pct, ikey)
                    except ApiError as exc:
                        if is_uncertain_order_error(exc):
                            self.store.update_intent(ikey, status="unknown", error=str(exc))
                            self.halted_reason = f"snipe_adjust_unknown:{pid}"
                            self.log.error("CRITICAL: Snipe-adjust outcome UNKNOWN for pos=%s: %s", pid, exc)
                            return
                        self.store.update_intent(ikey, status="failed", error=str(exc), response=exc.body)
                        self.log.warning("Snipe-adjust rejected (%s) for pos=%s; continuing watch", exc.code, pid)
                        return
                    st = ex.get("status", "unknown")
                    self.store.update_intent(
                        ikey,
                        status=st,
                        execution_id=parse_int(ex.get("id")),
                        tx_hash=ex.get("tx_hash"),
                        response=ex,
                        error=ex.get("error"),
                    )
                    if st == "succeeded":
                        sett = self._extract_settlement(None, ex)
                        exec_id = parse_int(ex.get("id"))
                        if sett["confirmed"] and exec_id is not None:
                            self.store.record_settlement(
                                settlement_key=f"exec:{exec_id}",
                                mode="live",
                                position_id=str(pid),
                                execution_id=exec_id,
                                action="adjust_taker",
                                settled_ms=sett["settled_ms"],
                                realized_pnl_usdc=sett["realized_pnl_usdc"],
                                fee_usdc=sett["fee_usdc"],
                                funding_usdc=sett["funding_usdc"],
                                is_confirmed=True,
                                source="snipe_exit_slice",
                                raw=ex,
                            )
                    return

        self.log.info(
            "SNIPE EXIT WAIT pos=%s (%s rem=%.2f USDC): %s (impact=%s bp, max_notional=%s); watching...",
            pid,
            "LONG" if is_long else "SHORT",
            rem_notional,
            full_reason,
            f"{full_imp:.2f}" if full_imp is not None else "n/a",
            f"{max_notional:.2f}" if max_notional is not None else "n/a",
        )

    def _close_live_position(self, pos: sqlite3.Row, reason: str) -> bool:
        assert self.api is not None
        pid = pos["position_id"]
        if not pid:
            self.halted_reason = "missing_position_id_for_close"
            self.log.error("CRITICAL: Cannot close live position row=%s without position_id!", pos["id"])
            return False

        # Check if there is already an unresolved close intent for this position.
        existing = [
            i for i in self.store.unresolved_intents("live")
            if i["action"] == "close" and str(i["position_id"]) == str(pid)
        ]
        if existing:
            self.log.warning(
                "Close intent %s already unresolved for pos %s; reconciling instead of issuing new key",
                existing[0]["idempotency_key"],
                pid,
            )
            self.reconcile_live()
            return self.store.get_open_position("live") is None

        ikey = f"mag-close-{pid}-{uuid.uuid4().hex[:10]}"
        req_payload = {
            "perp_address": self.address,
            "position_id": str(pid),
            "slippage_pct": self.args.close_slippage_pct,
        }
        self.store.create_intent(
            idempotency_key=ikey,
            action="close",
            mode="live",
            signal_id=pos["signal_id"],
            position_id=str(pid),
            perp_address=self.address,
            request_payload=req_payload,
        )
        self.store.mark_position_closing(pos["id"], ikey)
        self.store.update_intent(ikey, status="submitted")

        try:
            ex = self.api.close_position(self.address, pid, self.args.close_slippage_pct, ikey)
        except ApiError as exc:
            if is_uncertain_order_error(exc):
                self.store.update_intent(ikey, status="unknown", error=str(exc))
                self.halted_reason = f"close_unknown:{pid}"
                self.log.error(
                    "CRITICAL: Close outcome UNKNOWN for pos %s (key=%s): %s. "
                    "Will reconcile; new opens halted.",
                    pid,
                    ikey,
                    exc,
                )
                return False
            self.store.update_intent(ikey, status="failed", error=str(exc), response=exc.body)
            self.halted_reason = f"close_failed:{pid}"
            self.log.error(
                "CRITICAL: Close FAILED for pos %s (%s). Manual fallback: "
                "python magneto_live.py --close-position %s",
                pid,
                exc,
                pid,
            )
            return False

        st = ex.get("status", "unknown")
        self.store.update_intent(
            ikey,
            status=st,
            execution_id=parse_int(ex.get("id")),
            user_op_hash=ex.get("user_op_hash"),
            tx_hash=ex.get("tx_hash"),
            response=ex,
            error=ex.get("error"),
        )
        if st == "succeeded":
            self._finalize_closed_live_position(pos, ex, close_reason=reason)
            return True

        self.halted_reason = f"close_status_{st}:{pid}"
        self.log.error(
            "CRITICAL: Close execution status=%s for pos %s (exec_id=%s, err=%s)",
            st,
            pid,
            ex.get("id"),
            ex.get("error"),
        )
        return False

    def manual_close(self, position_id: str) -> int:
        self.verify_market_and_account(require_trade_scope=True)
        assert self.api is not None
        prompt = (
            f"MANUAL CLOSE CONFIRMATION ({TICKER} {self.address})\n"
            f"  position_id={position_id}\n"
            f"  slippage_pct={self.args.close_slippage_pct:.2f}%"
        )
        if not self.confirm_fn(prompt):
            self.log.info("Manual close cancelled.")
            return 0

        ikey = f"mag-manual-close-{position_id}-{uuid.uuid4().hex[:10]}"
        self.store.create_intent(
            idempotency_key=ikey,
            action="close",
            mode="live",
            signal_id=None,
            position_id=str(position_id),
            perp_address=self.address,
            request_payload={
                "perp_address": self.address,
                "position_id": str(position_id),
                "slippage_pct": self.args.close_slippage_pct,
            },
        )
        self.store.update_intent(ikey, status="submitted")
        try:
            ex = self.api.close_position(self.address, position_id, self.args.close_slippage_pct, ikey)
        except ApiError as exc:
            st = "unknown" if is_uncertain_order_error(exc) else "failed"
            self.store.update_intent(ikey, status=st, error=str(exc), response=exc.body)
            self.log.error("Manual close %s: %s", st, exc)
            return 1
        self.store.update_intent(
            ikey,
            status=ex.get("status", "unknown"),
            execution_id=parse_int(ex.get("id")),
            user_op_hash=ex.get("user_op_hash"),
            tx_hash=ex.get("tx_hash"),
            response=ex,
            error=ex.get("error"),
        )
        self.log.info("Manual close execution: %s", json.dumps(ex, ensure_ascii=False))
        local_pos = self.store.get_open_position("live")
        if local_pos and str(local_pos["position_id"]) == str(position_id) and ex.get("status") == "succeeded":
            self._finalize_closed_live_position(local_pos, ex, close_reason="manual_close")
        return 0 if ex.get("status") == "succeeded" else 1

    # -- Liquidity-Aware Slow Reduction (TWAP / Partial Adjust + Close) ----

    def _probe_exit_liquidity(
        self, pos_is_long: bool, probe_notional: float, spot: float
    ) -> tuple[bool, str, float | None, float | None]:
        """Probe exit liquidity in the opposite direction via POST /trade/quote.

        Returns (can_trade, reason, impact_bp, max_notional).
        """
        assert self.api is not None
        # Quote requires margin >= min_margin (~5.03 USDC); clamp probe notional to >= 5.1 USDC.
        query_notional = max(probe_notional, 5.1)
        exit_is_long = not pos_is_long
        try:
            raw = self.api.quote_open(
                self.address,
                exit_is_long,
                query_notional,
                1.0,
                self.args.close_slippage_pct,
            )
        except ApiError as exc:
            return False, f"quote_error:{exc.code}", None, None

        max_notional = _pick_float(raw, "max_notional")
        exceeds_liq = bool(raw.get("exceeds_liquidity"))
        would_revert = raw.get("would_revert")
        sim = raw.get("simulation")
        fill_price = _pick_float(raw, "fill_price", "avg_fill_price", "execution_price")
        impact_bp: float | None = None
        if fill_price is not None and spot > 0:
            side = 1 if exit_is_long else -1
            impact_bp = side * (fill_price / spot - 1.0) * 1e4

        if exceeds_liq:
            return False, "exceeds_liquidity", impact_bp, max_notional
        if would_revert:
            rv = would_revert.get("code") if isinstance(would_revert, dict) else str(would_revert)
            return False, f"would_revert:{rv}", impact_bp, max_notional
        if sim != "ok":
            return False, f"simulation_{sim or 'missing'}", impact_bp, max_notional
        if fill_price is None or fill_price <= 0 or impact_bp is None or not math.isfinite(impact_bp):
            return False, "missing_exit_fill_price", impact_bp, max_notional
        if impact_bp > self.args.max_exit_impact_bp:
            return False, f"impact_too_high:{impact_bp:.2f}bp>{self.args.max_exit_impact_bp:.2f}bp", impact_bp, max_notional
        return True, "ok", impact_bp, max_notional

    @staticmethod
    def _position_notional_and_raw_delta(pos: dict[str, Any], spot: float) -> tuple[float, int, float]:
        """Return (remaining_notional_usdc, raw_6dec_perp_delta, human_perp_delta)."""
        pd = parse_float(pos.get("perp_delta"))
        if pd is None or pd == 0 or spot <= 0:
            return 0.0, 0, 0.0
        usd_delta = parse_float(pos.get("usd_delta"))
        # Auto-detect if PositionResponse.perp_delta is human units (standard) or raw 6-decimal units.
        is_raw = False
        if usd_delta is not None and abs(usd_delta) > 0:
            if (abs(pd) * spot) / abs(usd_delta) > 100_000:
                is_raw = True
        if is_raw:
            raw_delta = int(round(pd))
            human_delta = raw_delta / 1e6
        else:
            human_delta = pd
            raw_delta = int(round(pd * 1e6))
        return abs(human_delta) * spot, raw_delta, human_delta

    def reduce_step(self, target_ids: list[str] | None) -> tuple[str, int]:
        """Run one liquidity-check + optional single slice reduce/close.

        Returns (status, wait_seconds) where status in {'done', 'reduced', 'closed', 'waiting', 'halted'}.
        """
        assert self.api is not None
        detail = self.api.get_market(self.address)
        live = detail.get("live") or {}
        spot = parse_float(live.get("spot_price") or live.get("mark_price"))
        if spot is None or spot <= 0:
            self.log.warning("Reduce: missing live spot price; waiting %ds", self.args.reduce_check_sec)
            return "waiting", self.args.reduce_check_sec

        items = (self.api.get_positions(perp_address=self.address, is_open=True).get("items")) or []
        candidates = []
        for p in items:
            pid = str(p.get("id"))
            if target_ids is not None and pid not in target_ids:
                continue
            if p.get("is_maker"):
                self.log.warning("Reduce: skipping maker/LP position id=%s (adjust only supports taker)", pid)
                continue
            candidates.append(p)

        if not candidates:
            self.log.info("Reduce: all target taker positions are closed!")
            return "done", 0

        pos = candidates[0]
        pid = str(pos.get("id"))
        is_long = bool(pos.get("is_long"))
        rem_notional, raw_delta, human_delta = self._position_notional_and_raw_delta(pos, spot)
        if rem_notional <= 0 or raw_delta == 0:
            self.log.warning("Reduce: pos=%s has zero/unknown perp_delta; waiting", pid)
            return "waiting", self.args.reduce_check_sec

        # Decide whether to attempt full close or partial reduce slice.
        want_full_close = rem_notional <= max(self.args.reduce_min_notional, self.args.reduce_slice_usdc * 1.25)
        probe_size = rem_notional if want_full_close else min(self.args.reduce_slice_usdc, rem_notional)

        can_trade, reason, impact_bp, max_notional = self._probe_exit_liquidity(is_long, probe_size, spot)
        # If desired slice failed only because it's too big for current liquidity, try dynamically shrinking to 70% of max_notional!
        if not can_trade and max_notional is not None and max_notional >= 5.2 and probe_size > max_notional * 0.7:
            shrunk = max(5.0, round(max_notional * 0.7, 2))
            self.log.info(
                "Reduce pos=%s: %.2f USDC blocked (%s), retrying smaller slice %.2f USDC (max_notional=%.2f)",
                pid,
                probe_size,
                reason,
                shrunk,
                max_notional,
            )
            want_full_close = False
            probe_size = shrunk
            can_trade, reason, impact_bp, max_notional = self._probe_exit_liquidity(is_long, probe_size, spot)

        if not can_trade:
            self.log.info(
                "Reduce WAIT pos=%s (%s rem=%.2f USDC): exit liquidity unavailable (%s, impact=%s bp, max_notional=%s). Retry in %ds.",
                pid,
                "LONG" if is_long else "SHORT",
                rem_notional,
                reason,
                f"{impact_bp:.2f}" if impact_bp is not None else "n/a",
                f"{max_notional:.2f}" if max_notional is not None else "n/a",
                self.args.reduce_check_sec,
            )
            return "waiting", self.args.reduce_check_sec

        # Avoid leaving dust below ~5.5 USDC after partial reduce: either shrink slice or do full close if it fits.
        if not want_full_close and (rem_notional - probe_size) < 5.5:
            if max_notional is None or rem_notional <= max_notional * 0.9:
                ok_full, _, full_imp, _ = self._probe_exit_liquidity(is_long, rem_notional, spot)
                if ok_full:
                    want_full_close = True
                    impact_bp = full_imp
            if not want_full_close:
                probe_size = max(5.0, rem_notional - 5.5)

        if want_full_close:
            self.log.info(
                "Reduce CLOSE pos=%s (%s rem=%.2f USDC, impact=%s bp, dry_run=%s)",
                pid,
                "LONG" if is_long else "SHORT",
                rem_notional,
                f"{impact_bp:.2f}" if impact_bp is not None else "n/a",
                self.args.dry_run,
            )
            if self.args.dry_run:
                return "closed", self.args.reduce_interval_sec
            ikey = f"mag-redclose-{pid}-{uuid.uuid4().hex[:10]}"
            self.store.create_intent(
                idempotency_key=ikey,
                action="close",
                mode="reduce",
                signal_id=None,
                position_id=pid,
                perp_address=self.address,
                request_payload={"perp_address": self.address, "position_id": pid, "slippage_pct": self.args.close_slippage_pct},
            )
            self.store.update_intent(ikey, status="submitted")
            try:
                ex = self.api.close_position(self.address, pid, self.args.close_slippage_pct, ikey)
            except ApiError as exc:
                st = "unknown" if is_uncertain_order_error(exc) else "failed"
                self.store.update_intent(ikey, status=st, error=str(exc), response=exc.body)
                self.log.warning("Reduce CLOSE %s for pos=%s: %s (will re-check)", st, pid, exc)
                return ("halted", 0) if st == "unknown" else ("waiting", self.args.reduce_check_sec)
            self.store.update_intent(
                ikey,
                status=ex.get("status", "unknown"),
                execution_id=parse_int(ex.get("id")),
                tx_hash=ex.get("tx_hash"),
                response=ex,
                error=ex.get("error"),
            )
            if ex.get("status") == "succeeded":
                self.log.info("Reduce CLOSED pos=%s tx=%s", pid, ex.get("tx_hash"))
                return "closed", self.args.reduce_interval_sec
            self.log.warning("Reduce CLOSE status=%s err=%s", ex.get("status"), ex.get("error"))
            return "waiting", self.args.reduce_check_sec

        # Partial reduce via POST /trade/adjust (opposite sign of current raw_delta).
        slice_raw = min(abs(raw_delta) - 1, max(1, int(round((probe_size / spot) * 1e6))))
        adjust_delta = -slice_raw if raw_delta > 0 else slice_raw
        self.log.info(
            "Reduce SLICE pos=%s (%s rem=%.2f USDC, human_delta=%.6f): adjust perp_delta=%d (~%.2f USDC, impact=%s bp, dry_run=%s)",
            pid,
            "LONG" if is_long else "SHORT",
            rem_notional,
            human_delta,
            adjust_delta,
            (slice_raw / 1e6) * spot,
            f"{impact_bp:.2f}" if impact_bp is not None else "n/a",
            self.args.dry_run,
        )
        if self.args.dry_run:
            return "reduced", self.args.reduce_interval_sec

        ikey = f"mag-reduce-{pid}-{uuid.uuid4().hex[:10]}"
        self.store.create_intent(
            idempotency_key=ikey,
            action="adjust_taker",
            mode="reduce",
            signal_id=None,
            position_id=pid,
            perp_address=self.address,
            request_payload={
                "perp_address": self.address,
                "position_id": pid,
                "margin_delta": 0.0,
                "perp_delta": str(adjust_delta),
                "slippage_pct": self.args.close_slippage_pct,
            },
        )
        self.store.update_intent(ikey, status="submitted")
        try:
            ex = self.api.adjust_position(self.address, pid, adjust_delta, self.args.close_slippage_pct, ikey)
        except ApiError as exc:
            st = "unknown" if is_uncertain_order_error(exc) else "failed"
            self.store.update_intent(ikey, status=st, error=str(exc), response=exc.body)
            self.log.warning("Reduce SLICE %s for pos=%s: %s", st, pid, exc)
            if st == "unknown":
                self.log.error("HALT: Reduce outcome unknown for key=%s; check /trade/executions and /me/positions.", ikey)
                return "halted", 0
            return "waiting", self.args.reduce_check_sec

        self.store.update_intent(
            ikey,
            status=ex.get("status", "unknown"),
            execution_id=parse_int(ex.get("id")),
            tx_hash=ex.get("tx_hash"),
            response=ex,
            error=ex.get("error"),
        )
        if ex.get("status") == "succeeded":
            sett = self._extract_settlement(None, ex)
            exec_id = parse_int(ex.get("id"))
            if sett["confirmed"] and exec_id is not None:
                self.store.record_settlement(
                    settlement_key=f"exec:{exec_id}",
                    mode="live",
                    position_id=pid,
                    execution_id=exec_id,
                    action="adjust_taker",
                    settled_ms=sett["settled_ms"],
                    realized_pnl_usdc=sett["realized_pnl_usdc"],
                    fee_usdc=sett["fee_usdc"],
                    funding_usdc=sett["funding_usdc"],
                    is_confirmed=True,
                    source="reduce_slice",
                    raw=ex,
                )
            self.log.info("Reduce SLICE SUCCEEDED pos=%s tx=%s; next slice in %ds", pid, ex.get("tx_hash"), self.args.reduce_interval_sec)
            return "reduced", self.args.reduce_interval_sec
        self.log.warning("Reduce SLICE status=%s err=%s; retrying after %ds", ex.get("status"), ex.get("error"), self.args.reduce_check_sec)
        return "waiting", self.args.reduce_check_sec

    def run_reduce(self, target_ids: list[str] | None) -> int:
        info = self.verify_market_and_account(require_trade_scope=True)
        spot = parse_float(info["live"].get("spot_price") or info["live"].get("mark_price")) or 0.0
        positions = [
            p for p in info["positions"]
            if not p.get("is_maker") and (target_ids is None or str(p.get("id")) in target_ids)
        ]
        if not positions:
            self.log.info("No matching open taker %s positions to reduce.", TICKER)
            return 0

        summary_lines = [
            f"SLOW LIQUIDITY-AWARE REDUCE PLAN ({TICKER} {self.address}) dry_run={self.args.dry_run}",
            f"  slice={self.args.reduce_slice_usdc:.2f} USDC, interval={self.args.reduce_interval_sec}s, "
            f"check_every={self.args.reduce_check_sec}s, max_exit_impact={self.args.max_exit_impact_bp:.1f} bp, slippage={self.args.close_slippage_pct:.2f}%",
        ]
        for p in positions:
            notional, raw_d, human_d = self._position_notional_and_raw_delta(p, spot)
            summary_lines.append(
                f"  - pos_id={p.get('id')} {'LONG' if p.get('is_long') else 'SHORT'} "
                f"margin={p.get('margin')} human_delta={human_d:.6f} (raw={raw_d}) ~notional={notional:.2f} USDC"
            )
        plan = "\n".join(summary_lines)
        self.log.info("\n%s", plan)

        if not self.args.dry_run and not self.confirm_fn(plan):
            self.log.info("Slow reduce cancelled by user.")
            return 0

        try:
            while True:
                status, wait_s = self.reduce_step(target_ids)
                if status == "done":
                    return 0
                if status == "halted":
                    return 1
                if self.args.dry_run and status in ("reduced", "closed"):
                    self.log.info("Dry-run completed one simulated step.")
                    return 0
                time.sleep(max(1, wait_s))
        except KeyboardInterrupt:
            self.log.info("Slow reduce stopped by user.")
            return 0

    # -- Main Loop ---------------------------------------------------------

    def _open_sim_cycle(self, cw: CycleWindow, spot: float) -> bool:
        eff_margin = self._effective_margin_for_daily_budget(self.args.margin)
        if eff_margin is None:
            return False
        is_long = cw.side == 1
        notional = eff_margin * self.args.leverage
        fee_bp = self.args.sim_fee_bp
        impact_bp = self.args.sim_impact_bp
        fill_price = spot * (1.0 + cw.side * impact_bp / 1e4)
        est_rt_bp = 2.0 * fee_bp + 2.0 * impact_bp
        if est_rt_bp > self.args.max_cost_bp:
            self.log.info("SIM cycle %s rejected: cost %.2fbp > %.2fbp", cw.slot_id, est_rt_bp, self.args.max_cost_bp)
            return False
        ikey = f"sim-{cw.slot_id}-{uuid.uuid4().hex[:8]}"
        self.store.create_intent(
            idempotency_key=ikey,
            action="open_taker",
            mode="sim",
            signal_id=None,
            position_id=None,
            perp_address=self.address,
            request_payload={"is_long": is_long, "margin": eff_margin, "leverage": self.args.leverage, "slot": cw.slot_id},
        )
        sim_pid = f"sim-{cw.slot_id}"
        self.store.update_intent(ikey, status="succeeded", position_id=sim_pid)
        opened_t = now_ms()
        self.store.create_position(
            mode="sim",
            position_id=sim_pid,
            open_idempotency_key=ikey,
            signal_id=None,
            event_id=cw.slot_id,
            is_long=is_long,
            margin=eff_margin,
            leverage=self.args.leverage,
            perp_delta=(notional / fill_price) * cw.side,
            entry_price=fill_price,
            open_tx_hash=None,
            opened_ms=opened_t,
            deadline_ms=cw.deadline_ms,
            est_fee_usdc=(notional * fee_bp / 1e4) * 2.0,
            open_raw={"slot_id": cw.slot_id, "spot": spot},
        )
        self.session_trades += 1
        self.log.info(
            "SIM CYCLE OPEN %s slot=%s fill=%.4f margin=%.2f lev=%.2fx deadline=%s",
            "LONG" if is_long else "SHORT",
            cw.slot_id,
            fill_price,
            eff_margin,
            self.args.leverage,
            utc_iso(cw.deadline_ms),
        )
        return True

    def _open_live_cycle(self, cw: CycleWindow) -> bool:
        """Open a diurnal-cycle position without NOAA/basis/funding filters; keeps liquidity & cost guards."""
        assert self.api is not None
        is_long = cw.side == 1
        detail = self.api.get_market(self.address)
        market = detail.get("market") or {}
        live = detail.get("live") or {}
        if (market.get("ticker") or "").upper() != TICKER:
            self.log.warning("LIVE cycle aborted: ticker mismatch")
            return False
        spot = parse_float(live.get("spot_price") or live.get("mark_price"))
        if spot is None or spot <= 0:
            self.log.warning("LIVE cycle waiting: missing live spot")
            return False

        budget_margin = self._effective_margin_for_daily_budget(self.args.margin)
        if budget_margin is None:
            self.log.info("LIVE cycle skipped: daily exposure budget reached")
            return False

        eff_margin = budget_margin
        while True:
            quote_t = now_ms()
            qa, eff_margin = self._fit_open_quote(is_long, spot, start_margin=budget_margin)
            if qa is None:
                return False
            self.store.record_quote(None, "live", qa)
            self.log.info("\n%s", format_quote_summary(qa))
            if not qa.ok:
                self.log.warning("LIVE cycle %s waiting/rejected: %s", cw.slot_id, qa.reason)
                return False

            prompt = (
                f"LIVE DIURNAL-CYCLE ORDER CONFIRMATION ({TICKER} {self.address})\n"
                f"Slot: {cw.slot_id} (BJT hour={cw.bjt_hour:02d})\n"
                f"{format_quote_summary(qa)}\n"
                f"Auto-exit plan: close at {utc_iso(cw.deadline_ms)} "
                f"or if unrealized loss >= {self.args.max_loss_usdc:.2f} USDC."
            )
            if not self.confirm_fn(prompt):
                self.log.info("LIVE cycle order cancelled by user for %s.", cw.slot_id)
                self.store.consume_slot(self._account_key(), "live", self.address, cw.slot_id, "cancelled")
                self.store.mark_event_processed(cw.slot_id, now_ms(), now_ms(), "cancelled", "user_cancelled")
                return False

            if (now_ms() - quote_t) > self.args.quote_ttl_ms:
                self.log.warning("Confirmation expired (>%dms); re-quoting...", self.args.quote_ttl_ms)
                continue
            break

        if not self.reconcile_live():
            self.log.error("LIVE cycle aborted before send: reconciliation blocked new open")
            return False

        # P1-3: Final re-check of quote TTL, window validity, and daily budget after reconcile!
        now_send = now_ms()
        if (now_send - quote_t) > self.args.quote_ttl_ms:
            self.log.warning("LIVE cycle aborted before send: quote expired after reconcile")
            return False
        cw_now = evaluate_cycle_window(
            now_send,
            short_start_bjt=self.args.short_start_bjt,
            short_end_bjt=self.args.short_end_bjt,
            long_start_bjt=self.args.long_start_bjt,
            long_end_bjt=self.args.long_end_bjt,
            cycle_sides=self.args.cycle_sides,
            max_entry_delay_min=self.args.max_entry_delay_min,
        )
        if cw_now is None or cw_now.slot_id != cw.slot_id:
            self.log.warning("LIVE cycle aborted before send: exited active window (%s)", cw.slot_id)
            return False
        if self._effective_margin_for_daily_budget(eff_margin) is None:
            self.log.warning("LIVE cycle aborted before send: daily budget/loss limit reached")
            return False
        if self.store.is_slot_consumed(self._account_key(), "live", self.address, cw.slot_id):
            self.log.warning("LIVE cycle aborted before send: slot %s already consumed", cw.slot_id)
            return False

        ikey = f"mag-cycle-{cw.slot_id}-{uuid.uuid4().hex[:10]}"
        req_payload = {
            "perp_address": self.address,
            "is_long": is_long,
            "margin": eff_margin,
            "leverage": self.args.leverage,
            "slippage_pct": self.args.slippage_pct,
        }
        self.store.create_intent(
            idempotency_key=ikey,
            action="open_taker",
            mode="live",
            signal_id=None,
            position_id=None,
            perp_address=self.address,
            request_payload=req_payload,
            strategy="cycle",
            slot_id=cw.slot_id,
            deadline_ms=cw.deadline_ms,
            trading_address=self._account_key(),
        )
        self.store.update_intent(ikey, status="submitted")

        try:
            ex = self.api.open_position(
                self.address, is_long, eff_margin, self.args.leverage, self.args.slippage_pct, ikey
            )
        except ApiError as exc:
            if is_uncertain_order_error(exc):
                self.store.update_intent(ikey, status="unknown", error=str(exc))
                self.log.error("LIVE cycle open outcome UNKNOWN (%s) key=%s. Reconciling.", exc, ikey)
                self.reconcile_live()
                return False
            self.store.update_intent(ikey, status="failed", error=str(exc), response=exc.body)
            self.log.error("LIVE cycle open failed (%s): %s", ikey, exc)
            return False

        st = ex.get("status", "unknown")
        pid = str(ex["position_id"]) if ex.get("position_id") is not None else None
        self.store.update_intent(
            ikey,
            status=st,
            execution_id=parse_int(ex.get("id")),
            user_op_hash=ex.get("user_op_hash"),
            tx_hash=ex.get("tx_hash"),
            position_id=pid,
            response=ex,
            error=ex.get("error"),
        )
        if st != "succeeded":
            self.log.error("LIVE cycle open status=%s (id=%s err=%s)", st, ex.get("id"), ex.get("error"))
            if st in ("pending", "unknown"):
                self.reconcile_live()
            return False

        exch_pos = None
        for _ in range(3):
            try:
                items, _ = self.api.get_all_positions(perp_address=self.address, is_open=True)
            except ApiError:
                items = []
            if pid:
                exch_pos = next((p for p in items if self._position_matches_account(p, pid)), None)
            if exch_pos:
                break
            time.sleep(1.0)

        entry_price = (decode_x96_price(exch_pos.get("avg_entry_amm_price_x96")) if exch_pos else None) or qa.fill_price
        perp_delta = (parse_float(exch_pos.get("perp_delta")) if exch_pos else None) or qa.perp_delta
        opened_t = now_ms()
        self.store.create_position(
            mode="live",
            position_id=pid,
            open_idempotency_key=ikey,
            signal_id=None,
            event_id=cw.slot_id,
            strategy="cycle",
            trading_address=self._account_key(),
            is_long=is_long,
            margin=eff_margin,
            leverage=self.args.leverage,
            perp_delta=perp_delta,
            entry_price=entry_price,
            open_tx_hash=ex.get("tx_hash"),
            opened_ms=opened_t,
            deadline_ms=cw.deadline_ms,
            est_fee_usdc=(qa.opening_fee_usdc or 0.0) * 2.0,
            open_raw={"slot_id": cw.slot_id, "execution": ex, "position": exch_pos},
        )
        self.store.consume_slot(self._account_key(), "live", self.address, cw.slot_id, "opened")
        self.session_trades += 1
        self.log.info(
            "LIVE CYCLE OPENED %s slot=%s pos_id=%s tx=%s entry=%s deadline=%s",
            "LONG" if is_long else "SHORT",
            cw.slot_id,
            pid,
            ex.get("tx_hash"),
            entry_price,
            utc_iso(cw.deadline_ms),
        )
        return True

    def step(self) -> bool:
        """Run one iteration. Returns False when the loop should stop (e.g. --once completed)."""
        pos = self.store.get_open_position(self.mode)
        if pos is not None:
            if self.mode == "live":
                self._manage_live_position(pos)
            else:
                self._manage_sim_position(pos)
            # If position closed and we reached max_trades, stop cleanly.
            if self.store.get_open_position(self.mode) is None and self.session_trades >= self.args.max_trades:
                self.log.info("Completed %d trade(s); exiting cleanly.", self.session_trades)
                return False
            return True

        if self.session_trades >= self.args.max_trades:
            self.log.info("Reached max_trades=%d; exiting.", self.args.max_trades)
            return False

        if self.halted_reason:
            self.log.error("Trading halted (%s); waiting/exiting.", self.halted_reason)
            return False

        # Daily loss limit, unconfirmed settlements & daily exposure target check.
        day = self.store.daily_stats(self.mode)
        if day.get("unconfirmed_settlements", 0) > 0:
            self.log.warning(
                "Blocking new opens: %d unconfirmed settlement(s) pending reconciliation.",
                day["unconfirmed_settlements"],
            )
            if self.mode == "live":
                self.reconcile_live()
            return True
        if day["realized_pnl_usdc"] <= -self.args.daily_loss_limit:
            self.halted_reason = f"daily_loss_limit:{day['realized_pnl_usdc']:.4f}"
            self.log.error("Daily loss limit reached (%.4f <= -%.2f); stopping.", day["realized_pnl_usdc"], self.args.daily_loss_limit)
            return False
        if day["opened_notional_usdc"] >= self.args.daily_target_notional:
            if self.args.continuous:
                self.log.debug("Daily exposure target met (%.2f / %.2f USDC); idling until next UTC day.", day["opened_notional_usdc"], self.args.daily_target_notional)
                return True
            self.log.info("Daily exposure target met (%.2f >= %.2f USDC); exiting cleanly.", day["opened_notional_usdc"], self.args.daily_target_notional)
            return False

        if self.mode == "live":
            if not self.reconcile_live():
                return True

        # Strategy 1 (default): Geomagnetic diurnal-cycle schedule (no NOAA/basis/funding filters).
        if self.args.strategy == "cycle":
            now_t = now_ms()
            cw = evaluate_cycle_window(
                now_t,
                short_start_bjt=self.args.short_start_bjt,
                short_end_bjt=self.args.short_end_bjt,
                long_start_bjt=self.args.long_start_bjt,
                long_end_bjt=self.args.long_end_bjt,
                cycle_sides=self.args.cycle_sides,
                max_entry_delay_min=self.args.max_entry_delay_min,
            )
            if cw is None or self.store.is_slot_consumed(self._account_key(), self.mode, self.address, cw.slot_id):
                return True
            self.log.info(
                "Cycle MATCH %s slot=%s bjt_hour=%02d deadline=%s",
                "LONG" if cw.side == 1 else "SHORT",
                cw.slot_id,
                cw.bjt_hour,
                utc_iso(cw.deadline_ms),
            )
            if self.mode == "live":
                opened = self._open_live_cycle(cw)
            else:
                try:
                    tick = self.reader.latest_tick() if self.reader.db_path.exists() else None
                except (sqlite3.Error, OSError):
                    tick = None
                spot = tick.spot if tick else 100.0
                opened = self._open_sim_cycle(cw, spot)
            if opened:
                self.store.consume_slot(self._account_key(), self.mode, self.address, cw.slot_id, "opened")
                self.store.mark_event_processed(cw.slot_id, now_t, now_t, "accepted", "cycle_opened")
            return True

        # Strategy 2 (legacy): NOAA lead + basis + funding filter (DB errors block new opens only).
        now_t = now_ms()
        try:
            last_ok_poll = self.reader.latest_ok_poll_ms()
        except (sqlite3.Error, OSError) as exc:
            self.log.warning("Recorder DB read failed (blocking new NOAA opens): %s", exc)
            return True
        if last_ok_poll is None or (now_t - last_ok_poll) > self.args.max_poll_age_ms:
            self.log.debug("Upstream NOAA poll stale or missing (last_ok=%s)", last_ok_poll)
            return True

        try:
            batches = self.reader.new_noaa_batches(self.last_seen_ms)
        except (sqlite3.Error, OSError) as exc:
            self.log.warning("Recorder DB batch read failed: %s", exc)
            return True
        for obs in batches:
            self.last_seen_ms = max(self.last_seen_ms, obs.seen_ms)
            self.store.set_meta("last_seen_ms", str(self.last_seen_ms))

            if self.store.is_event_processed(obs.event_id):
                self.log.debug("Skipping already processed event %s", obs.event_id)
                continue

            tick = self.reader.tick_at_or_before(obs.seen_ms)
            dec = evaluate_signal(
                obs,
                tick,
                now_t=now_ms(),
                startup_ms=self.startup_ms,
                last_event_ms=self.last_event_ms,
                threshold_nt=self.args.threshold,
                max_lag_ms=self.args.max_lag_ms,
                allow_satellite=self.args.allow_satellite,
            )
            if obs.event_ms > (self.last_event_ms or 0):
                self.last_event_ms = obs.event_ms
                self.store.set_meta("last_event_ms", str(self.last_event_ms))

            sig_id = self.store.record_signal(obs, tick, dec)
            self.store.mark_event_processed(
                obs.event_id, obs.seen_ms, obs.event_ms, "accepted" if dec.accepted else "rejected", dec.reason
            )

            if not dec.accepted:
                self.log.info(
                    "Signal SKIP event=%s NOAA=%.3f diff=%s reason=%s",
                    obs.event_id,
                    obs.value,
                    f"{dec.diff_nt:.3f}" if dec.diff_nt is not None else "n/a",
                    dec.reason,
                )
                continue

            assert dec.side is not None and tick is not None
            self.log.info(
                "Signal MATCH %s event=%s NOAA=%.3f idx=%.3f spot=%.3f diff=%.3f rate=%.6f obs_lag=%.1fs",
                "LONG" if dec.side == 1 else "SHORT",
                obs.event_id,
                obs.value,
                tick.idx,
                tick.spot,
                dec.diff_nt or 0.0,
                tick.funding_rate or 0.0,
                (dec.obs_lag_ms or 0) / 1000.0,
            )
            if self.mode == "live":
                self._open_live(sig_id, obs, dec.side)
            else:
                self._open_sim(sig_id, obs, tick, dec.side)
            # Single-position mode: stop processing further batches once a position is open.
            if self.store.get_open_position(self.mode) is not None:
                break

        return True

    def run_loop(self) -> int:
        has_open = self.store.get_open_position(self.mode) is not None
        if self.args.strategy == "noaa" and not self.reader.db_path.exists() and not has_open:
            self.log.error("Recorder DB not found: %s", self.reader.db_path)
            return 1
        if self.args.strategy == "noaa" and not self.reader.db_path.exists() and has_open:
            self.log.warning("Recorder DB missing (%s), but an open position exists: continuing exit management only!", self.reader.db_path)

        if self.mode == "live":
            self.verify_market_and_account(require_trade_scope=True)
            self.reconcile_live()
            if self.halted_reason:
                self.log.error("Cannot start live loop: %s", self.halted_reason)
                return 1
            self.log.info(
                "Starting LIVE loop (single-position, max_trades=%d, margin=%.2f, lev=%.2fx, hold=%ds)",
                self.args.max_trades,
                self.args.margin,
                self.args.leverage,
                self.args.hold_sec,
            )
        else:
            self.log.info(
                "Starting SIM loop (single-position, max_trades=%d, margin=%.2f, lev=%.2fx, hold=%ds)",
                self.args.max_trades,
                self.args.margin,
                self.args.leverage,
                self.args.hold_sec,
            )

        try:
            sleep_s = self.args.snipe_poll_sec if getattr(self.args, "snipe", False) else self.args.poll_sec
            while self.step():
                time.sleep(sleep_s)
        except KeyboardInterrupt:
            self.log.info("Interrupted by user.")
            if self.store.get_open_position(self.mode) is not None:
                self.log.warning("NOTE: A position is still open! Restart to resume exit management.")
        finally:
            stats = self.store.all_time_stats(self.mode)
            self.log.info("Session finished. %s stats: %s", self.mode.upper(), stats)
        return 0 if not self.halted_reason else 1


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="MAGNETO Perp City live & simulated trading script")
    action = p.add_mutually_exclusive_group()
    action.add_argument("--check", action="store_true", help="Read-only health, account, market and DB check")
    action.add_argument("--quote-only", action="store_true", help="Fetch real /trade/quote and print cost breakdown")
    action.add_argument("--sim", action="store_true", help="Run real-time simulation against perpcity.sqlite (default)")
    action.add_argument("--live", action="store_true", help="Run live trading (requires PERPCITY_TRADING_KEY & confirmation)")
    action.add_argument("--close-position", metavar="POS_ID", help="Manually close an open live position by position_id")
    action.add_argument("--reduce-position", metavar="POS_ID", help="Slowly reduce one open taker position when exit liquidity allows")
    action.add_argument("--reduce-all", action="store_true", help="Slowly reduce all open taker MAGNETO positions when exit liquidity allows")
    action.add_argument("--stats", action="store_true", help="Print PnL and trade statistics from magneto_live.sqlite")

    p.add_argument("--db", type=Path, default=Path("perpcity.sqlite"), help="Read-only recorder DB path")
    p.add_argument("--state-db", type=Path, default=Path("magneto_live.sqlite"), help="Trade/state SQLite path")
    p.add_argument("--log", type=Path, default=Path("magneto_live.log"), help="Trade log file path")
    p.add_argument("--address", default=DEFAULT_ADDRESS, help="MAGNETO perp contract address")

    p.add_argument("--margin", type=float, default=10.0, help="USDC margin per trade (notional = margin * leverage)")
    p.add_argument("--leverage", type=float, default=1.0, help="Leverage multiplier")
    p.add_argument("--slippage-pct", type=float, default=1.0, help="Open slippage tolerance in percent")
    p.add_argument("--close-slippage-pct", type=float, default=2.0, help="Close slippage tolerance in percent")
    p.add_argument("--side", choices=["both", "long", "short"], default="both", help="Side for --quote-only")

    p.add_argument("--strategy", choices=["cycle", "noaa"], default="cycle", help="Signal strategy: diurnal 'cycle' (default) or legacy 'noaa'")
    p.add_argument("--cycle-sides", choices=["both", "long", "short"], default="both", help="Allowed sides in cycle strategy")
    p.add_argument("--short-start-bjt", type=int, default=23, help="Diurnal short open hour in Beijing Time (0-23, default 23 = 23:00 BJT)")
    p.add_argument("--short-end-bjt", type=int, default=10, help="Diurnal short close hour in Beijing Time (0-24, supports overnight wrap, default 10 = 10:00 BJT)")
    p.add_argument("--long-start-bjt", type=int, default=11, help="Diurnal long open hour in Beijing Time (0-23, default 11 = 11:00 BJT)")
    p.add_argument("--long-end-bjt", type=int, default=22, help="Diurnal long close hour in Beijing Time (0-24, default 22 = 22:00 BJT)")
    p.add_argument("--max-entry-delay-min", type=int, default=0, help="Max minutes after cycle window start to allow new entry (0 = unlimited)")
    p.add_argument("--auto", action="store_true", help="Skip interactive YES prompt in --live mode (for unattended overnight runs)")

    p.add_argument("--threshold", type=float, default=0.5, help="NOAA minus index threshold in nT (noaa strategy only)")
    p.add_argument("--hold-sec", type=int, default=300, help="Holding duration in seconds from seen_ms")
    p.add_argument("--max-cost-bp", type=float, default=150.0, help="Max estimated round-trip cost in bp")
    p.add_argument("--max-loss-usdc", type=float, default=2.0, help="Per-trade stop-loss in USDC")
    p.add_argument("--daily-loss-limit", type=float, default=5.0, help="Max UTC-day realized loss in USDC")
    p.add_argument("--daily-target-notional", type=float, default=150.0, help="Target UTC-day cumulative opened notional in USDC (e.g. 100-200)")
    p.add_argument("--daily-max-notional", type=float, default=200.0, help="Hard cap on UTC-day cumulative opened notional in USDC")
    p.add_argument("--continuous", action="store_true", help="Keep running across UTC days (idle after daily target until next UTC day)")
    p.add_argument("--max-trades", type=int, default=1, help="Max trades per run (default 1 = --once)")
    p.add_argument("--once", action="store_true", help="Explicitly cap run to 1 trade (same as --max-trades 1)")

    p.add_argument("--max-lag-ms", type=int, default=15_000, help="Max tick/signal lag in ms")
    p.add_argument("--max-poll-age-ms", type=int, default=90_000, help="Max age of last OK NOAA poll in ms")
    p.add_argument("--max-clock-skew-ms", type=int, default=5_000, help="Max local vs server clock skew in ms")
    p.add_argument("--quote-ttl-ms", type=int, default=15_000, help="Max age of quote during user confirmation in ms")
    p.add_argument("--poll-sec", type=float, default=1.0, help="Main loop sleep interval in seconds")
    p.add_argument("--snipe", action="store_true", help="Continuously watch thin liquidity and rapidly open/close or partial-unwind as soon as liquidity appears")
    p.add_argument("--snipe-poll-sec", type=float, default=2.0, help="Poll interval in seconds in --snipe mode (>= 1.0s to stay under 120 req/min rate limit)")
    p.add_argument("--allow-satellite", default="19", help="Expected GOES satellite number (empty to allow any)")

    p.add_argument("--sim-fee-bp", type=float, default=51.0, help="Simulated one-way fee in bp")
    p.add_argument("--sim-impact-bp", type=float, default=8.0, help="Simulated one-way impact in bp")
    p.add_argument("--reduce-slice-usdc", type=float, default=15.0, help="Target notional USDC per slow-reduce slice")
    p.add_argument("--reduce-interval-sec", type=int, default=120, help="Wait seconds between successful reduce slices")
    p.add_argument("--reduce-check-sec", type=int, default=20, help="Poll seconds when waiting for exit liquidity")
    p.add_argument("--max-exit-impact-bp", type=float, default=80.0, help="Max acceptable exit price impact in bp for slow reduce")
    p.add_argument("--reduce-min-notional", type=float, default=12.0, help="Remaining notional threshold to switch from adjust to full close")
    p.add_argument("--dry-run", action="store_true", help="Probe liquidity and print reduce plan without sending orders")
    p.add_argument("--verbose", action="store_true", help="Enable debug logging")
    return p


def validate_args(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    if args.once:
        args.max_trades = 1
    if not re.fullmatch(r"0x[0-9a-fA-F]{40}", args.address):
        parser.error("Invalid --address")
    if args.state_db.resolve() == args.db.resolve():
        parser.error("--state-db must be separate from --db")
    for name in ("margin", "leverage", "threshold", "max_cost_bp", "max_loss_usdc", "daily_loss_limit",
                 "daily_target_notional", "daily_max_notional",
                 "reduce_slice_usdc", "max_exit_impact_bp", "reduce_min_notional"):
        v = getattr(args, name)
        if not math.isfinite(v) or v <= 0:
            parser.error(f"--{name.replace('_', '-')} must be finite and > 0")
    if args.daily_max_notional < args.daily_target_notional:
        parser.error("--daily-max-notional must be >= --daily-target-notional")
    for name in ("slippage_pct", "close_slippage_pct"):
        v = getattr(args, name)
        if not math.isfinite(v) or not (0 <= v < 100):
            parser.error(f"--{name.replace('_', '-')} must be in [0, 100)")
    if args.hold_sec < 10 or args.max_trades < 1 or args.poll_sec <= 0 or args.snipe_poll_sec < 1.0 or args.reduce_interval_sec < 1 or args.reduce_check_sec < 1:
        parser.error("Invalid --hold-sec, --max-trades, --poll-sec, --snipe-poll-sec (>=1.0), or --reduce-* interval")
    if (
        not (0 <= args.short_start_bjt <= 23 and 0 <= args.short_end_bjt <= 24 and args.short_start_bjt != args.short_end_bjt)
        or not (0 <= args.long_start_bjt <= 23 and 0 <= args.long_end_bjt <= 24 and args.long_start_bjt != args.long_end_bjt)
    ):
        parser.error("Invalid BJT cycle hours: start in 0..23, end in 0..24, and start != end")


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    validate_args(args, parser)
    logger = setup_logging(args.log, verbose=args.verbose)
    store = TradeStore(args.state_db)
    reader = RecorderReader(args.db, args.address)

    trading_key = os.getenv("PERPCITY_TRADING_KEY")
    data_key = os.getenv("PERPCITY_API_KEY")

    try:
        if args.stats:
            logger.info("All-time stats: %s", store.all_time_stats())
            logger.info("Live today: %s", store.daily_stats("live"))
            logger.info("Sim today: %s", store.daily_stats("sim"))
            return 0

        if args.live or args.quote_only or args.close_position or args.reduce_position or args.reduce_all:
            if not trading_key:
                logger.error(
                    "PERPCITY_TRADING_KEY is required for --live / --quote-only / --close-position / --reduce-*. "
                    "Do not reuse the read-only PERPCITY_API_KEY."
                )
                return 1
            api: BotApiClient | None = BotApiClient(trading_key)
        else:
            key = trading_key or data_key
            api = BotApiClient(key) if key else None

        trader = MagnetoTrader(args, api, reader, store, logger)

        if args.check:
            return trader.run_check()
        if args.quote_only:
            return trader.run_quote_only()
        if args.close_position:
            return trader.manual_close(args.close_position)
        if args.reduce_position:
            return trader.run_reduce([str(args.reduce_position)])
        if args.reduce_all:
            return trader.run_reduce(None)
        return trader.run_loop()
    finally:
        store.close()


if __name__ == "__main__":
    raise SystemExit(main())
