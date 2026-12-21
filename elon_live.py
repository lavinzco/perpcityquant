"""Single-file ELON-POSTS live & simulated trading script for Perp City.

Designed for compliant, real-signal directional trading (long-only) with
transparent cost-per-volume tracking, real holding periods, cooldowns, and
strict risk guardrails. Default mode is read-only/simulation. Live trading
requires --live and PERPCITY_TRADING_KEY, and asks for confirmation unless
--auto is explicitly passed. Does not modify focus.py or perpcity.sqlite.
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
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

API_BASE = "https://bot-api.perp.city"
TICKER = "ELON-POSTS"
DEFAULT_ADDRESS = "0x1dbfa6c12f242ed8c43f1ba4ac20f7f7f72ae621"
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


def is_in_rollover_window(ts_ms: int, guard_min: int) -> bool:
    """Return True if ts_ms is within +/- guard_min of Friday 12:00 America/New_York."""
    if guard_min <= 0:
        return False
    dt_utc = datetime.fromtimestamp(ts_ms / 1000, timezone.utc)
    try:
        ny = dt_utc.astimezone(ZoneInfo("America/New_York"))
    except ZoneInfoNotFoundError:
        # Fallback when Windows lacks tzdata: conservative EST (UTC-5) and EDT (UTC-4) check.
        for offset_h in (-5, -4):
            approx = dt_utc.astimezone(timezone(timedelta(hours=offset_h)))
            if approx.weekday() == 4:
                noon = approx.replace(hour=12, minute=0, second=0, microsecond=0)
                if abs((approx - noon).total_seconds()) <= guard_min * 60:
                    return True
        return False
    if ny.weekday() != 4:  # 4 = Friday
        return False
    noon = ny.replace(hour=12, minute=0, second=0, microsecond=0)
    return abs((ny - noon).total_seconds()) <= guard_min * 60


def setup_logging(log_path: Path, verbose: bool = False) -> logging.Logger:
    logger = logging.getLogger("elon_live")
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
            "User-Agent": "ElonLive/1.0",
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
class PostBatch:
    seen_ms: int
    posts: int
    min_imported_ms: int | None
    min_created_ms: int | None
    event_ids: tuple[str, ...]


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
            obs = conn.execute(
                "SELECT event_id, event_ms, imported_ms, seen_ms FROM observations "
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

    def new_post_batches(self, after_seen_ms: int) -> list[PostBatch]:
        conn = self._connect()
        try:
            conn.execute("BEGIN")
            rows = conn.execute(
                "SELECT seen_ms, event_id, event_ms, imported_ms FROM observations "
                "WHERE ticker=? AND bootstrap=0 AND seen_ms>? "
                "ORDER BY seen_ms ASC, event_ms ASC",
                (TICKER, after_seen_ms),
            ).fetchall()
            conn.rollback()
        finally:
            conn.close()

        grouped: dict[int, list[tuple[str, int | None, int | None]]] = {}
        for seen_ms, event_id, event_ms, imported_ms in rows:
            grouped.setdefault(int(seen_ms), []).append(
                (str(event_id), parse_int(event_ms), parse_int(imported_ms))
            )

        batches: list[PostBatch] = []
        for seen_ms in sorted(grouped):
            items = grouped[seen_ms]
            imports = [x[2] for x in items if x[2] is not None]
            createds = [x[1] for x in items if x[1] is not None]
            batches.append(
                PostBatch(
                    seen_ms=seen_ms,
                    posts=len(items),
                    min_imported_ms=min(imports) if imports else None,
                    min_created_ms=min(createds) if createds else None,
                    event_ids=tuple(x[0] for x in items),
                )
            )
        return batches

    def recent_index_history(self, since_ms: int, until_ms: int) -> list[tuple[int, float]]:
        conn = self._connect()
        try:
            conn.execute("BEGIN")
            rows = conn.execute(
                "SELECT f.received_ms, s.idx FROM focus_ticks f "
                "JOIN samples s ON s.id=f.sample_id AND f.address=s.address "
                "WHERE f.ticker=? AND f.address=? AND f.received_ms>=? AND f.received_ms<=? "
                "ORDER BY f.received_ms ASC",
                (TICKER, self.address, since_ms, until_ms),
            ).fetchall()
            conn.rollback()
        finally:
            conn.close()
        out: list[tuple[int, float]] = []
        for ts, idx in rows:
            val = parse_float(idx)
            if val is not None and val > 0:
                out.append((int(ts), val))
        return out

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
# Signal Evaluation (Long-only: XTracker Post + Optional Basis/Carry)
# ---------------------------------------------------------------------------

@dataclass
class SignalDecision:
    accepted: bool
    reason: str
    trigger: str  # "post" | "basis_carry"
    posts: int = 0
    basis_discount_bp: float | None = None
    ref_idx: float | None = None


def evaluate_post_signal(
    batch: PostBatch,
    tick: MarketTick | None,
    idx_history: list[tuple[int, float]],
    *,
    now_t: int,
    startup_ms: int,
    profile: str,
    max_lag_ms: int,
    max_import_lag_ms: int = 60_000,
    max_created_lag_ms: int = 600_000,
    priced_in_jump: float = 0.5,
) -> SignalDecision:
    if batch.seen_ms < startup_ms:
        return SignalDecision(False, "pre_startup_signal", "post", posts=batch.posts)
    if (now_t - batch.seen_ms) > max_lag_ms:
        return SignalDecision(False, "stale_signal_wall", "post", posts=batch.posts)
    if batch.min_imported_ms is None or batch.min_created_ms is None:
        return SignalDecision(False, "missing_post_timestamps", "post", posts=batch.posts)
    if not (batch.min_created_ms <= batch.min_imported_ms <= batch.seen_ms):
        return SignalDecision(False, "invalid_post_timestamps", "post", posts=batch.posts)
    if (batch.seen_ms - batch.min_imported_ms) > max_import_lag_ms:
        return SignalDecision(False, "old_import", "post", posts=batch.posts)
    if (batch.seen_ms - batch.min_created_ms) > max_created_lag_ms:
        return SignalDecision(False, "old_post", "post", posts=batch.posts)

    if tick is None:
        return SignalDecision(False, "missing_tick", "post", posts=batch.posts)
    tick_lag = batch.seen_ms - tick.received_ms
    if tick_lag < 0 or tick_lag > max_lag_ms:
        return SignalDecision(False, "stale_tick", "post", posts=batch.posts)
    if tick.funding_rate is None or tick.funding_usd is None:
        return SignalDecision(False, "missing_funding", "post", posts=batch.posts)

    # Check if the index already jumped > 0.5 since XTracker imported the post.
    before = [r for r in idx_history if r[0] <= batch.min_imported_ms]
    if not before or (batch.min_imported_ms - before[-1][0]) > max_lag_ms:
        return SignalDecision(False, "no_index_reference", "post", posts=batch.posts)
    ref_idx = before[-1][1]
    if any((x - ref_idx) > priced_in_jump for ts, x in idx_history if ts >= batch.min_imported_ms):
        return SignalDecision(False, "priced_in", "post", posts=batch.posts, ref_idx=ref_idx)

    basis_disc_bp = (tick.idx - tick.spot) / tick.idx * 1e4
    basis_ok = tick.spot < tick.idx
    funding_ok = tick.funding_rate < 0 and tick.funding_usd < 0

    if profile == "strict":
        if not basis_ok:
            return SignalDecision(
                False, "basis_filter", "post", posts=batch.posts, basis_discount_bp=basis_disc_bp, ref_idx=ref_idx
            )
        if not funding_ok:
            return SignalDecision(
                False, "funding_filter", "post", posts=batch.posts, basis_discount_bp=basis_disc_bp, ref_idx=ref_idx
            )
    else:
        # "volume" profile: require at least one favorable structural tail-wind (discount OR negative funding).
        if not (basis_ok or funding_ok):
            return SignalDecision(
                False, "no_basis_or_funding_edge", "post", posts=batch.posts, basis_discount_bp=basis_disc_bp, ref_idx=ref_idx
            )

    return SignalDecision(
        True, "accepted", "post", posts=batch.posts, basis_discount_bp=basis_disc_bp, ref_idx=ref_idx
    )


def evaluate_basis_carry_signal(
    tick: MarketTick | None,
    *,
    now_t: int,
    max_lag_ms: int,
    min_basis_bp: float,
) -> SignalDecision:
    if tick is None:
        return SignalDecision(False, "missing_tick", "basis_carry")
    if (now_t - tick.received_ms) > max_lag_ms:
        return SignalDecision(False, "stale_tick", "basis_carry")
    if tick.funding_rate is None or tick.funding_usd is None:
        return SignalDecision(False, "missing_funding", "basis_carry")

    basis_disc_bp = (tick.idx - tick.spot) / tick.idx * 1e4
    if basis_disc_bp < min_basis_bp:
        return SignalDecision(False, "basis_below_min", "basis_carry", basis_discount_bp=basis_disc_bp)
    if not (tick.funding_rate < 0 and tick.funding_usd < 0):
        return SignalDecision(False, "funding_not_favorable", "basis_carry", basis_discount_bp=basis_disc_bp)
    return SignalDecision(True, "accepted", "basis_carry", basis_discount_bp=basis_disc_bp)


# ---------------------------------------------------------------------------
# Quote Analysis (using verified Perp City /trade/quote fields)
# ---------------------------------------------------------------------------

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
    exceeds_liquidity: bool
    fill_price: float | None
    effective_fill_price: float | None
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
    cost_per_1k_vol_usdc: float | None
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
    exceeds_liquidity = bool(raw.get("exceeds_liquidity"))

    min_margin = _pick_float(raw, "min_margin")
    max_margin = _pick_float(raw, "max_margin")
    max_notional = _pick_float(raw, "max_notional")
    perp_delta = _pick_float(raw, "perp_delta", "size", "units")
    fill_price = _pick_float(raw, "fill_price", "avg_fill_price", "execution_price", "entry_price", "price")
    effective_fill_price = _pick_float(raw, "effective_fill_price")
    ref_spot = spot_price or _pick_float(raw, "spot_price", "mark_price", "current_price")

    opening_fee_usdc = _pick_float(raw, "opening_fee", "open_fee", "fee_usd", "fee_usdc", "total_fee", "fee")
    if opening_fee_usdc is None:
        usd_delta = _pick_float(raw, "usd_delta")
        eff_usd_delta = _pick_float(raw, "effective_usd_delta")
        if usd_delta is not None and eff_usd_delta is not None:
            opening_fee_usdc = abs(eff_usd_delta - usd_delta) / 1e6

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
    cost_per_1k_vol: float | None = None
    if entry_fee_bp is not None and entry_impact_bp is not None:
        est_round_trip_bp = 2.0 * max(entry_fee_bp, 0.0) + 2.0 * max(entry_impact_bp, 0.0)
        est_round_trip_usdc = notional * est_round_trip_bp / 1e4
        # Round-trip volume = 2 * notional, so cost per 1000 USDC volume = est_round_trip_usdc / (2 * notional) * 1000.
        if notional > 0:
            cost_per_1k_vol = (est_round_trip_usdc / (2.0 * notional)) * 1000.0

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
        exceeds_liquidity=exceeds_liquidity,
        fill_price=fill_price,
        effective_fill_price=effective_fill_price,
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
        cost_per_1k_vol_usdc=cost_per_1k_vol,
        worst_case_loss_usdc=worst_case_loss,
        raw=raw,
    )


def format_quote_summary(qa: QuoteAnalysis) -> str:
    return "\n".join(
        [
            f"Quote [LONG] ok={qa.ok} ({qa.reason})",
            f"  margin={qa.margin:.2f} USDC, leverage={qa.leverage:.2f}x, notional={qa.notional:.2f} USDC (RT vol={2*qa.notional:.2f} USDC), slippage={qa.slippage_pct:.2f}%",
            f"  simulation={qa.simulation}, would_revert={qa.would_revert}, exceeds_liquidity={qa.exceeds_liquidity}",
            f"  spot={qa.spot_price}, fill_price={qa.fill_price}, effective_fill_price={qa.effective_fill_price}",
            f"  bounds: min_margin={qa.min_margin}, max_margin={qa.max_margin}, max_notional={qa.max_notional}",
            f"  entry_fee={qa.opening_fee_usdc} USDC ({qa.entry_fee_bp} bp), entry_impact={qa.entry_impact_bp} bp",
            f"  est_round_trip={qa.est_round_trip_bp} bp ({qa.est_round_trip_usdc} USDC) | cost_per_1k_vol={qa.cost_per_1k_vol_usdc} USDC [excl. gas/util]",
            f"  worst_case_loss_assumption={qa.worst_case_loss_usdc:.4f} USDC",
        ]
    )


# ---------------------------------------------------------------------------
# State & Trade Persistence (elon_live.sqlite)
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
                decision TEXT NOT NULL,
                reason TEXT,
                created_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS signals(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                seen_ms INTEGER NOT NULL,
                trigger TEXT NOT NULL,
                posts INTEGER NOT NULL,
                event_ids TEXT,
                spot REAL,
                idx REAL,
                basis_discount_bp REAL,
                funding_rate REAL,
                funding_usd REAL,
                decision TEXT NOT NULL,
                reason TEXT,
                created_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS quotes(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                signal_id INTEGER,
                mode TEXT NOT NULL,
                margin REAL NOT NULL,
                leverage REAL NOT NULL,
                notional REAL NOT NULL,
                slippage_pct REAL NOT NULL,
                ok INTEGER NOT NULL,
                reject_reason TEXT,
                fill_price REAL,
                est_fee_bp REAL,
                est_impact_bp REAL,
                est_round_trip_bp REAL,
                cost_per_1k_vol_usdc REAL,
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
                created_ms INTEGER NOT NULL,
                updated_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS positions(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                mode TEXT NOT NULL,
                trigger TEXT NOT NULL,
                position_id TEXT,
                open_idempotency_key TEXT UNIQUE,
                close_idempotency_key TEXT,
                signal_id INTEGER,
                margin REAL NOT NULL,
                leverage REAL NOT NULL,
                notional REAL NOT NULL,
                volume_usdc REAL NOT NULL,
                perp_delta REAL,
                entry_price REAL,
                exit_price REAL,
                open_tx_hash TEXT,
                close_tx_hash TEXT,
                opened_ms INTEGER NOT NULL,
                min_exit_ms INTEGER NOT NULL,
                deadline_ms INTEGER NOT NULL,
                closed_ms INTEGER,
                close_reason TEXT,
                status TEXT NOT NULL,
                est_fee_usdc REAL,
                realized_pnl_usdc REAL,
                est_pnl_usdc REAL,
                settlement_status TEXT DEFAULT 'open',
                open_raw_json TEXT,
                close_raw_json TEXT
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
                is_confirmed INTEGER NOT NULL,
                source TEXT NOT NULL,
                raw_json TEXT
            );
            """
        )
        self._migrate_columns()

    def _migrate_columns(self) -> None:
        with self.conn:
            existing = {r["name"] for r in self.conn.execute("PRAGMA table_info(positions)").fetchall()}
            for col, col_type in (("est_pnl_usdc", "REAL"), ("settlement_status", "TEXT DEFAULT 'open'")):
                if col not in existing:
                    self.conn.execute(f"ALTER TABLE positions ADD COLUMN {col} {col_type}")

    def close(self) -> None:
        self.conn.close()

    def get_meta(self, key: str, default: str | None = None) -> str | None:
        row = self.conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row["value"] if row else default

    def set_meta(self, key: str, value: str) -> None:
        with self.conn:
            self.conn.execute("INSERT OR REPLACE INTO meta(key, value) VALUES(?, ?)", (key, value))

    def any_event_processed(self, event_ids: tuple[str, ...]) -> bool:
        if not event_ids:
            return False
        placeholders = ",".join("?" for _ in event_ids)
        row = self.conn.execute(
            f"SELECT 1 FROM processed_events WHERE event_id IN ({placeholders}) LIMIT 1",
            event_ids,
        ).fetchone()
        return row is not None

    def mark_events_processed(
        self, event_ids: tuple[str, ...], seen_ms: int, decision: str, reason: str
    ) -> None:
        t = now_ms()
        with self.conn:
            for eid in event_ids:
                self.conn.execute(
                    "INSERT OR IGNORE INTO processed_events VALUES(?,?,?,?,?)",
                    (eid, seen_ms, decision, reason, t),
                )

    def record_signal(
        self,
        seen_ms: int,
        event_ids: tuple[str, ...],
        tick: MarketTick | None,
        dec: SignalDecision,
    ) -> int:
        with self.conn:
            cur = self.conn.execute(
                "INSERT INTO signals(seen_ms,trigger,posts,event_ids,spot,idx,basis_discount_bp,"
                "funding_rate,funding_usd,decision,reason,created_ms) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    seen_ms,
                    dec.trigger,
                    dec.posts,
                    ",".join(event_ids) if event_ids else None,
                    tick.spot if tick else None,
                    tick.idx if tick else None,
                    dec.basis_discount_bp,
                    tick.funding_rate if tick else None,
                    tick.funding_usd if tick else None,
                    "accepted" if dec.accepted else "rejected",
                    dec.reason,
                    now_ms(),
                ),
            )
            return int(cur.lastrowid)

    def record_quote(self, signal_id: int | None, mode: str, qa: QuoteAnalysis) -> int:
        with self.conn:
            cur = self.conn.execute(
                "INSERT INTO quotes(signal_id,mode,margin,leverage,notional,slippage_pct,ok,"
                "reject_reason,fill_price,est_fee_bp,est_impact_bp,est_round_trip_bp,"
                "cost_per_1k_vol_usdc,raw_json,created_ms) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    signal_id,
                    mode,
                    qa.margin,
                    qa.leverage,
                    qa.notional,
                    qa.slippage_pct,
                    int(qa.ok),
                    None if qa.ok else qa.reason,
                    qa.fill_price,
                    qa.entry_fee_bp,
                    qa.entry_impact_bp,
                    qa.est_round_trip_bp,
                    qa.cost_per_1k_vol_usdc,
                    json.dumps(qa.raw, ensure_ascii=False, separators=(",", ":")),
                    now_ms(),
                ),
            )
            return int(cur.lastrowid)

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
    ) -> None:
        t = now_ms()
        with self.conn:
            self.conn.execute(
                "INSERT INTO intents(idempotency_key,action,mode,signal_id,position_id,perp_address,"
                "request_json,status,created_ms,updated_ms) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (
                    idempotency_key,
                    action,
                    mode,
                    signal_id,
                    position_id,
                    perp_address,
                    json.dumps(request_payload, separators=(",", ":")),
                    "created",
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

    def last_closed_ms(self, mode: str) -> int | None:
        row = self.conn.execute(
            "SELECT max(closed_ms) AS m FROM positions WHERE mode=? AND status='closed'",
            (mode,),
        ).fetchone()
        return int(row["m"]) if row and row["m"] is not None else None

    def create_position(
        self,
        *,
        mode: str,
        trigger: str,
        position_id: str | None,
        open_idempotency_key: str,
        signal_id: int | None,
        margin: float,
        leverage: float,
        perp_delta: float | None,
        entry_price: float | None,
        open_tx_hash: str | None,
        opened_ms: int,
        min_exit_ms: int,
        deadline_ms: int,
        est_fee_usdc: float | None,
        open_raw: Any = None,
    ) -> int:
        notional = margin * leverage
        with self.conn:
            cur = self.conn.execute(
                "INSERT INTO positions(mode,trigger,position_id,open_idempotency_key,signal_id,"
                "margin,leverage,notional,volume_usdc,perp_delta,entry_price,open_tx_hash,"
                "opened_ms,min_exit_ms,deadline_ms,status,est_fee_usdc,open_raw_json) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    mode,
                    trigger,
                    position_id,
                    open_idempotency_key,
                    signal_id,
                    margin,
                    leverage,
                    notional,
                    notional,  # Open leg volume; becomes 2*notional on close.
                    perp_delta,
                    entry_price,
                    open_tx_hash,
                    opened_ms,
                    min_exit_ms,
                    deadline_ms,
                    "open",
                    est_fee_usdc,
                    json.dumps(open_raw, ensure_ascii=False, separators=(",", ":")) if open_raw is not None else None,
                ),
            )
            return int(cur.lastrowid)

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
                "UPDATE positions SET status=?, settlement_status=?, volume_usdc=notional*2.0, close_reason=?, "
                "exit_price=?, close_tx_hash=COALESCE(?, close_tx_hash), closed_ms=?, "
                "realized_pnl_usdc=?, est_pnl_usdc=COALESCE(?, est_pnl_usdc), "
                "close_raw_json=COALESCE(?, close_raw_json) WHERE id=?",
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
                    self.conn.execute(
                        "INSERT INTO settlements(settlement_key,mode,position_id,execution_id,action,"
                        "settled_ms,realized_pnl_usdc,est_pnl_usdc,fee_usdc,funding_usdc,"
                        "is_confirmed,source,raw_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?) "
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
                            1,
                            "close",
                            json.dumps(close_raw, ensure_ascii=False, separators=(",", ":")) if close_raw is not None else None,
                        ),
                    )
                else:
                    self.conn.execute(
                        "INSERT OR IGNORE INTO settlements(settlement_key,mode,position_id,execution_id,action,"
                        "settled_ms,realized_pnl_usdc,est_pnl_usdc,fee_usdc,funding_usdc,"
                        "is_confirmed,source,raw_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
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
                            0,
                            "pending_close",
                            json.dumps(close_raw, ensure_ascii=False, separators=(",", ":")) if close_raw is not None else None,
                        ),
                    )

    def stats(
        self, mode: str | None = None, since_ms: int | None = None, until_ms: int | None = None
    ) -> dict[str, Any]:
        """Return stats: opened exposure by opened_ms, realized PnL by settlements.settled_ms."""
        p_clauses: list[str] = []
        p_params: list[Any] = []
        s_clauses: list[str] = []
        s_params: list[Any] = []
        if mode is not None:
            p_clauses.append("mode=?")
            p_params.append(mode)
            s_clauses.append("mode=?")
            s_params.append(mode)
        if since_ms is not None:
            p_clauses.append("opened_ms>=?")
            p_params.append(since_ms)
            s_clauses.append("settled_ms>=?")
            s_params.append(since_ms)
        if until_ms is not None:
            p_clauses.append("opened_ms<?")
            p_params.append(until_ms)
            s_clauses.append("settled_ms<?")
            s_params.append(until_ms)
        p_where = ("WHERE " + " AND ".join(p_clauses)) if p_clauses else ""
        s_where = ("WHERE " + " AND ".join(s_clauses)) if s_clauses else ""

        rows = self.conn.execute(
            f"SELECT status, notional, volume_usdc, est_fee_usdc FROM positions {p_where}",
            p_params,
        ).fetchall()
        sett_rows = self.conn.execute(
            f"SELECT realized_pnl_usdc, is_confirmed FROM settlements {s_where}",
            s_params,
        ).fetchall()
        confirmed_pnls = [
            r["realized_pnl_usdc"]
            for r in sett_rows
            if r["is_confirmed"] == 1 and r["realized_pnl_usdc"] is not None
        ]
        pending_pos = self.conn.execute(
            "SELECT count(*) AS c FROM positions WHERE status='pending_settlement'"
            + (" AND mode=?" if mode is not None else ""),
            (mode,) if mode is not None else (),
        ).fetchone()["c"]
        unconfirmed_sett = self.conn.execute(
            "SELECT count(*) AS c FROM settlements WHERE is_confirmed=0"
            + (" AND mode=?" if mode is not None else ""),
            (mode,) if mode is not None else (),
        ).fetchone()["c"]
        opened_notional = sum(r["notional"] or 0.0 for r in rows)
        total_vol = sum(r["volume_usdc"] or 0.0 for r in rows)
        realized = sum(confirmed_pnls)
        wear_per_1k = (-realized / total_vol * 1000.0) if total_vol > 0 else None
        return {
            "trades": len(rows),
            "open": sum(1 for r in rows if r["status"] in ("open", "closing", "verifying")),
            "closed": len(confirmed_pnls),
            "wins": sum(1 for x in confirmed_pnls if x > 0),
            "losses": sum(1 for x in confirmed_pnls if x < 0),
            "opened_notional_usdc": round(opened_notional, 2),
            "total_volume_usdc": round(total_vol, 2),
            "realized_pnl_usdc": round(realized, 4),
            "est_fees_usdc": round(sum(r["est_fee_usdc"] or 0.0 for r in rows), 4),
            "net_wear_per_1k_vol_usdc": round(wear_per_1k, 4) if wear_per_1k is not None else None,
            "unconfirmed_settlements": int(pending_pos) + int(unconfirmed_sett),
        }


# ---------------------------------------------------------------------------
# Engine: Check, Multi-Size Quote, Reconcile, Sim & Live Execution
# ---------------------------------------------------------------------------

class ElonTrader:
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

    def _default_confirm(self, prompt: str) -> bool:
        if self.args.auto:
            return True
        if not sys.stdin.isatty():
            self.log.error("Non-interactive terminal without --auto: refusing live order")
            return False
        print("\n" + "=" * 72)
        print(prompt)
        print("=" * 72)
        ans = input("Type 'YES' to submit this LIVE order (anything else cancels): ").strip()
        return ans == "YES"

    def verify_clock_skew(self) -> int | None:
        if not self.api:
            return None
        t0 = now_ms()
        resp = self.api.get_time()
        t1 = now_ms()
        server_ms = parse_int(resp.get("server_time_ms"))
        if server_ms is None:
            return None
        skew = abs(((t0 + t1) // 2) - server_ms)
        self.log.info("Clock check: server=%d skew=%dms", server_ms, skew)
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
            "Key: name=%s scopes=%s can_trade=%s trading_address=%s status=%s",
            key_info.get("name"),
            sorted(scopes),
            can_trade,
            trading_addr,
            me.get("trading_status"),
        )

        detail = self.api.get_market(self.address)
        market = detail.get("market") or {}
        live = detail.get("live") or {}
        if (market.get("perp_address") or "").lower() != self.address:
            raise RuntimeError(f"Market address mismatch: {market.get('perp_address')} != {self.address}")
        if (market.get("ticker") or "").upper() != TICKER:
            raise RuntimeError(f"Market ticker mismatch: {market.get('ticker')} != {TICKER}")

        self.log.info(
            "Market verified: %s (%s) spot=%s index=%s funding_rate=%s funding_usd=%s",
            market.get("ticker"),
            self.address,
            live.get("spot_price") or live.get("mark_price"),
            live.get("index_price"),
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

        if require_trade_scope and ("trade" not in scopes or not can_trade or not trading_addr):
            raise RuntimeError(
                "Trading key lacks 'trade' scope or binding. Pair via `npx -y @strobelabs/perpcity-cli login`."
            )

        positions: list[dict[str, Any]] = []
        executions: list[dict[str, Any]] = []
        if trading_addr:
            try:
                positions = (self.api.get_positions(perp_address=self.address, is_open=True).get("items")) or []
                self.log.info("Open %s positions on exchange: %d", TICKER, len(positions))
            except ApiError as exc:
                self.log.warning("Could not query /me/positions: %s", exc)
        if "trade" in scopes:
            try:
                executions = (self.api.get_executions(limit=10).get("items")) or []
                self.log.info("Recent executions: %d", len(executions))
            except ApiError as exc:
                self.log.warning("Could not query /trade/executions: %s", exc)

        return {"me": me, "market": market, "live": live, "positions": positions, "executions": executions}

    def run_check(self) -> int:
        db_info = self.reader.health()
        if not db_info["exists"]:
            self.log.warning("Recorder DB not found at %s", db_info["path"])
        else:
            t = now_ms()
            self.log.info("Recorder DB: %s", db_info["path"])
            if db_info["last_ok_poll"]:
                p = db_info["last_ok_poll"]
                self.log.info("  XTracker last OK poll: %s (age %.1fs, n=%s, added=%s)", utc_iso(p[1]), (t - p[1]) / 1000, p[2], p[3])
            if db_info["last_obs"]:
                o = db_info["last_obs"]
                self.log.info("  Latest post: id=%s seen=%s (age %.1fs)", o[0], utc_iso(o[3]), (t - o[3]) / 1000)
            if db_info["last_tick"]:
                tk = db_info["last_tick"]
                self.log.info("  Latest tick: %s (age %.1fs) spot=%s idx=%s rate=%s usd=%s", utc_iso(tk[0]), (t - tk[0]) / 1000, tk[1], tk[2], tk[3], tk[4])

        if self.api:
            try:
                info = self.verify_market_and_account(require_trade_scope=False)
                for p in info["positions"]:
                    self.log.warning("  OPEN POSITION id=%s is_long=%s margin=%s upnl=%s", p.get("id"), p.get("is_long"), p.get("margin"), p.get("unrealized_pnl"))
            except (ApiError, RuntimeError) as exc:
                self.log.error("API check failed: %s", exc)
                return 1
        else:
            self.log.warning("No API key set; skipped API check.")

        self.log.info("Local stats: %s", self.store.stats())
        return 0

    def run_quote_only(self) -> int:
        info = self.verify_market_and_account(require_trade_scope=True)
        spot = parse_float(info["live"].get("spot_price") or info["live"].get("mark_price"))
        assert self.api is not None

        if self.args.quote_sizes:
            sizes = [float(x.strip()) for x in self.args.quote_sizes.split(",") if x.strip()]
            tiers = [(s / self.args.leverage, self.args.leverage) for s in sizes]
        else:
            tiers = [(self.args.margin, self.args.leverage)]

        exit_code = 0
        self.log.info(
            "%-8s %-6s %-8s %-6s %-8s %-9s %-9s %-11s %-12s %s",
            "margin", "lev", "notional", "ok", "fee_bp", "impact_bp", "rt_bp", "cost/1kVol", "max_notional", "reason",
        )
        for m, lev in tiers:
            try:
                raw = self.api.quote_open(self.address, True, m, lev, self.args.slippage_pct)
                qa = analyze_quote(
                    raw,
                    is_long=True,
                    margin=m,
                    leverage=lev,
                    slippage_pct=self.args.slippage_pct,
                    spot_price=spot,
                    max_cost_bp=self.args.max_cost_bp,
                    max_loss_usdc=self.args.max_loss_usdc,
                )
                self.store.record_quote(None, "quote_only", qa)
                self.log.info(
                    "%-8.2f %-6.2f %-8.2f %-6s %-8s %-9s %-9s %-11s %-12s %s",
                    m,
                    lev,
                    m * lev,
                    qa.ok,
                    f"{qa.entry_fee_bp:.2f}" if qa.entry_fee_bp is not None else "n/a",
                    f"{qa.entry_impact_bp:.2f}" if qa.entry_impact_bp is not None else "n/a",
                    f"{qa.est_round_trip_bp:.2f}" if qa.est_round_trip_bp is not None else "n/a",
                    f"{qa.cost_per_1k_vol_usdc:.3f}" if qa.cost_per_1k_vol_usdc is not None else "n/a",
                    f"{qa.max_notional:.2f}" if qa.max_notional is not None else "n/a",
                    qa.reason,
                )
                if len(tiers) == 1:
                    self.log.info("\n%s", format_quote_summary(qa))
                    self.log.info("Raw quote JSON: %s", json.dumps(raw, ensure_ascii=False))
                if not qa.ok:
                    exit_code = 2
            except ApiError as exc:
                self.log.error("Quote failed (margin=%.2f lev=%.2f): %s", m, lev, exc)
                exit_code = 1
        return exit_code

    # -- Live Reconciliation -----------------------------------------------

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
    def _extract_settlement(closed_pos: dict[str, Any] | None, ex: dict[str, Any] | None) -> dict[str, Any]:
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

    def reconcile_live(self) -> bool:
        if not self.api:
            self.halted_reason = "missing_api_client"
            return False

        try:
            exch_positions, open_complete = self.api.get_all_positions(perp_address=self.address, is_open=True)
        except ApiError as exc:
            self.log.warning("Reconcile failed to query open positions: %s (preserving local state)", exc)
            return False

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
                    self._ensure_position_from_execution(intent, ex, matched_pos)
                elif intent["action"] == "close" and st == "succeeded":
                    pos = self.store.get_open_position("live")
                    if pos and (pos["close_idempotency_key"] == ikey or str(pos["position_id"]) == str(intent["position_id"])):
                        self._finalize_closed_live_position(pos, ex, close_reason="reconciled_close")
                elif st in ("pending", "unknown"):
                    self.log.warning("Intent %s still %s on exchange; blocking new opens", ikey, st)
                    return False
            elif intent["status"] == "created":
                self.store.update_intent(ikey, status="failed", error="never_sent_before_restart")
            elif intent["action"] == "open_taker" and intent["position_id"]:
                matched_pos = next(
                    (p for p in exch_positions if self._position_matches_account(p, str(intent["position_id"]))),
                    None,
                )
                if matched_pos is not None:
                    self._ensure_position_from_execution(intent, {"position_id": intent["position_id"]}, matched_pos)
            else:
                self.log.warning("Intent %s (%s) not yet visible in /trade/executions; refusing loose claim", ikey, intent["status"])

        for ppos in self.store.get_pending_settlement_positions("live"):
            self._finalize_closed_live_position(ppos, None, close_reason=ppos["close_reason"] or "reconciled_settlement")

        local_pos = self.store.get_open_position("live")
        if not open_complete:
            if local_pos is not None and local_pos["status"] != "verifying":
                self.store.mark_position_status(local_pos["id"], "verifying")
            return False

        if local_pos is None and exch_positions:
            ids = [str(p.get("id")) for p in exch_positions]
            self.halted_reason = f"unknown_open_positions:{','.join(ids)}"
            self.log.error("HALT: Found untracked/manual open %s position(s): %s. Will NOT auto-claim or auto-close.", TICKER, ids)
            return False

        if local_pos is not None:
            pid = local_pos["position_id"]
            if any(self._position_matches_account(p, pid) for p in exch_positions):
                if local_pos["status"] == "verifying":
                    self.store.mark_position_status(local_pos["id"], "open")
                return False
            try:
                closed_items, closed_complete = self.api.get_all_positions(perp_address=self.address, is_open=False)
            except ApiError as exc:
                self.store.mark_position_status(local_pos["id"], "verifying")
                self.log.warning("Failed to query closed history for pos %s: %s", pid, exc)
                return False
            closed_match = next(
                (p for p in closed_items if self._position_matches_account(p, pid) and self._has_explicit_close_evidence(p)),
                None,
            )
            if closed_match is None:
                if local_pos["status"] != "verifying":
                    self.store.mark_position_status(local_pos["id"], "verifying")
                self.log.warning("Position %s missing from open & closed pages (closed_complete=%s); staying verifying", pid, closed_complete)
                return False
            reason = "liquidated" if closed_match.get("was_liquidated") else "closed_on_exchange"
            self._finalize_closed_live_position(local_pos, None, close_reason=reason, closed_pos=closed_match)
            return self.store.get_open_position("live") is None and not self.store.get_pending_settlement_positions("live")

        if self.store.unresolved_intents("live") or self.store.get_pending_settlement_positions("live"):
            return False
        return self.halted_reason is None

    def _ensure_position_from_execution(
        self, intent: sqlite3.Row, ex: dict[str, Any], exch_pos: dict[str, Any] | None = None
    ) -> None:
        if self.store.get_open_position("live") is not None:
            return
        req = json.loads(intent["request_json"])
        pid = str(ex["position_id"]) if ex.get("position_id") is not None else None
        if not pid:
            return
        opened = intent["created_ms"]
        if exch_pos and exch_pos.get("open_timestamp"):
            ts = parse_int(exch_pos.get("open_timestamp"))
            if ts:
                opened = ts * 1000 if ts < 10**12 else ts
        self.store.create_position(
            mode="live",
            trigger="recovered",
            position_id=pid,
            open_idempotency_key=intent["idempotency_key"],
            signal_id=intent["signal_id"],
            margin=(parse_float(exch_pos.get("margin")) if exch_pos else None) or float(req["margin"]),
            leverage=float(req["leverage"]),
            perp_delta=parse_float(exch_pos.get("perp_delta")) if exch_pos else None,
            entry_price=decode_x96_price(exch_pos.get("avg_entry_amm_price_x96")) if exch_pos else None,
            open_tx_hash=ex.get("tx_hash") or intent["tx_hash"],
            opened_ms=opened,
            min_exit_ms=opened + self.args.min_hold_sec * 1000,
            deadline_ms=opened + self.args.hold_sec * 1000,
            est_fee_usdc=None,
            open_raw={"execution": ex, "position": exch_pos},
        )
        self.session_trades = max(self.session_trades, 1)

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
                self.log.error("Position %s still open after close execution!", pid)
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
            self.store.mark_position_status(pos["id"], "verifying")
            self.log.warning("Close for pos %s not yet reflected in closed history; staying verifying", pid)
            return

        if closed_pos.get("was_liquidated"):
            close_reason = "liquidated"
        sett = self._extract_settlement(closed_pos, ex)
        exit_price = parse_float(closed_pos.get("spot_price"))
        exec_id = parse_int(ex.get("id")) if isinstance(ex, dict) else None
        self.store.mark_position_closed(
            pos["id"],
            close_reason=close_reason,
            exit_price=exit_price,
            close_tx_hash=ex.get("tx_hash") if isinstance(ex, dict) else None,
            realized_pnl_usdc=sett["realized_pnl_usdc"],
            est_pnl_usdc=sett["est_pnl_usdc"],
            settled_ms=sett["settled_ms"],
            settlement_confirmed=sett["confirmed"],
            settlement_key=f"pos:{pid}:close",
            execution_id=exec_id,
            fee_usdc=sett["fee_usdc"],
            funding_usdc=sett["funding_usdc"],
            close_raw={"execution": ex, "position": closed_pos},
        )
        self.log.info(
            "CLOSED LIVE pos=%s reason=%s confirmed=%s vol=%.2f USDC realized_pnl=%s (est=%s)",
            pid,
            close_reason,
            sett["confirmed"],
            pos["notional"] * 2.0,
            sett["realized_pnl_usdc"],
            sett["est_pnl_usdc"],
        )

    # -- Open & Close Execution --------------------------------------------

    def _pre_open_live_check(self, dec: SignalDecision) -> tuple[bool, str, float | None]:
        assert self.api is not None
        detail = self.api.get_market(self.address)
        market = detail.get("market") or {}
        live = detail.get("live") or {}
        if (market.get("ticker") or "").upper() != TICKER:
            return False, "ticker_mismatch_pre_open", None
        spot = parse_float(live.get("spot_price") or live.get("mark_price"))
        idx = parse_float(live.get("index_price"))
        rate = parse_float(live.get("funding_rate_per_day"))
        usd = parse_float(live.get("funding_per_day_usd"))
        if spot is None or idx is None or rate is None or spot <= 0 or idx <= 0:
            return False, "incomplete_live_market", spot
        if dec.trigger == "post" and dec.ref_idx is not None and (idx - dec.ref_idx) > 0.5:
            return False, "priced_in_pre_open", spot
        basis_ok = spot < idx
        funding_ok = rate < 0 and (usd is None or usd < 0)
        if dec.trigger == "basis_carry":
            if (idx - spot) / idx * 1e4 < self.args.min_basis_bp or not funding_ok:
                return False, "basis_carry_lost_pre_open", spot
        elif self.args.profile == "strict":
            if not (basis_ok and funding_ok):
                return False, "strict_filter_lost_pre_open", spot
        else:
            if not (basis_ok or funding_ok):
                return False, "edge_lost_pre_open", spot
        return True, "ok", spot

    def _open_sim(self, signal_id: int, trigger: str, seen_ms: int, tick: MarketTick) -> None:
        eff_margin = self._effective_margin_for_daily_budget(self.args.margin)
        if eff_margin is None:
            self.log.info("SIM skipped open: daily exposure budget reached")
            return
        notional = eff_margin * self.args.leverage
        fee_bp = self.args.sim_fee_bp
        impact_bp = self.args.sim_impact_bp
        fill_price = tick.spot * (1.0 + impact_bp / 1e4)
        est_rt_bp = 2.0 * fee_bp + 2.0 * impact_bp
        est_rt_usdc = notional * est_rt_bp / 1e4
        qa = QuoteAnalysis(
            ok=est_rt_bp <= self.args.max_cost_bp,
            reason="ok" if est_rt_bp <= self.args.max_cost_bp else f"cost_too_high:{est_rt_bp:.2f}bp",
            is_long=True,
            margin=eff_margin,
            leverage=self.args.leverage,
            notional=notional,
            slippage_pct=self.args.slippage_pct,
            simulation="sim",
            would_revert=None,
            exceeds_liquidity=False,
            fill_price=fill_price,
            effective_fill_price=fill_price * (1.0 + fee_bp / 1e4),
            spot_price=tick.spot,
            perp_delta=notional / fill_price,
            min_margin=5.0,
            max_margin=None,
            max_notional=None,
            opening_fee_usdc=notional * fee_bp / 1e4,
            entry_fee_bp=fee_bp,
            entry_impact_bp=impact_bp,
            est_round_trip_bp=est_rt_bp,
            est_round_trip_usdc=est_rt_usdc,
            cost_per_1k_vol_usdc=(est_rt_usdc / (2.0 * notional)) * 1000.0,
            worst_case_loss_usdc=min(eff_margin, self.args.max_loss_usdc + est_rt_usdc),
            raw={"sim": True, "spot": tick.spot},
        )
        self.store.record_quote(signal_id, "sim", qa)
        if not qa.ok:
            self.log.info("SIM quote rejected: %s", qa.reason)
            return

        ikey = f"sim-elon-open-{signal_id}-{uuid.uuid4().hex[:8]}"
        self.store.create_intent(
            idempotency_key=ikey,
            action="open_taker",
            mode="sim",
            signal_id=signal_id,
            position_id=None,
            perp_address=self.address,
            request_payload={"is_long": True, "margin": eff_margin, "leverage": self.args.leverage},
        )
        sim_pid = f"sim-{signal_id}"
        self.store.update_intent(ikey, status="succeeded", position_id=sim_pid)
        opened_t = now_ms()
        min_exit = opened_t + self.args.min_hold_sec * 1000
        deadline = max(seen_ms + self.args.hold_sec * 1000, min_exit)
        self.store.create_position(
            mode="sim",
            trigger=trigger,
            position_id=sim_pid,
            open_idempotency_key=ikey,
            signal_id=signal_id,
            margin=eff_margin,
            leverage=self.args.leverage,
            perp_delta=qa.perp_delta,
            entry_price=fill_price,
            open_tx_hash=None,
            opened_ms=opened_t,
            min_exit_ms=min_exit,
            deadline_ms=deadline,
            est_fee_usdc=(qa.opening_fee_usdc or 0.0) * 2.0,
            open_raw={"trigger": trigger, "spot": tick.spot, "idx": tick.idx},
        )
        self.session_trades += 1
        self.log.info(
            "SIM OPEN LONG [%s] pos=%s fill=%.4f notional=%.2f min_exit=%s deadline=%s",
            trigger,
            sim_pid,
            fill_price,
            notional,
            utc_iso(min_exit),
            utc_iso(deadline),
        )

    def _probe_exit_liquidity(
        self, probe_notional: float, spot: float
    ) -> tuple[bool, str, float | None, float | None]:
        """Probe SHORT (exit) liquidity via POST /trade/quote before opening a LONG."""
        assert self.api is not None
        query_notional = max(probe_notional, 5.1)
        try:
            raw = self.api.quote_open(self.address, False, query_notional, 1.0, self.args.close_slippage_pct)
        except ApiError as exc:
            return False, f"quote_error:{exc.code}", None, None
        max_notional = _pick_float(raw, "max_notional")
        exceeds_liq = bool(raw.get("exceeds_liquidity"))
        would_revert = raw.get("would_revert")
        sim = raw.get("simulation")
        fill_price = _pick_float(raw, "fill_price", "avg_fill_price", "execution_price")
        impact_bp = (-(fill_price / spot - 1.0) * 1e4) if (fill_price is not None and spot > 0) else None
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

    def _effective_margin_for_daily_budget(self, base_margin: float) -> float | None:
        """Clamp margin so today's cumulative opened notional stays within --daily-max-notional."""
        day = self.store.stats(self.mode, since_ms=utc_day_start_ms())
        opened = day["opened_notional_usdc"]
        if opened >= self.args.daily_target_notional:
            return None
        rem_notional = self.args.daily_max_notional - opened
        if rem_notional <= 0:
            return None
        max_m = rem_notional / self.args.leverage
        eff_m = min(base_margin, round(max_m, 2))
        if eff_m < 5.1:
            return None
        return eff_m

    def _fit_open_quote(self, spot: float | None, start_margin: float | None = None) -> tuple[QuoteAnalysis | None, float]:
        """Quote LONG open with auto-shrink to fit both entry and exit liquidity."""
        assert self.api is not None
        margin = self.args.margin if start_margin is None else start_margin
        lev = self.args.leverage
        for _ in range(3):
            try:
                raw_quote = self.api.quote_open(self.address, True, margin, lev, self.args.slippage_pct)
            except ApiError as exc:
                self.log.warning("LIVE quote API error: %s", exc)
                return None, margin
            qa = analyze_quote(
                raw_quote,
                is_long=True,
                margin=margin,
                leverage=lev,
                slippage_pct=self.args.slippage_pct,
                spot_price=spot,
                max_cost_bp=self.args.max_cost_bp,
                max_loss_usdc=self.args.max_loss_usdc,
            )
            min_m = max((qa.min_margin or 5.06) + 0.05, 5.1)
            if not qa.ok:
                cap_m = qa.max_margin if qa.max_margin is not None else (qa.max_notional / lev if qa.max_notional and lev > 0 else None)
                if cap_m is not None and cap_m * 0.7 >= min_m and margin > cap_m * 0.7:
                    new_m = round(cap_m * 0.7, 2)
                    self.log.info("LIVE open auto-shrink: margin %.2f -> %.2f USDC (%s)", margin, new_m, qa.reason)
                    margin = new_m
                    continue
                return qa, margin

            ref_spot = spot or qa.spot_price or qa.fill_price or 0.0
            if ref_spot > 0:
                exit_ok, exit_reason, exit_imp, exit_max_notional = self._probe_exit_liquidity(margin * lev, ref_spot)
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
                        "LIVE open rejected: exit liquidity check failed (%s, exit_impact=%s bp)",
                        exit_reason,
                        f"{exit_imp:.2f}" if exit_imp is not None else "n/a",
                    )
                    return qa, margin
            return qa, margin
        return None, margin

    def _open_live(self, signal_id: int, dec: SignalDecision, seen_ms: int) -> None:
        assert self.api is not None
        ok_fresh, fresh_reason, spot = self._pre_open_live_check(dec)
        if not ok_fresh:
            self.log.info("LIVE pre-open check rejected: %s", fresh_reason)
            return

        budget_margin = self._effective_margin_for_daily_budget(self.args.margin)
        if budget_margin is None:
            self.log.info("LIVE skipped open: daily exposure budget reached")
            return
        eff_margin = budget_margin
        while True:
            quote_t = now_ms()
            qa, eff_margin = self._fit_open_quote(spot, start_margin=budget_margin)
            if qa is None:
                return
            self.store.record_quote(signal_id, "live", qa)
            self.log.info("\n%s", format_quote_summary(qa))
            if not qa.ok:
                self.log.warning("LIVE quote rejected: %s", qa.reason)
                return

            deadline = max(seen_ms + self.args.hold_sec * 1000, now_ms() + self.args.min_hold_sec * 1000)
            prompt = (
                f"LIVE LONG ORDER CONFIRMATION ({TICKER} {self.address})\n"
                f"Trigger: {dec.trigger} (posts={dec.posts}, basis_disc={dec.basis_discount_bp})\n"
                f"{format_quote_summary(qa)}\n"
                f"Auto-exit: min_hold={self.args.min_hold_sec}s, max_hold={utc_iso(deadline)}, "
                f"stop_loss={self.args.max_loss_usdc:.2f} USDC, early_exit_converged={self.args.exit_on_converged}."
            )
            if not self.confirm_fn(prompt):
                self.log.info("LIVE order cancelled by user.")
                return
            if (now_ms() - quote_t) > self.args.quote_ttl_ms:
                self.log.warning("Confirmation expired (>%dms); re-checking and re-quoting...", self.args.quote_ttl_ms)
                ok_fresh, fresh_reason, spot = self._pre_open_live_check(dec)
                if not ok_fresh:
                    self.log.info("LIVE re-check rejected after expired confirmation: %s", fresh_reason)
                    return
                continue
            break

        if not self.reconcile_live():
            self.log.error("LIVE aborted before send: reconciliation blocked new open")
            return
        # P1-3: Re-verify quote TTL, signal freshness, and budget after reconcile.
        if (now_ms() - quote_t) > self.args.quote_ttl_ms:
            self.log.warning("LIVE aborted before send: quote expired after reconcile")
            return
        if (now_ms() - seen_ms) > self.args.max_lag_ms:
            self.log.warning("LIVE aborted before send: signal became stale")
            return
        if self._effective_margin_for_daily_budget(eff_margin) is None:
            self.log.warning("LIVE aborted before send: daily budget/loss limit reached")
            return

        ikey = f"elon-open-{signal_id}-{uuid.uuid4().hex[:12]}"
        req_payload = {
            "perp_address": self.address,
            "is_long": True,
            "margin": eff_margin,
            "leverage": self.args.leverage,
            "slippage_pct": self.args.slippage_pct,
        }
        self.store.create_intent(
            idempotency_key=ikey,
            action="open_taker",
            mode="live",
            signal_id=signal_id,
            position_id=None,
            perp_address=self.address,
            request_payload=req_payload,
        )
        self.store.update_intent(ikey, status="submitted")

        try:
            ex = self.api.open_position(
                self.address, True, eff_margin, self.args.leverage, self.args.slippage_pct, ikey
            )
        except ApiError as exc:
            if is_uncertain_order_error(exc):
                self.store.update_intent(ikey, status="unknown", error=str(exc))
                self.log.error("LIVE open outcome UNKNOWN (%s) key=%s. Reconciling.", exc, ikey)
                self.reconcile_live()
                return
            self.store.update_intent(ikey, status="failed", error=str(exc), response=exc.body)
            self.log.error("LIVE open failed (%s): %s", ikey, exc)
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
            self.log.error("LIVE open status=%s (id=%s err=%s)", st, ex.get("id"), ex.get("error"))
            if st in ("pending", "unknown"):
                self.reconcile_live()
            return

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

        entry_price = (decode_x96_price(exch_pos.get("avg_entry_amm_price_x96")) if exch_pos else None) or qa.fill_price
        perp_delta = (parse_float(exch_pos.get("perp_delta")) if exch_pos else None) or qa.perp_delta
        opened_t = now_ms()
        min_exit = opened_t + self.args.min_hold_sec * 1000
        deadline = max(seen_ms + self.args.hold_sec * 1000, min_exit)
        self.store.create_position(
            mode="live",
            trigger=dec.trigger,
            position_id=pid,
            open_idempotency_key=ikey,
            signal_id=signal_id,
            margin=eff_margin,
            leverage=self.args.leverage,
            perp_delta=perp_delta,
            entry_price=entry_price,
            open_tx_hash=ex.get("tx_hash"),
            opened_ms=opened_t,
            min_exit_ms=min_exit,
            deadline_ms=deadline,
            est_fee_usdc=(qa.opening_fee_usdc or 0.0) * 2.0,
            open_raw={"execution": ex, "position": exch_pos},
        )
        self.session_trades += 1
        self.log.info(
            "LIVE OPENED LONG [%s] pos_id=%s tx=%s entry=%s min_exit=%s deadline=%s",
            dec.trigger,
            pid,
            ex.get("tx_hash"),
            entry_price,
            utc_iso(min_exit),
            utc_iso(deadline),
        )

    def _manage_sim_position(self, pos: sqlite3.Row) -> None:
        t = now_ms()
        tick = self.reader.latest_tick()
        reason: str | None = None
        unrealized = 0.0
        exit_price = pos["entry_price"]

        if tick is not None:
            exit_price = tick.spot * (1.0 - self.args.sim_impact_bp / 1e4)
            if pos["perp_delta"] is not None and pos["entry_price"] is not None:
                unrealized = (exit_price - pos["entry_price"]) * pos["perp_delta"]
            if unrealized <= -self.args.max_loss_usdc:
                reason = "stop_loss"
            elif t >= pos["min_exit_ms"]:
                if self.args.exit_on_converged and tick.spot >= tick.idx:
                    reason = "converged"
                elif self.args.exit_on_funding_flip and tick.funding_rate is not None and tick.funding_rate >= 0:
                    reason = "funding_flip"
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
            close_raw={"spot": tick.spot if tick else None, "unrealized": unrealized, "fee": fee},
        )
        self.log.info(
            "SIM CLOSED pos=%s reason=%s vol=%.2f USDC net_pnl=%.4f USDC",
            pos["position_id"],
            reason,
            pos["notional"] * 2.0,
            net_pnl,
        )

    def _manage_live_position(self, pos: sqlite3.Row) -> None:
        assert self.api is not None
        pid = pos["position_id"]
        t = now_ms()
        reason: str | None = None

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
                self._finalize_closed_live_position(pos, None, close_reason="closed_externally")
                if self.store.get_open_position("live") is None:
                    return
            else:
                self.store.mark_position_status(pos["id"], "verifying")
        except ApiError as exc:
            self.log.warning("Position poll failed while holding %s: %s", pid, exc)

        if reason is None and t >= pos["min_exit_ms"]:
            try:
                tick = self.reader.latest_tick()
            except (sqlite3.Error, OSError) as exc:
                self.log.warning("Recorder DB unavailable while managing exit for %s (hard timeout/stop still active): %s", pid, exc)
                tick = None
            if tick is not None and (t - tick.received_ms) <= self.args.max_lag_ms:
                if self.args.exit_on_converged and tick.spot >= tick.idx:
                    reason = "converged"
                elif self.args.exit_on_funding_flip and tick.funding_rate is not None and tick.funding_rate >= 0:
                    reason = "funding_flip"

        if reason is None and t >= pos["deadline_ms"]:
            reason = "timeout"

        if reason is None:
            return
        if getattr(self.args, "snipe", False):
            self._snipe_exit_live_position(pos, exch_pos if "exch_pos" in locals() else None, reason)
            return
        self._close_live_position(pos, reason)

    def _snipe_exit_live_position(
        self, pos: sqlite3.Row, exch_pos: dict[str, Any] | None, reason: str
    ) -> None:
        """Continuously watch SHORT exit liquidity and grab full close or partial slice as soon as available."""
        assert self.api is not None
        pid = pos["position_id"]
        if not pid:
            self.halted_reason = "missing_position_id_for_close"
            return
        existing = [
            i for i in self.store.unresolved_intents("live")
            if i["action"] in ("close", "adjust_taker") and str(i["position_id"]) == str(pid)
        ]
        if existing:
            self.reconcile_live()
            return
        try:
            live = (self.api.get_market(self.address).get("live")) or {}
            spot = parse_float(live.get("spot_price") or live.get("mark_price"))
        except ApiError as exc:
            self.log.warning("Snipe-exit market poll failed for pos=%s: %s", pid, exc)
            return
        if spot is None or spot <= 0:
            return

        pd = parse_float(exch_pos.get("perp_delta")) if isinstance(exch_pos, dict) else None
        if pd is not None and pd != 0:
            usd_d = parse_float(exch_pos.get("usd_delta")) if isinstance(exch_pos, dict) else None
            is_raw = bool(usd_d and abs(usd_d) > 0 and (abs(pd) * spot) / abs(usd_d) > 100_000)
            raw_delta = int(round(pd)) if is_raw else int(round(pd * 1e6))
            rem_notional = abs(raw_delta / 1e6) * spot
        else:
            rem_notional = float(pos["notional"] or 0.0)
            raw_delta = int(round((rem_notional / spot) * 1e6))
        if rem_notional <= 0 or raw_delta == 0:
            self.reconcile_live()
            return

        ok_full, full_reason, full_imp, max_notional = self._probe_exit_liquidity(rem_notional, spot)
        if ok_full:
            self.log.info("SNIPE EXIT FULL CLOSE pos=%s (rem=%.2f USDC, impact=%.2f bp, reason=%s)", pid, rem_notional, full_imp or 0.0, reason)
            ikey = f"elon-snipeclose-{pid}-{uuid.uuid4().hex[:10]}"
            self.store.create_intent(
                idempotency_key=ikey, action="close", mode="live", signal_id=pos["signal_id"],
                position_id=str(pid), perp_address=self.address,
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
                    return
                self.store.update_intent(ikey, status="failed", error=str(exc), response=exc.body)
                self.store.mark_position_status(pos["id"], "open")
                self.log.warning("Snipe-close rejected (%s) for pos=%s; continuing watch", exc.code, pid)
                return
            st = ex.get("status", "unknown")
            self.store.update_intent(ikey, status=st, execution_id=parse_int(ex.get("id")), tx_hash=ex.get("tx_hash"), response=ex, error=ex.get("error"))
            if st == "succeeded":
                self._finalize_closed_live_position(pos, ex, close_reason=reason)
            return

        if max_notional is not None and max_notional >= 5.2 and rem_notional >= 10.5:
            slice_usdc = min(self.args.reduce_slice_usdc, round(max_notional * 0.7, 2), rem_notional - 5.5)
            if slice_usdc >= 5.0:
                ok_part, _, part_imp, _ = self._probe_exit_liquidity(slice_usdc, spot)
                if ok_part:
                    slice_raw = min(abs(raw_delta) - 1, max(1, int(round((slice_usdc / spot) * 1e6))))
                    adjust_delta = -slice_raw  # LONG -> negative reduces
                    self.log.info("SNIPE EXIT PARTIAL SLICE pos=%s (rem=%.2f -> peel ~%.2f USDC, impact=%.2f bp)", pid, rem_notional, slice_usdc, part_imp or 0.0)
                    ikey = f"elon-snipeadj-{pid}-{uuid.uuid4().hex[:10]}"
                    self.store.create_intent(
                        idempotency_key=ikey, action="adjust_taker", mode="live", signal_id=pos["signal_id"],
                        position_id=str(pid), perp_address=self.address,
                        request_payload={"perp_address": self.address, "position_id": str(pid), "margin_delta": 0.0, "perp_delta": str(adjust_delta), "slippage_pct": self.args.close_slippage_pct},
                    )
                    self.store.update_intent(ikey, status="submitted")
                    try:
                        ex = self.api.adjust_position(self.address, pid, adjust_delta, self.args.close_slippage_pct, ikey)
                    except ApiError as exc:
                        if is_uncertain_order_error(exc):
                            self.store.update_intent(ikey, status="unknown", error=str(exc))
                            self.halted_reason = f"snipe_adjust_unknown:{pid}"
                            return
                        self.store.update_intent(ikey, status="failed", error=str(exc), response=exc.body)
                        self.log.warning("Snipe-adjust rejected (%s) for pos=%s; continuing watch", exc.code, pid)
                        return
                    st = ex.get("status", "unknown")
                    self.store.update_intent(ikey, status=st, execution_id=parse_int(ex.get("id")), tx_hash=ex.get("tx_hash"), response=ex, error=ex.get("error"))
                    return

        self.log.info("SNIPE EXIT WAIT pos=%s (rem=%.2f USDC): %s (max_notional=%s)", pid, rem_notional, full_reason, max_notional)

    def _close_live_position(self, pos: sqlite3.Row, reason: str) -> bool:
        assert self.api is not None
        pid = pos["position_id"]
        if not pid:
            self.halted_reason = "missing_position_id_for_close"
            self.log.error("CRITICAL: Cannot close live position row=%s without position_id", pos["id"])
            return False

        existing = [
            i for i in self.store.unresolved_intents("live")
            if i["action"] == "close" and str(i["position_id"]) == str(pid)
        ]
        if existing:
            self.reconcile_live()
            return self.store.get_open_position("live") is None

        ikey = f"elon-close-{pid}-{uuid.uuid4().hex[:10]}"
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
            st = "unknown" if is_uncertain_order_error(exc) else "failed"
            self.store.update_intent(ikey, status=st, error=str(exc), response=exc.body)
            self.halted_reason = f"close_{st}:{pid}"
            self.log.error(
                "CRITICAL: Close %s for pos %s (%s). Manual fallback: python elon_live.py --close-position %s",
                st.upper(),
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
        self.log.error("CRITICAL: Close execution status=%s for pos %s (err=%s)", st, pid, ex.get("error"))
        return False

    def manual_close(self, position_id: str) -> int:
        self.verify_market_and_account(require_trade_scope=True)
        assert self.api is not None
        prompt = f"MANUAL CLOSE ({TICKER} {self.address}) position_id={position_id} slippage={self.args.close_slippage_pct:.2f}%"
        if not self.confirm_fn(prompt):
            self.log.info("Manual close cancelled.")
            return 0
        ikey = f"elon-manual-close-{position_id}-{uuid.uuid4().hex[:10]}"
        self.store.create_intent(
            idempotency_key=ikey,
            action="close",
            mode="live",
            signal_id=None,
            position_id=str(position_id),
            perp_address=self.address,
            request_payload={"perp_address": self.address, "position_id": str(position_id), "slippage_pct": self.args.close_slippage_pct},
        )
        self.store.update_intent(ikey, status="submitted")
        try:
            ex = self.api.close_position(self.address, position_id, self.args.close_slippage_pct, ikey)
        except ApiError as exc:
            self.store.update_intent(ikey, status="unknown" if is_uncertain_order_error(exc) else "failed", error=str(exc), response=exc.body)
            self.log.error("Manual close failed: %s", exc)
            return 1
        self.store.update_intent(ikey, status=ex.get("status", "unknown"), execution_id=parse_int(ex.get("id")), tx_hash=ex.get("tx_hash"), response=ex, error=ex.get("error"))
        local_pos = self.store.get_open_position("live")
        if local_pos and str(local_pos["position_id"]) == str(position_id) and ex.get("status") == "succeeded":
            self._finalize_closed_live_position(local_pos, ex, close_reason="manual_close")
        return 0 if ex.get("status") == "succeeded" else 1

    # -- Main Loop ---------------------------------------------------------

    def step(self) -> bool:
        pos = self.store.get_open_position(self.mode)
        if pos is not None:
            if self.mode == "live":
                self._manage_live_position(pos)
            else:
                self._manage_sim_position(pos)
            if self.store.get_open_position(self.mode) is None and self.session_trades >= self.args.max_trades:
                self.log.info("Completed %d trade(s); exiting cleanly.", self.session_trades)
                return False
            return True

        if self.session_trades >= self.args.max_trades:
            return False
        if self.halted_reason:
            self.log.error("Trading halted (%s); stopping.", self.halted_reason)
            return False

        t = now_ms()
        if is_in_rollover_window(t, self.args.rollover_guard_min):
            self.log.debug("In Friday 12:00 ET rollover guard window; skipping new opens")
            return True

        # Cooldown guard between closed position and next entry.
        last_close = self.store.last_closed_ms(self.mode)
        if last_close is not None and (t - last_close) < self.args.cooldown_sec * 1000:
            return True

        day_start = utc_day_start_ms(t)
        day = self.store.stats(self.mode, since_ms=day_start, until_ms=day_start + 86_400_000)
        if day.get("unconfirmed_settlements", 0) > 0:
            self.log.warning("Blocking new opens: %d unconfirmed settlement(s) pending.", day["unconfirmed_settlements"])
            if self.mode == "live":
                self.reconcile_live()
            return True
        if day["realized_pnl_usdc"] <= -self.args.daily_loss_limit:
            self.halted_reason = f"daily_loss_limit:{day['realized_pnl_usdc']:.4f}"
            self.log.error("Daily loss limit reached (%.4f <= -%.2f); stopping.", day["realized_pnl_usdc"], self.args.daily_loss_limit)
            return False
        if day["opened_notional_usdc"] >= self.args.daily_target_notional:
            if self.args.continuous:
                self.log.debug(
                    "Daily exposure target met (%.2f / %.2f USDC); idling until next UTC day.",
                    day["opened_notional_usdc"],
                    self.args.daily_target_notional,
                )
                return True
            self.log.info(
                "Daily exposure target met (%.2f >= %.2f USDC, cap %.2f USDC); exiting cleanly.",
                day["opened_notional_usdc"],
                self.args.daily_target_notional,
                self.args.daily_max_notional,
            )
            return False

        if self.mode == "live" and not self.reconcile_live():
            return True

        # 1. Check new XTracker post batches (DB failures block new opens only).
        try:
            last_ok_poll = self.reader.latest_ok_poll_ms()
        except (sqlite3.Error, OSError) as exc:
            self.log.warning("Recorder DB read failed (blocking new opens): %s", exc)
            return True
        if last_ok_poll is not None and (t - last_ok_poll) <= self.args.max_poll_age_ms:
            try:
                batches = self.reader.new_post_batches(self.last_seen_ms)
            except (sqlite3.Error, OSError) as exc:
                self.log.warning("Recorder DB batch read failed: %s", exc)
                return True
            for batch in batches:
                self.last_seen_ms = max(self.last_seen_ms, batch.seen_ms)
                self.store.set_meta("last_seen_ms", str(self.last_seen_ms))
                if self.store.any_event_processed(batch.event_ids):
                    continue
                try:
                    tick = self.reader.tick_at_or_before(batch.seen_ms)
                    hist = self.reader.recent_index_history(batch.seen_ms - 90_000, batch.seen_ms)
                except (sqlite3.Error, OSError) as exc:
                    self.log.warning("Recorder DB tick/history read failed: %s", exc)
                    return True
                dec = evaluate_post_signal(
                    batch,
                    tick,
                    hist,
                    now_t=now_ms(),
                    startup_ms=self.startup_ms,
                    profile=self.args.profile,
                    max_lag_ms=self.args.max_lag_ms,
                )
                sig_id = self.store.record_signal(batch.seen_ms, batch.event_ids, tick, dec)
                self.store.mark_events_processed(batch.event_ids, batch.seen_ms, "accepted" if dec.accepted else "rejected", dec.reason)
                if not dec.accepted:
                    self.log.info("Post SKIP posts=%d reason=%s", batch.posts, dec.reason)
                    continue
                assert tick is not None
                self.log.info(
                    "Post MATCH posts=%d spot=%.4f idx=%.4f disc=%.1fbp rate=%.5f",
                    batch.posts,
                    tick.spot,
                    tick.idx,
                    dec.basis_discount_bp or 0.0,
                    tick.funding_rate or 0.0,
                )
                if self.mode == "live":
                    self._open_live(sig_id, dec, batch.seen_ms)
                else:
                    self._open_sim(sig_id, "post", batch.seen_ms, tick)
                if self.store.get_open_position(self.mode) is not None:
                    return True

        # 2. Optional compliant basis-discount + negative-funding carry signal (for volume profile).
        if self.args.enable_basis_carry and self.store.get_open_position(self.mode) is None:
            try:
                tick = self.reader.latest_tick()
            except (sqlite3.Error, OSError) as exc:
                self.log.warning("Recorder DB latest_tick failed: %s", exc)
                return True
            dec = evaluate_basis_carry_signal(
                tick,
                now_t=now_ms(),
                max_lag_ms=self.args.max_lag_ms,
                min_basis_bp=self.args.min_basis_bp,
            )
            if dec.accepted and tick is not None:
                sig_id = self.store.record_signal(tick.received_ms, (), tick, dec)
                self.log.info(
                    "BasisCarry MATCH spot=%.4f idx=%.4f disc=%.1fbp rate=%.5f",
                    tick.spot,
                    tick.idx,
                    dec.basis_discount_bp or 0.0,
                    tick.funding_rate or 0.0,
                )
                if self.mode == "live":
                    self._open_live(sig_id, dec, tick.received_ms)
                else:
                    self._open_sim(sig_id, "basis_carry", tick.received_ms, tick)

        return True

    def run_loop(self) -> int:
        has_open = self.store.get_open_position(self.mode) is not None
        if not self.reader.db_path.exists() and not has_open:
            self.log.error("Recorder DB not found: %s", self.reader.db_path)
            return 1
        if not self.reader.db_path.exists() and has_open:
            self.log.warning("Recorder DB missing (%s), but an open position exists: continuing exit management only!", self.reader.db_path)
        if self.mode == "live":
            self.verify_market_and_account(require_trade_scope=True)
            self.reconcile_live()
            if self.halted_reason:
                self.log.error("Cannot start live loop: %s", self.halted_reason)
                return 1
        self.log.info(
            "Starting %s loop (profile=%s, basis_carry=%s, auto=%s, max_trades=%d, margin=%.2f, lev=%.2fx, hold=%d..%ds, cooldown=%ds)",
            self.mode.upper(),
            self.args.profile,
            self.args.enable_basis_carry,
            self.args.auto,
            self.args.max_trades,
            self.args.margin,
            self.args.leverage,
            self.args.min_hold_sec,
            self.args.hold_sec,
            self.args.cooldown_sec,
        )
        try:
            sleep_s = self.args.snipe_poll_sec if getattr(self.args, "snipe", False) else self.args.poll_sec
            while self.step():
                time.sleep(sleep_s)
        except KeyboardInterrupt:
            self.log.info("Interrupted by user.")
        finally:
            self.log.info("Session finished. %s stats: %s", self.mode.upper(), self.store.stats(self.mode))
        return 0 if not self.halted_reason else 1


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="ELON-POSTS compliant volume & real-signal trading script")
    action = p.add_mutually_exclusive_group()
    action.add_argument("--check", action="store_true", help="Read-only health, account, market and DB check")
    action.add_argument("--quote-only", action="store_true", help="Fetch real /trade/quote and print cost/volume table")
    action.add_argument("--sim", action="store_true", help="Run simulation against perpcity.sqlite (default)")
    action.add_argument("--live", action="store_true", help="Run live trading (requires PERPCITY_TRADING_KEY)")
    action.add_argument("--close-position", metavar="POS_ID", help="Manually close an open live position")
    action.add_argument("--stats", action="store_true", help="Print volume, PnL, and wear-per-1k-volume stats")

    p.add_argument("--db", type=Path, default=Path("perpcity.sqlite"))
    p.add_argument("--state-db", type=Path, default=Path("elon_live.sqlite"))
    p.add_argument("--log", type=Path, default=Path("elon_live.log"))
    p.add_argument("--address", default=DEFAULT_ADDRESS)

    p.add_argument("--profile", choices=["strict", "volume"], default="volume", help="Signal filter profile")
    p.add_argument("--enable-basis-carry", action="store_true", help="Also enter on strong basis discount + negative funding")
    p.add_argument("--min-basis-bp", type=float, default=60.0, help="Min (idx-spot)/idx in bp for basis-carry entry")

    p.add_argument("--margin", type=float, default=10.0, help="USDC margin per trade")
    p.add_argument("--leverage", type=float, default=2.0, help="Leverage multiplier (notional = margin * leverage)")
    p.add_argument("--quote-sizes", default="", help="Comma-separated notional sizes for --quote-only table, e.g. 10,25,50,100")
    p.add_argument("--slippage-pct", type=float, default=1.0)
    p.add_argument("--close-slippage-pct", type=float, default=2.0)

    p.add_argument("--min-hold-sec", type=int, default=60, help="Minimum real holding duration before early exit (sec)")
    p.add_argument("--hold-sec", type=int, default=180, help="Maximum holding duration (sec)")
    p.add_argument("--cooldown-sec", type=int, default=60, help="Cooldown after close before next open (sec)")
    p.add_argument("--exit-on-converged", action="store_true", default=True, help="Exit after min-hold when spot >= idx")
    p.add_argument("--no-exit-on-converged", action="store_false", dest="exit_on_converged")
    p.add_argument("--exit-on-funding-flip", action="store_true", default=True, help="Exit after min-hold when funding_rate >= 0")
    p.add_argument("--no-exit-on-funding-flip", action="store_false", dest="exit_on_funding_flip")

    p.add_argument("--max-cost-bp", type=float, default=150.0, help="Max estimated round-trip cost in bp")
    p.add_argument("--max-exit-impact-bp", type=float, default=80.0, help="Max acceptable exit-direction impact in bp before opening")
    p.add_argument("--max-loss-usdc", type=float, default=2.0, help="Per-trade stop-loss in USDC")
    p.add_argument("--daily-loss-limit", type=float, default=10.0, help="UTC-day realized loss limit in USDC")
    p.add_argument("--daily-target-notional", type=float, default=150.0, help="Target UTC-day cumulative opened notional in USDC (e.g. 100-200)")
    p.add_argument("--daily-max-notional", type=float, default=200.0, help="Hard cap on UTC-day cumulative opened notional in USDC")
    p.add_argument("--continuous", action="store_true", help="Keep running across UTC days (idle after daily target until next UTC day)")
    p.add_argument("--max-trades", type=int, default=20, help="Max trades per run (use --once for 1)")
    p.add_argument("--once", action="store_true", help="Cap run to 1 trade")
    p.add_argument("--auto", action="store_true", help="Skip interactive YES prompt in --live mode (use only after --once verification)")

    p.add_argument("--rollover-guard-min", type=int, default=30, help="Minutes around Friday 12:00 ET to block new opens")
    p.add_argument("--max-lag-ms", type=int, default=15_000)
    p.add_argument("--max-poll-age-ms", type=int, default=90_000)
    p.add_argument("--max-clock-skew-ms", type=int, default=5_000)
    p.add_argument("--quote-ttl-ms", type=int, default=15_000)
    p.add_argument("--poll-sec", type=float, default=1.0)
    p.add_argument("--snipe", action="store_true", help="Continuously watch thin liquidity and rapidly open/close or partial-unwind as soon as liquidity appears")
    p.add_argument("--snipe-poll-sec", type=float, default=2.0, help="Poll interval in seconds in --snipe mode (>= 1.0s)")
    p.add_argument("--reduce-slice-usdc", type=float, default=15.0, help="Partial unwind slice in USDC when full exit exceeds liquidity in --snipe mode")
    p.add_argument("--sim-fee-bp", type=float, default=51.0)
    p.add_argument("--sim-impact-bp", type=float, default=8.0)
    p.add_argument("--verbose", action="store_true")
    return p


def validate_args(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    if args.once:
        args.max_trades = 1
    if not re.fullmatch(r"0x[0-9a-fA-F]{40}", args.address):
        parser.error("Invalid --address")
    if args.state_db.resolve() == args.db.resolve():
        parser.error("--state-db must be separate from --db")
    for name in ("margin", "leverage", "min_basis_bp", "max_cost_bp", "max_exit_impact_bp", "max_loss_usdc",
                 "daily_loss_limit", "daily_target_notional", "daily_max_notional"):
        v = getattr(args, name)
        if not math.isfinite(v) or v <= 0:
            parser.error(f"--{name.replace('_', '-')} must be finite and > 0")
    if args.daily_max_notional < args.daily_target_notional:
        parser.error("--daily-max-notional must be >= --daily-target-notional")
    for name in ("slippage_pct", "close_slippage_pct"):
        v = getattr(args, name)
        if not math.isfinite(v) or not (0 <= v < 100):
            parser.error(f"--{name.replace('_', '-')} must be in [0, 100)")
    if args.min_hold_sec < 10 or args.hold_sec < args.min_hold_sec or args.cooldown_sec < 0 or args.max_trades < 1 or args.snipe_poll_sec < 1.0 or args.reduce_slice_usdc <= 0:
        parser.error("Check --min-hold-sec, --hold-sec, --cooldown-sec, --max-trades, --snipe-poll-sec (>=1.0), and --reduce-slice-usdc")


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
            logger.info("All-time stats: %s", store.stats())
            logger.info("Live today: %s", store.stats("live", since_ms=utc_day_start_ms()))
            logger.info("Sim today: %s", store.stats("sim", since_ms=utc_day_start_ms()))
            return 0

        if args.live or args.quote_only or args.close_position:
            if not trading_key:
                logger.error("PERPCITY_TRADING_KEY is required for --live / --quote-only / --close-position.")
                return 1
            api: BotApiClient | None = BotApiClient(trading_key)
        else:
            key = trading_key or data_key
            api = BotApiClient(key) if key else None

        trader = ElonTrader(args, api, reader, store, logger)
        if args.check:
            return trader.run_check()
        if args.quote_only:
            return trader.run_quote_only()
        if args.close_position:
            return trader.manual_close(args.close_position)
        return trader.run_loop()
    finally:
        store.close()


if __name__ == "__main__":
    raise SystemExit(main())
