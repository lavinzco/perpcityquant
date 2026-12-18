import argparse
import csv
import json
import logging
import math
import os
import re
import sqlite3
import statistics
import time
from collections import deque
from datetime import datetime, timezone
from decimal import Decimal
from http.client import HTTPException
from itertools import groupby
from urllib.error import HTTPError
from urllib.parse import quote, urlencode
from urllib.request import build_opener, HTTPRedirectHandler, Request


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


next_request = 0.0


def get(path, key):
    global next_request
    request = Request("https://bot-api.perp.city/markets" + path,
                      headers={"X-API-Key": key})
    delay = 2
    while True:
        time.sleep(max(0, next_request - time.monotonic()))
        next_request = time.monotonic() + 0.55
        retry = 0
        try:
            with build_opener(NoRedirect).open(request, timeout=15) as response:
                raw = response.read().decode()
                return json.loads(raw), raw, response.headers, time.time_ns() // 1000000
        except HTTPError as exc:
            if exc.code == 404:
                raise
            if exc.code != 429 and not 500 <= exc.code < 600:
                raise SystemExit(f"HTTP {exc.code}，请检查数据密钥和市场地址") from None
            value = exc.headers.get("Retry-After", "")
            retry = int(value) if value.isdigit() else 0
            exc.close()
        except (OSError, HTTPException, json.JSONDecodeError):
            pass
        if delay >= 8 and path.startswith("/0x") and "?" not in path:
            next_request = max(next_request, time.monotonic() + retry)
            raise TimeoutError(path)
        logging.warning("请求失败，%s 秒后重试", max(delay, retry))
        time.sleep(max(delay, retry))
        delay = min(60, delay * 2)


def pages(key, path="", **params):
    offset = 0
    while True:
        query = urlencode(dict(params, limit=500, offset=offset))
        page = get(path + "?" + query, key)[0]
        yield from page["items"]
        if not page["has_more"]:
            return
        if not page["items"]:
            raise ValueError("分页无进展")
        offset += len(page["items"])


def markets(key, ticker=None):
    params = {"q": ticker} if ticker else {"sort": "created", "order": "asc"}
    return list(dict.fromkeys(
        m["perp_address"].lower() for m in pages(key, **params)
        if not ticker or ticker in ((m.get(f) or "").upper() for f in ("ticker", "symbol"))
    ))


def resolve(ticker, key):
    matches = markets(key, ticker)
    if len(matches) != 1:
        raise SystemExit(f"无法唯一匹配 {ticker}，请用 --address 指定合约。匹配结果 {matches}")
    return matches[0]


def history(key, ticker, path):
    endpoint = "/" + quote(ticker, safe="") + "/history"
    end = datetime.now(timezone.utc).isoformat()
    with open(path, "x", newline="", encoding="utf8") as f:
        writer = csv.writer(f)
        writer.writerow(["ticker", "ts", "raw_value", "index_x96", "index", "origin"])
        for point in pages(key, endpoint, end_time=end):
            x = point.get("index_x96")
            decoded = Decimal(x) / (1 << 96) if x else None
            writer.writerow([ticker, point["ts"], point.get("raw_value"), x,
                             decoded, point.get("origin")])


def sweep(db, key, address):
    addresses = [address] if address else markets(key)
    count = 0
    for addr in addresses:
        if not re.fullmatch("0x[0-9a-f]{40}", addr):
            raise ValueError(f"合约地址格式错误 {addr}")
        try:
            record(db, addr, get("/" + addr, key))
            count += 1
        except TimeoutError:
            logging.warning("合约请求连续失败 %s", addr)
        except HTTPError as exc:
            exc.close()
            if address:
                raise
            logging.warning("跳过已找不到的合约 %s", addr)
    logging.info("本轮写入 %s/%s 个市场", count, len(addresses))
    return count


def record(db, address, result):
    body, raw, headers, received = result
    market = body["market"]
    live = body.get("live") or {}
    if any(row["perp_address"].lower() != address for row in (market, live) if row):
        raise ValueError("响应合约不匹配")
    db.execute("""CREATE TABLE IF NOT EXISTS samples (
        id INTEGER PRIMARY KEY, address TEXT, received_ms INTEGER, source_time TEXT,
        indexed_block TEXT, indexed_at TEXT, spot TEXT, fair TEXT, idx TEXT,
        funding_usd TEXT, funding_rate TEXT, oi_long TEXT, oi_short TEXT,
        liquidity TEXT, raw_json TEXT)""")
    spot = live.get("spot_price") or live.get("mark_price")
    db.execute("INSERT INTO samples VALUES(NULL,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (
        address, received, live.get("timestamp"), headers.get("X-Indexed-Block"),
        headers.get("X-Indexed-At"), spot, live.get("fair_mark_price"),
        live.get("index_price"), live.get("funding_per_day_usd"),
        live.get("funding_rate_per_day"), market.get("open_interest_long"),
        market.get("open_interest_short"), market.get("liquidity"), raw))
    db.commit()
    logging.info("%s spot=%s index=%s source=%s", address, spot,
                 live.get("index_price"), live.get("timestamp"))


def features(rows, window):
    # Last observation received in each UTC minute. Never fill across gaps.
    history = deque(maxlen=window)
    last = None
    for row in rows:
        minute, spot, idx = row[:3]
        if last != minute - 1:
            history.clear()
        last = minute
        price, index = float(spot or 0), float(idx or 0)
        basis = momentum = z = None
        if price > 0 and index > 0:
            basis = price / index - 1
            if len(history) == window:
                momentum = math.log(price / history[0][0])
                past = [b for _, b in history]
                sd = statistics.pstdev(past)
                if sd:
                    z = (basis - statistics.mean(past)) / sd
            history.append((price, basis))
        else:
            history.clear()
        end = datetime.fromtimestamp((minute + 1) * 60, timezone.utc)
        yield [end.isoformat(), *row[1:], basis, z, momentum]


def export(db, path, address, window):
    cutoff = int(time.time() // 60) * 60000
    rows = db.execute("""WITH ranked AS (
        SELECT id, received_ms / 60000 AS minute, row_number() OVER (
            PARTITION BY address, received_ms / 60000 ORDER BY received_ms DESC,id DESC) AS rn
        FROM samples WHERE (? IS NULL OR address=?) AND received_ms < ?)
        SELECT minute,spot,idx,fair,funding_usd,funding_rate,oi_long,oi_short,
               liquidity,address,received_ms,source_time,indexed_block,indexed_at,
               json_extract(raw_json,'$.market.ticker') AS ticker,
               json_extract(raw_json,'$.market.ema_mark_price') AS ema_mark,
               json_extract(raw_json,'$.market.ema_index_price') AS ema_index,
               json_extract(raw_json,'$.market.ema_window') AS ema_window,
               json_extract(raw_json,'$.market.funding_module') AS funding_module,
               json_extract(raw_json,'$.market.beacon_address') AS beacon,
               json_extract(raw_json,'$.market.data_source') AS data_source
        FROM ranked JOIN samples USING(id) WHERE rn=1 ORDER BY address,minute""",
        (address, address, cutoff))
    with open(path, "x", newline="", encoding="utf8") as f:
        writer = csv.writer(f)
        columns = ["end_utc", *[c[0] for c in rows.description[1:]]]
        writer.writerow([*columns,
                         "basis", f"basis_z_{window}m", f"log_return_{window}m",
                         "ema_gap", "ema_basis", "funding_usd_minus_ema_gap"])
        address_col = columns.index("address")
        for _, group in groupby(rows, key=lambda row: row[address_col]):
            for sample in features(group, window):
                fields = dict(zip(columns, sample))
                mark = Decimal(fields["ema_mark"] or 0)
                index = Decimal(fields["ema_index"] or 0)
                gap = mark - index if mark > 0 and index > 0 else None
                funding = fields["funding_usd"]
                residual = Decimal(funding) - gap if funding is not None and gap is not None else None
                writer.writerow([*sample, gap, gap / index if gap is not None else None, residual])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default="perpcity.sqlite")
    parser.add_argument("--ticker", type=str.upper)
    parser.add_argument("--history", metavar="CSV")
    parser.add_argument("--address", type=str.lower)
    parser.add_argument("--interval", type=int, default=5)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--export")
    parser.add_argument("--window", type=int, default=30)
    args = parser.parse_args()
    if args.interval < 1 or args.window < 2:
        parser.error("interval >= 1, window >= 2")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    if args.history and (not args.ticker or args.address or args.export):
        parser.error("--history 需要 --ticker，不能与 --address 或 --export 同用")
    if args.ticker and (args.address or args.export):
        parser.error("--ticker 不能与 --address 或 --export 同用")
    if args.export:
        return export(sqlite3.connect(args.db), args.export, args.address, args.window)
    key = os.getenv("PERPCITY_API_KEY")
    if not key:
        parser.error("请设置 PERPCITY_API_KEY")
    if args.history:
        return history(key, args.ticker, args.history)
    address = resolve(args.ticker, key) if args.ticker else args.address
    db = sqlite3.connect(args.db)
    db.execute("PRAGMA journal_mode=WAL")
    while True:
        start = time.monotonic()
        count = sweep(db, key, address)
        if args.once:
            if not count:
                raise SystemExit("未录到任何市场")
            break
        time.sleep(max(0, start + args.interval - time.monotonic()))


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass

