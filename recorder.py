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
from http.client import HTTPException
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import build_opener, HTTPRedirectHandler, Request


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def get(path, key):
    request = Request("https://bot-api.perp.city/markets" + path,
                      headers={"X-API-Key": key})
    delay = 2
    while True:
        retry = 0
        try:
            with build_opener(NoRedirect).open(request, timeout=15) as response:
                raw = response.read().decode()
                return json.loads(raw), raw, response.headers, time.time_ns() // 1000000
        except HTTPError as exc:
            if exc.code != 429 and not 500 <= exc.code < 600:
                raise SystemExit(f"HTTP {exc.code}，请检查数据密钥和市场地址") from None
            value = exc.headers.get("Retry-After", "")
            retry = int(value) if value.isdigit() else 0
            exc.close()
        except (OSError, HTTPException, json.JSONDecodeError):
            pass
        logging.warning("请求失败，%s 秒后重试", max(delay, retry))
        time.sleep(max(delay, retry))
        delay = min(60, delay * 2)


def resolve(ticker, key):
    page = get("?" + urlencode(dict(q=ticker, limit=500)), key)[0]
    matches = {m["perp_address"].lower() for m in page["items"]
               if ticker in ((m.get(f) or "").upper() for f in ("ticker", "symbol"))}
    if len(matches) != 1 or page["has_more"]:
        raise SystemExit(f"无法唯一匹配 {ticker}，请用 --address 指定合约。匹配结果 {matches}")
    return matches.pop()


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
    if not address:
        addresses = db.execute("SELECT DISTINCT address FROM samples").fetchall()
        if len(addresses) != 1:
            raise SystemExit("请用 --address 指定一个市场")
        address = addresses[0][0]
    rows = db.execute("""WITH ranked AS (
        SELECT *, received_ms / 60000 AS minute, row_number() OVER (
            PARTITION BY received_ms / 60000 ORDER BY received_ms DESC,id DESC) AS rn
        FROM samples WHERE address=? AND received_ms < ?)
        SELECT minute,spot,idx,fair,funding_usd,funding_rate,oi_long,oi_short,
               liquidity,address,received_ms,source_time,indexed_block,indexed_at
        FROM ranked WHERE rn=1 ORDER BY minute""", (address, int(time.time() // 60) * 60000))
    with open(path, "x", newline="", encoding="utf8") as f:
        writer = csv.writer(f)
        writer.writerow(["end_utc", *[c[0] for c in rows.description[1:]],
                         "basis", f"basis_z_{window}m", f"log_return_{window}m"])
        writer.writerows(features(rows, window))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default="perpcity.sqlite")
    parser.add_argument("--ticker", default="ELON-POSTS")
    parser.add_argument("--address", type=str.lower)
    parser.add_argument("--interval", type=int, default=5)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--export")
    parser.add_argument("--window", type=int, default=30)
    args = parser.parse_args()
    if args.interval < 1 or args.window < 2:
        parser.error("interval >= 1, window >= 2")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    if args.export:
        return export(sqlite3.connect(args.db), args.export, args.address, args.window)
    key = os.getenv("PERPCITY_API_KEY")
    if not key:
        parser.error("请设置 PERPCITY_API_KEY")
    address = args.address or resolve(args.ticker.upper(), key)
    if not re.fullmatch("0x[0-9a-f]{40}", address):
        parser.error("合约地址格式错误")
    db = sqlite3.connect(args.db)
    db.execute("PRAGMA journal_mode=WAL")
    while True:
        start = time.monotonic()
        record(db, address, get("/" + address, key))
        if args.once:
            break
        time.sleep(max(0, start + args.interval - time.monotonic()))


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass

