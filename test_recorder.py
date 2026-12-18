import csv
import json
import math
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import recorder as r


class Tests(unittest.TestCase):
    @patch("recorder.time.time", return_value=240)
    def test_export(self, clock):
        db = sqlite3.connect(":memory:")
        market = dict(perp_address="abc", ticker="ELON-POSTS")
        for ms, price in [(0, "9"), (59999, "100"), (60000, "110"),
                          (120000, "120"), (240000, "150")]:
            body = dict(market=market, live=dict(perp_address="abc", timestamp="t",
                        mark_price="1", spot_price=price, index_price="100"))
            r.record(db, "abc", (body, json.dumps(body), {}, ms))
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "test.csv"
            r.export(db, path, None, 2)
            with path.open() as f:
                rows = list(csv.DictReader(f))
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0]["spot"], "100")
        self.assertEqual(rows[0]["fair"], "")
        self.assertAlmostEqual(float(rows[2]["basis_z_2m"]), 3)
        self.assertAlmostEqual(float(rows[2]["log_return_2m"]), math.log(1.2))

    def test_gaps(self):
        rows = [(i, 10, idx) for i, idx in enumerate([1, 2, 0, 3, 4])]
        rows.append((6, 12, 1))
        for row in r.features(rows, 2):
            self.assertEqual(row[-2:], [None, None])

    @patch("recorder.get")
    def test_resolve(self, get):
        items = [dict(ticker="ELON-POSTS", perp_address="A")]
        get.return_value = [dict(items=items, has_more=False)]
        self.assertEqual(r.resolve("ELON-POSTS", "test"), "a")
        items.append(dict(ticker="ELON-POSTS", perp_address="B"))
        with self.assertRaises(SystemExit):
            r.resolve("ELON-POSTS", "test")

    @patch("recorder.get")
    def test_sweeps(self, get):
        db = sqlite3.connect(":memory:")
        a, b = ["0x" + digit * 40 for digit in "12"]
        def page(*addresses, more=False):
            return [dict(items=[dict(perp_address=x) for x in addresses], has_more=more)]

        def detail(addr, ms):
            market = dict(perp_address=addr, ema_mark_price="110", ema_index_price="100",
                          index_price="100", ticker="SAME")
            body = dict(market=market, live=dict(perp_address=addr, spot_price="120",
                                                index_price="80", funding_per_day_usd="9.5"))
            return body, json.dumps(body), {}, ms

        get.side_effect = [page(a), detail(a, 0), page(a, more=True), page(a, b),
                           detail(a, 60000), detail(b, 120000), page(a, b),
                           TimeoutError(), detail(b, 180000)]
        self.assertEqual(r.sweep(db, "test", None), 1)
        self.assertEqual(r.sweep(db, "test", None), 2)
        self.assertEqual(r.sweep(db, "test", None), 1)
        self.assertIn("offset=1", get.call_args_list[3].args[0])
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "all.csv"
            r.export(db, path, None, 2)
            with path.open() as f:
                rows = list(csv.DictReader(f))
        self.assertEqual([row["address"] for row in rows], [a, a, b, b])
        for row in rows:
            self.assertEqual(row["log_return_2m"], "")
            self.assertEqual(row["ema_basis"], "0.1")
            self.assertEqual(row["basis"], "0.5")
            self.assertEqual(row["funding_usd_minus_ema_gap"], "-0.5")

    @patch("recorder.get")
    def test_history(self, get):
        get.return_value = [dict(items=[dict(ts="t", raw_value=7, origin="chain",
                                             index_x96=str(3 << 96)), dict(ts="u")],
                                 has_more=False)]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "index.csv"
            r.history("test", "ELON-POSTS", path)
            with path.open() as f:
                rows = list(csv.DictReader(f))
        self.assertEqual(rows[0]["index"], "3")
        self.assertEqual(rows[1]["index"], "")
