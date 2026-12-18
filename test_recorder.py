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
