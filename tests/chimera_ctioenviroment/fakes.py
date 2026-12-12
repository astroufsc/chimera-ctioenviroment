# SPDX-FileCopyrightText: 2015-present William Schoenell <wschoenell@gmail.com>
# SPDX-License-Identifier: GPL-2.0-or-later
"""Local stand-ins for the LCO weather API and the BECS database."""

import copy
import json
import socket
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

LCO_API_FIXTURE = Path(__file__).parent / "data" / "lco_weather_api_lsc.json"

# rows as the Python 2 plugin showed them (docs/screenshot.png): 13.00 C,
# 54 %, 7.30 m/s, 19 deg; its 103991.46 Pa was the pres column read as mmHg
WEATHER_COLUMNS = "time, temp, hum, pres, wdir, wspeed"
WEATHER_ROWS = [
    ("2016-04-14 03:55:01", 13.1, 53.0, 780.1, 21.0, 15.9),
    ("2016-04-14 03:57:01", 13.0, 54.0, 780.0, 19.0, 16.33),
]
SEEING_COLUMNS = "ut, seeing, airmass, flux_s1, flux_s2"
SEEING_ROWS = [
    ("2016-04-13 10:17:36", 1.12, 1.06, 13001.0, 13002.0),
    ("2016-04-13 10:18:36", 1.08, 1.06, 13800.0, 13795.0),
]


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class FakeLCOWeatherAPI:
    """Answers /query?site=...&datumname=... from the fixture."""

    def __init__(self):
        self.datums = json.loads(LCO_API_FIXTURE.read_text())
        self.requests = []  # raw request paths
        self.fail = set()  # datumnames answered with HTTP 500
        api = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):  # noqa: N802 (http.server's name)
                api.requests.append(self.path)
                query = parse_qs(urlsplit(self.path).query)
                name = query.get("datumname", [""])[0]
                if name in api.fail or name not in api.datums:
                    self.send_error(500)
                    return
                body = json.dumps(api.datums[name]).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self._server.server_port}/query"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def set_newest(self, datum, **fields):
        records = copy.deepcopy(self.datums[datum])
        records[-1].update(fields)
        self.datums[datum] = records

    def close(self):
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(5)


def make_becs(path):
    """A sqlite file with the two BECS tables and their recorded rows."""
    with sqlite3.connect(path) as db:
        db.execute(
            "create table weather (time DATETIME, temp REAL, hum REAL,"
            " pres REAL, wdir REAL, wspeed REAL)"
        )
        db.executemany("insert into weather values (?, ?, ?, ?, ?, ?)", WEATHER_ROWS)
        db.execute(
            "create table DIMM2_SEEING (ut DATETIME, seeing REAL, airmass REAL,"
            " flux_s1 REAL, flux_s2 REAL)"
        )
        db.executemany("insert into DIMM2_SEEING values (?, ?, ?, ?, ?)", SEEING_ROWS)
    db.close()
    return f"sqlite:///{path}"
