# SPDX-FileCopyrightText: 2015-present William Schoenell <wschoenell@gmail.com>
# SPDX-License-Identifier: GPL-2.0-or-later
"""The Blanco DIMM seeing monitor (DIMM2), from the BECS database.

Not verified against the database since the port to Python 3.
"""

import math

from chimera.instruments.weatherstation import WeatherStationBase
from chimera.interfaces.weatherstation import WeatherSeeing

from chimera_ctioenviroment.instruments.becs import BECSReader, as_float, as_utc


class CTIOSeeing(BECSReader, WeatherStationBase, WeatherSeeing):
    QUERY = (
        "select ut, seeing, airmass, flux_s1, flux_s2 from DIMM2_SEEING"
        " order by ut desc limit 1"
    )

    __config__ = {
        "model": "CTIO BLANCO seeing monitor - DIMM2",
        "type": "DIMM",
        "check_interval": 3 * 60,  # seconds between two queries
        "uri": None,  # mysql://user:password@host/database
        "timeout": 10.0,  # seconds to connect and to read
    }

    def __init__(self):
        super().__init__()
        self._values = {}

    def _update(self, row):
        self._values = {
            "seeing": as_float(row["seeing"]),
            "airmass": as_float(row["airmass"]),
            "flux": as_float(row["flux_s1"]) + as_float(row["flux_s2"]),
        }
        self._row_time = as_utc(row["ut"])

    def _value(self, name):
        return self._values.get(name, math.nan)

    def seeing(self):
        return self._value("seeing")

    def seeing_at_zenith(self):
        # DIMM2_SEEING has no zenith value; its airmass correction is unknown
        return math.nan

    def flux(self):
        return self._value("flux")

    def airmass(self):
        return self._value("airmass")
