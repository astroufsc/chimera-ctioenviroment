# SPDX-FileCopyrightText: 2015-present William Schoenell <wschoenell@gmail.com>
# SPDX-License-Identifier: GPL-2.0-or-later
"""Weather and Boltwood sky transparency from the LCO weather API."""

import datetime
import math
from urllib.parse import quote, urlencode

import requests
from chimera.instruments.weatherstation import WeatherStationBase
from chimera.interfaces.weatherstation import (
    WeatherHumidity,
    WeatherPressure,
    WeatherTemperature,
    WeatherTransparency,
    WeatherWind,
)

from chimera_ctioenviroment.instruments.ctioweather import (
    PRESSURE_UNITS,
    check_pressure_unit,
)

# value -> the API's datumname
DATUMS = {
    "humidity": "Weather Humidity Value",
    "temperature": "Weather Air Temperature Value",
    "wind_speed": "Weather Wind Speed Value",
    "wind_direction": "Weather Wind Direction Value",
    "dew_point": "Weather Dew Point Value",
    "pressure": "Weather Barometric Pressure Value",
    "sky_transparency": "Boltwood Transparency Measure",
}

TIMESTAMP_FORMAT = "%Y/%m/%d %H:%M:%S"  # UT


class LCOGTWeather(
    WeatherStationBase,
    WeatherTemperature,
    WeatherHumidity,
    WeatherPressure,
    WeatherWind,
    WeatherTransparency,
):
    """
    Polls each datum every ``check_interval`` seconds. A datum more than
    ``max_datum_age`` seconds behind the newest reads NaN, so a stopped
    Boltwood is not taken for a clear sky.
    """

    __config__ = {
        "model": "LCOGT weather",
        "url": "https://weather-api.lco.global/query",
        "site": "lsc",  # LCO site code
        "check_interval": 120,  # seconds between two polls
        "timeout": 30.0,  # seconds per request
        "max_datum_age": 600,  # seconds behind the newest datum
        # unit of the barometric pressure datum (Python 2's mmHg, unchecked)
        "pressure_unit": "mmHg",
    }

    def __init__(self):
        super().__init__()
        self._records = {}  # value -> (time stamp, value)

    def __start__(self):
        check_pressure_unit(self["pressure_unit"])
        self.set_hz(1.0 / self["check_interval"])

    def _query_url(self, datum):
        query = urlencode({"site": self["site"], "datumname": datum}, quote_via=quote)
        return f"{self['url']}?{query}"

    def _fetch(self, datum):
        response = requests.get(self._query_url(datum), timeout=self["timeout"])
        response.raise_for_status()
        record = response.json()[-1]
        stamp = datetime.datetime.strptime(record["TimeStamp"], TIMESTAMP_FORMAT)
        return stamp.replace(tzinfo=datetime.UTC), float(record["Value"])

    def control(self):
        failed = []
        for name, datum in DATUMS.items():
            try:
                self._records[name] = self._fetch(datum)
            except (requests.RequestException, ValueError, LookupError, TypeError):
                # LookupError: no record; TypeError: a null value
                failed.append(datum)
        if failed:
            self.log.warning(f"LCO weather API: no new {', '.join(failed)}")
        return True

    def _newest(self):
        records = list(self._records.values())
        return max(stamp for stamp, _ in records) if records else None

    def _value(self, name):
        record = self._records.get(name)
        if record is None:
            return math.nan
        stamp, value = record
        age = self._newest() - stamp
        if age > datetime.timedelta(seconds=self["max_datum_age"]):
            return math.nan
        return value

    def get_last_measurement_time(self):
        newest = self._newest()
        if newest is None:
            return None
        return newest.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3]

    def humidity(self):
        return self._value("humidity")

    def temperature(self):
        return self._value("temperature")

    def dew_point(self):
        return self._value("dew_point")

    def wind_speed(self):
        return self._value("wind_speed")  # m/s

    def wind_direction(self):
        return self._value("wind_direction")

    def pressure(self):
        return self._value("pressure") * PRESSURE_UNITS[self["pressure_unit"]]

    def sky_transparency(self):
        return self._value("sky_transparency")
