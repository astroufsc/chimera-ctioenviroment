# SPDX-FileCopyrightText: 2015-present William Schoenell <wschoenell@gmail.com>
# SPDX-License-Identifier: GPL-2.0-or-later
"""The Blanco telescope weather station, from the BECS database.

Not verified against the database since the port to Python 3.
"""

import math

from chimera.core.exceptions import ChimeraException
from chimera.instruments.weatherstation import WeatherStationBase
from chimera.interfaces.weatherstation import (
    WeatherHumidity,
    WeatherPressure,
    WeatherTemperature,
    WeatherWind,
)

from chimera_ctioenviroment.instruments.becs import BECSReader, as_float, as_utc

MPH = 0.44704  # m/s

# pressure unit -> Pa
PRESSURE_UNITS = {"hPa": 100.0, "mbar": 100.0, "mmHg": 133.322387415, "Pa": 1.0}


def check_pressure_unit(unit):
    if unit not in PRESSURE_UNITS:
        raise ChimeraException(
            f"pressure_unit {unit!r} is not one of {', '.join(PRESSURE_UNITS)}"
        )


def dew_point(temperature, humidity):
    """
    Dew point in Celsius via the Arden Buck equation
    (https://en.wikipedia.org/wiki/Dew_point).
    """
    b, c, d = 18.678, 257.14, 235.5
    if not humidity > 0:
        return math.nan  # log(0) at 0 %RH, and no reading at all
    t = temperature
    gamma = math.log(humidity / 100.0 * math.exp((b - t / d) * (t / (c + t))))
    return c * gamma / (b - gamma)


class CTIOWeather(
    BECSReader,
    WeatherStationBase,
    WeatherTemperature,
    WeatherHumidity,
    WeatherPressure,
    WeatherWind,
):
    QUERY = (
        "select time, temp, hum, pres, wdir, wspeed from weather"
        " order by time DESC LIMIT 1"
    )

    __config__ = {
        "model": "CTIO BLANCO telescope weather station",
        "check_interval": 3 * 60,  # seconds between two queries
        "uri": None,  # mysql://user:password@host/database
        "timeout": 10.0,  # seconds to connect and to read
        # unit of the pres column: hPa (about 780 at the summit), not mmHg
        "pressure_unit": "hPa",
    }

    def __init__(self):
        super().__init__()
        self._values = {}

    def __start__(self):
        check_pressure_unit(self["pressure_unit"])
        super().__start__()

    def _update(self, row):
        self._values = {
            "temperature": as_float(row["temp"]),
            "humidity": as_float(row["hum"]),
            "pressure": as_float(row["pres"]) * PRESSURE_UNITS[self["pressure_unit"]],
            "wind_speed": as_float(row["wspeed"]) * MPH,
            "wind_direction": as_float(row["wdir"]),
        }
        self._row_time = as_utc(row["time"])

    def _value(self, name):
        return self._values.get(name, math.nan)

    def temperature(self):
        return self._value("temperature")

    def dew_point(self):
        return dew_point(self.temperature(), self.humidity())

    def humidity(self):
        return self._value("humidity")

    def pressure(self):
        return self._value("pressure")

    def wind_speed(self):
        return self._value("wind_speed")

    def wind_direction(self):
        return self._value("wind_direction")
