# SPDX-FileCopyrightText: 2015-present William Schoenell <wschoenell@gmail.com>
# SPDX-License-Identifier: GPL-2.0-or-later
"""LCOGTWeather against a local stand-in for the LCO weather API."""

import math

import pytest
from chimera.core.exceptions import ChimeraObjectException

from chimera_ctioenviroment.instruments.lcogtweather import LCOGTWeather

from .conftest import wait_for
from .fakes import FakeLCOWeatherAPI

MMHG = 133.322387415


@pytest.fixture
def api():
    fake = FakeLCOWeatherAPI()
    yield fake
    fake.close()


@pytest.fixture
def lcogt(manager, api):
    station = manager.add_class(
        LCOGTWeather, "lcogt", {"url": api.url, "check_interval": 3600}
    )
    assert wait_for(lambda: station.get_last_measurement_time() is not None)
    return station


def standalone(api, **config):
    station = LCOGTWeather()
    station["url"] = api.url
    for key, value in config.items():
        station[key] = value
    return station


def test_newest_records_in_canonical_units(lcogt):
    assert lcogt.get_last_measurement_time() == "2026-12-10T03:14:30.000"
    assert lcogt.humidity() == 23.5
    assert lcogt.temperature() == 12.4
    assert lcogt.dew_point() == -9.6
    assert lcogt.wind_speed() == 5.1
    assert lcogt.wind_direction() == 210.0
    assert lcogt.pressure() == pytest.approx(585.2 * MMHG)
    assert lcogt.sky_transparency() == 48.53


def test_queries_each_datum_like_the_python2_version(lcogt, api):
    assert sorted(api.requests) == [
        "/query?site=lsc&datumname=Boltwood%20Transparency%20Measure",
        "/query?site=lsc&datumname=Weather%20Air%20Temperature%20Value",
        "/query?site=lsc&datumname=Weather%20Barometric%20Pressure%20Value",
        "/query?site=lsc&datumname=Weather%20Dew%20Point%20Value",
        "/query?site=lsc&datumname=Weather%20Humidity%20Value",
        "/query?site=lsc&datumname=Weather%20Wind%20Direction%20Value",
        "/query?site=lsc&datumname=Weather%20Wind%20Speed%20Value",
    ]


def test_resolves_by_name_and_as_a_weather_station(manager, lcogt):
    for location in ("/LCOGTWeather/lcogt", "/WeatherStation/0"):
        assert manager.get_proxy(location).ping(), location
    assert lcogt.features("WeatherTransparency")
    assert not lcogt.features("WeatherSafety")


def test_metadata(lcogt):
    cards = {card[0]: card[1] for card in lcogt.get_metadata(None)}
    assert cards["ENVMOD"] == "LCOGT weather"
    assert cards["ENVDATE"] == "2026-12-10T03:14:30.000"
    assert cards["ENVSKT"] == 48.53
    assert cards["ENVPRE"] == round(585.2 * MMHG, 2)


def test_stopped_boltwood_reads_nan(api):
    api.set_newest("Boltwood Transparency Measure", TimeStamp="2026/12/10 03:00:00")
    station = standalone(api)
    station.control()
    assert math.isnan(station.sky_transparency())
    assert station.temperature() == 12.4
    assert station.get_last_measurement_time() == "2026-12-10T03:14:00.000"


def test_failed_datum_keeps_its_last_record(api, chimera_log):
    station = standalone(api)
    station.control()
    api.fail.add("Boltwood Transparency Measure")
    api.set_newest("Weather Air Temperature Value", Value=11.0)
    station.control()
    assert station.temperature() == 11.0
    assert station.sky_transparency() == 48.53
    assert "no new Boltwood Transparency Measure" in chimera_log.text


@pytest.mark.parametrize(
    "fields",
    [{"Value": None}, {"TimeStamp": ""}, {"Value": "Unknown"}],
)
def test_bad_record_is_skipped(api, fields):
    api.set_newest("Weather Humidity Value", **fields)
    station = standalone(api)
    station.control()
    assert math.isnan(station.humidity())
    assert station.temperature() == 12.4


def test_api_down_reads_nan(api, chimera_log):
    api.fail.update(name for name in api.datums)
    station = standalone(api)
    station.control()
    assert station.get_last_measurement_time() is None
    assert math.isnan(station.sky_transparency())
    assert "LCO weather API: no new" in chimera_log.text


def test_pressure_unit_from_config(api):
    station = standalone(api, pressure_unit="hPa")
    station.control()
    assert station.pressure() == pytest.approx(58520.0)


def test_unknown_pressure_unit_fails_at_start(manager, api, chimera_log):
    with pytest.raises(ChimeraObjectException):
        manager.add_class(
            LCOGTWeather, "lcogt", {"url": api.url, "pressure_unit": "atm"}
        )
    assert "pressure_unit 'atm' is not one of" in chimera_log.text
