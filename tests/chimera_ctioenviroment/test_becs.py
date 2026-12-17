# SPDX-FileCopyrightText: 2015-present William Schoenell <wschoenell@gmail.com>
# SPDX-License-Identifier: GPL-2.0-or-later
"""CTIOWeather and CTIOSeeing against a sqlite file with the BECS tables, queried
as the Python 2 version did.
"""

import math

import pytest
from chimera.core.exceptions import ChimeraObjectException

from chimera_ctioenviroment.instruments.ctioseeing import CTIOSeeing
from chimera_ctioenviroment.instruments.ctioweather import CTIOWeather

from .conftest import wait_for
from .fakes import free_port, make_becs


@pytest.fixture
def becs(tmp_path):
    return make_becs(tmp_path / "becs.sqlite")


def add(manager, cls, name, **config):
    station = manager.add_class(cls, name, {"check_interval": 3600, **config})
    assert wait_for(lambda: station.get_last_measurement_time() is not None)
    return station


def test_weather_newest_row_in_canonical_units(manager, becs):
    station = add(manager, CTIOWeather, "blanco_ws", uri=becs)
    assert station.get_last_measurement_time() == "2016-04-14T03:57:01.000"
    assert station.temperature() == 13.0
    assert station.humidity() == 54.0
    assert round(station.dew_point(), 2) == 3.91  # as the Python 2 version showed
    assert round(station.wind_speed(), 2) == 7.30  # mph in the table
    assert station.wind_direction() == 19.0
    assert station.pressure() == 78000.0  # hPa in the table


def test_weather_pressure_read_as_mmhg_matches_the_python2_value(manager, becs):
    station = add(manager, CTIOWeather, "blanco_ws", uri=becs, pressure_unit="mmHg")
    assert round(station.pressure(), 2) == 103991.46


def test_weather_metadata(manager, becs):
    station = add(manager, CTIOWeather, "blanco_ws", uri=becs)
    cards = {card[0]: card[1] for card in station.get_metadata(None)}
    assert cards["ENVDATE"] == "2016-04-14T03:57:01.000"
    assert cards["ENVTEM"] == 13.0
    assert cards["ENVDEW"] == 3.91
    assert "ENVSKT" not in cards


def test_seeing_newest_row(manager, becs):
    station = add(manager, CTIOSeeing, "blanco_seeing", uri=becs)
    assert station.get_last_measurement_time() == "2016-04-13T10:18:36.000"
    assert station.seeing() == 1.08
    assert station.airmass() == 1.06
    assert station.flux() == 27595.0  # flux_s1 + flux_s2
    assert math.isnan(station.seeing_at_zenith())


def test_resolve_by_name_and_as_weather_stations(manager, becs):
    add(manager, CTIOWeather, "blanco_ws", uri=becs)
    add(manager, CTIOSeeing, "blanco_seeing", uri=becs)
    for location in ("/CTIOWeather/blanco_ws", "/CTIOSeeing/blanco_seeing"):
        assert manager.get_proxy(location).ping(), location
    assert manager.get_proxy("/CTIOSeeing/blanco_seeing").features("WeatherSeeing")


def test_no_data_reads_nan():
    station = CTIOWeather()
    assert station.get_last_measurement_time() is None
    assert math.isnan(station.temperature())
    assert math.isnan(station.dew_point())


def test_unreachable_mysql_is_logged_once_without_the_password(chimera_log):
    station = CTIOWeather()
    station["uri"] = f"mysql://user:s3cret@127.0.0.1:{free_port()}/database"
    station["timeout"] = 2.0
    station.__start__()
    station.control()
    station.control()
    errors = [r for r in chimera_log.records if r.levelname == "ERROR"]
    assert len(errors) == 1
    assert "mysql://user:***@127.0.0.1" in errors[0].getMessage()
    assert "Can't connect to MySQL server" in errors[0].getMessage()
    assert "s3cret" not in chimera_log.text
    assert station.get_last_measurement_time() is None
    station.__stop__()


def test_recovery_is_logged(becs, tmp_path, chimera_log):
    station = CTIOWeather()
    station["uri"] = f"sqlite:///{tmp_path}/missing/becs.sqlite"
    station.__start__()
    station.control()
    station.__stop__()
    station["uri"] = becs
    station.__start__()
    station.control()
    assert "answers again" in chimera_log.text
    assert station.temperature() == 13.0
    station.__stop__()


@pytest.mark.parametrize("cls", [CTIOWeather, CTIOSeeing])
def test_missing_uri_fails_at_start(manager, chimera_log, cls):
    with pytest.raises(ChimeraObjectException):
        manager.add_class(cls, "becs")
    assert "uri is not set" in chimera_log.text
