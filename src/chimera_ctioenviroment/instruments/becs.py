# SPDX-FileCopyrightText: 2015-present William Schoenell <wschoenell@gmail.com>
# SPDX-License-Identifier: GPL-2.0-or-later
"""Read the newest row of a table in the Blanco BECS MySQL database.

Not verified against the database since the port to Python 3.
"""

import datetime
import math

import sqlalchemy
from chimera.core.chimeraobject import ChimeraObject
from chimera.core.exceptions import ChimeraException
from sqlalchemy.engine.url import make_url


def as_utc(value):
    """A BECS time column (UT) as an aware datetime; sqlite gives text."""
    if isinstance(value, str):
        value = datetime.datetime.fromisoformat(value)
    return value.replace(tzinfo=datetime.UTC)


def as_float(value):
    return math.nan if value is None else float(value)


class BECSReader(ChimeraObject):
    """
    Runs ``QUERY`` every ``check_interval`` seconds; ``_update(row)`` turns
    the newest row into values, so getters never wait on the database.
    """

    QUERY = None

    def __init__(self):
        super().__init__()
        self._engine = None
        self._row_time = None
        self._failing = False

    def __start__(self):
        if not self["uri"]:
            raise ChimeraException("uri is not set: give the BECS database URI")
        url = make_url(self["uri"])
        connect_args = {}
        if url.drivername == "mysql":
            url = url.set(drivername="mysql+pymysql")
        if url.drivername.startswith("mysql"):
            connect_args = {
                "connect_timeout": self["timeout"],
                "read_timeout": self["timeout"],
            }
        self._engine = sqlalchemy.create_engine(
            url, pool_recycle=3600, connect_args=connect_args
        )
        self.set_hz(1.0 / self["check_interval"])

    def __stop__(self):
        if self._engine is not None:
            self._engine.dispose()

    def control(self):
        self.log.debug("Querying BECS...")
        try:
            with self._engine.connect() as connection:
                row = connection.execute(sqlalchemy.text(self.QUERY)).fetchone()
        except Exception as e:
            # once per outage: the database can stay away for months
            log = self.log.debug if self._failing else self.log.error
            log(f"BECS query on {make_url(self['uri'])!r} failed: {e}")
            self._failing = True
            return True
        if self._failing:
            self.log.info(f"BECS query on {make_url(self['uri'])!r} answers again")
            self._failing = False
        if row is None:
            self.log.warning("BECS query returned no row")
            return True
        self._update(row._mapping)
        return True

    def _update(self, row):
        raise NotImplementedError

    def get_last_measurement_time(self):
        if self._row_time is None:
            return None
        return self._row_time.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3]
