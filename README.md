# chimera-ctioenviroment

Chimera weather stations for Cerro Tololo, read from other observatories'
services:

- `LCOGTWeather`: the LCO weather API (temperature, dew point, humidity,
  pressure, wind and the Boltwood sky transparency).
- `CTIOWeather`: the Blanco telescope weather station, from the BECS MySQL
  database.
- `CTIOSeeing`: the Blanco DIMM (DIMM2), from the same database.

This is a plugin for the [Chimera observatory control system](https://github.com/astroufsc/chimera).

All three return plain floats in the units of chimera's weather interface
(Celsius, %, Pa, m/s, degrees, arcsec), NaN for a value they do not have,
and `get_last_measurement_time()` in UT. Each polls its source in the control
loop, so reading a value never waits on the network.

**`CTIOWeather` and `CTIOSeeing` are not verified since the port to Python
3:** the BECS database has not been reachable to test them. Their query,
columns and units are those of the Python 2 version, tested here against a
sqlite file with the same tables.

## Installation

```bash
pip install -U git+https://github.com/astroufsc/chimera-ctioenviroment.git
```

## Configuration Example

```yaml
weatherstation:
  - name: lcogt
    type: LCOGTWeather
    # url: https://weather-api.lco.global/query
    # site: lsc               # LCO site code
    # check_interval: 120     # seconds
    # max_datum_age: 600      # seconds behind the newest datum
    # pressure_unit: mmHg

  - name: blanco_ws
    type: CTIOWeather
    uri: mysql://user:password@host/database  # required
    check_interval: 60
    # pressure_unit: hPa

  - name: blanco_seeing
    type: CTIOSeeing
    uri: mysql://user:password@host/database  # required
    check_interval: 300
```

A plain `mysql://` URI connects with PyMySQL; `timeout` (10 s) bounds the
connection and each read. The password is masked in the log.

### LCOGTWeather

Every `check_interval` seconds it asks the API for the newest record of
each datum (`/query?site=lsc&datumname=Weather%20Humidity%20Value`, ...).
A datum that fails keeps its last record. A datum whose time stamp is more
than `max_datum_age` seconds behind the newest one reads NaN, so a stopped
Boltwood is not read as the current transparency.
`get_last_measurement_time()` is the newest time stamp.

The pressure datum is read as mmHg, as the Python 2 version did; this was
not checked against the API. Set `pressure_unit` (`hPa`, `mbar`, `mmHg`,
`Pa`) if it turns out to be another unit.

### CTIOWeather

Reads the newest row of `weather`: `temp` (Celsius), `hum` (%), `pres`,
`wspeed` (mph), `wdir` (degrees). The dew point is computed from temperature
and humidity (Arden Buck). `pres` is read as hPa: read as mmHg, the Python 2
version reported about 104 kPa, more than sea-level pressure.

### CTIOSeeing

Reads the newest row of `DIMM2_SEEING`: `seeing` (arcsec), `airmass`, and
`flux_s1 + flux_s2` as the flux. `seeing_at_zenith()` is NaN: the table has
no such value.

## Development

### Setup Development Environment

```bash
# Clone the repository
git clone https://github.com/astroufsc/chimera-ctioenviroment.git
cd chimera-ctioenviroment

# Install dependencies
uv sync

# Install pre-commit hooks
uv run pre-commit install --install-hooks
```

### Running Tests

```bash
uv run pytest
```

### Code Quality

This project uses:
- [Ruff](https://docs.astral.sh/ruff/) for linting and formatting
- [pre-commit](https://pre-commit.com/) for automated checks

```bash
# Run linter
uv run ruff check

# Run formatter
uv run ruff format

# Run all pre-commit hooks
uv run pre-commit run --all-files
```

## License

GPL-2.0-or-later

## Contact

For more information, contact us on chimera's discussion list:
https://groups.google.com/forum/#!forum/chimera-discuss

Bug reports and patches are welcome and can be sent over our GitHub page:
https://github.com/astroufsc/chimera-ctioenviroment
