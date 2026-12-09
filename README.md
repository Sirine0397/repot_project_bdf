# World air route network

This project builds a pipeline on Onyxia that answers two questions on the OpenFlights route network: which airports are
the best connected, and how much the largest airlines depend on a single hub. Scripts are written in Python and SQL and
the project uses [uv](https://docs.astral.sh/uv/).

## Usage

```bash
uv run download-openflights -h
#> usage: download-openflights [-h] [-o OUTPUT_DIR]
```
