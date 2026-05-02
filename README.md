# hdbpp-ts-ingest

Standalone Tango pull-event ingest prototype focused on TimescaleDB through the existing HDB++ backend chain.

## Schema compatibility

This project now writes through `libhdbpp` + `libhdb++timescale.so`, using the same API calls as `hdbpp-es`:

- `add_attribute(...)`
- `insert_event(...)`
- `insert_events(...)`

That means table selection, attribute-id lookup, and row format are handled by the existing Timescale backend and therefore match the previous event subscriber schema behavior.

No custom SQL table creation is done in this project.

## Scope

- Pull events from Tango attribute queues using one `DeviceProxy` per device
  (`DeviceProxy::subscribe_event(attr, ..., queue_size, ...)` + `get_events(...)`).
- Optionally write source attribute event configuration before subscribing.
- Subscribe to `ATTR_CONF_EVENT` and refresh cached attribute metadata when Tango reports configuration changes.
- Batch by row count or age.
- Flush batches via `hdbpp::AbstractDB` backend API.

## Dependency choices

- `cppTango`: pull event subscription and event payloads.
- `libhdbpp` (dynamic loader): keeps backend contract identical to `hdbpp-es`.
- `libhdb++timescale.so`: Timescale-specific backend loaded at runtime by `libhdbpp`.
- `C++20 stdlib`.

Not included on purpose:

- `Boost`
- custom SQL/ORM layer

## Build

```bash
cd hdbpp-ts-ingest
cmake -S . -B build
cmake --build build -j
```

## Run

```bash
./build/hdbpp-ts-ingest \
  --connect-string "user=hdb-user password=secret host=localhost port=5432 dbname=hdb" \
  --attr "sys/tg_test/1/double_scalar" \
  --attr "sys/tg_test/1/long_scalar" \
  --event-mode auto \
  --event-config "archive_period=1000;archive_abs_change=0" \
  --queue-size 128 \
  --batch-rows 8192 \
  --batch-age-ms 2 \
  --verbose
```

If needed, pass explicit backend library path/name:

```bash
--libname /usr/local/lib/libhdb++timescale.so
```

You can also add extra backend options:

```bash
--lib-option logging_level=debug
--lib-option log_console=true
```

## Local Tango Runtime (Pixi)

Three Pixi tasks are provided for local Tango runtime checks with `TangoTest`:

```bash
cd hdbpp-ts-ingest
pixi run start-databased
pixi run start-tangotest
pixi run probe-all-attrs
```

`probe-all-attrs` reads every attribute on `sys/tg_test/1` and tries `archive` then `change` subscription for each.

## Notes

- `--no-add-attributes` disables startup `add_attribute(...)` calls if attributes are already configured.
- `--dry-run` skips backend writes.
- `--event-config "key=value;..."` updates the source Tango attribute event configuration before subscription. Supported
  keys are `archive_rel_change`, `archive_abs_change`, `archive_period`, `change_rel_change`, `change_abs_change`, and
  `periodic_event_period`. Omit it to preserve the existing source-device configuration.
- `--attr-file` accepts the same simple shape as the old `AttributeListFile`: one attribute per line, optionally followed
  by semicolon-separated `key=value` entries. `context=...` and `ttl=...` are accepted for compatibility and ignored by
  this standalone ingestor; event config keys override `--event-config` for that attribute.
- Event names are normalized to the subscription names before write to keep lookup consistent with configured attributes.
- Attribute names must be passed as `<device>/<attribute>` so subscriptions can be grouped by device.
