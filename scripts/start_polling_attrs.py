#!/usr/bin/env python3

import argparse
import os
from pathlib import Path
from urllib.parse import urlparse

import tango


def attr_name_from_entry(entry: str) -> str:
    return entry.split(";", 1)[0].strip()


def split_device_attr(full_name: str) -> tuple[str, str]:
    if full_name.startswith("tango://"):
        parsed = urlparse(full_name)
        full_name = parsed.path.lstrip("/")

    parts = full_name.rsplit("/", 1)
    if len(parts) != 2 or not parts[0] or not parts[1]:
        raise ValueError(f"Attribute must be <device>/<attribute>: {full_name}")

    return parts[0], parts[1]


def read_attr_file(path: Path) -> list[str]:
    attrs: list[str] = []
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        attrs.append(attr_name_from_entry(line))
    return attrs


def main() -> int:
    parser = argparse.ArgumentParser(description="Start Tango polling for attributes in an hdbpp-ts-ingest attr file")
    parser.add_argument("--attr-file", required=True, help="Attribute file accepted by hdbpp-ts-ingest")
    parser.add_argument("--period-ms", type=int, default=1000, help="Polling period in milliseconds")
    args = parser.parse_args()

    if not os.environ.get("TANGO_HOST"):
        raise RuntimeError("TANGO_HOST must be set, for example TANGO_HOST=localhost:11000")

    proxies: dict[str, tango.DeviceProxy] = {}
    ok = 0
    failed = 0

    for full_name in read_attr_file(Path(args.attr_file)):
        try:
            device_name, attr_name = split_device_attr(full_name)
            proxy = proxies.setdefault(device_name, tango.DeviceProxy(device_name))
            proxy.poll_attribute(attr_name, args.period_ms)
            print(f"polling {device_name}/{attr_name} period_ms={args.period_ms}")
            ok += 1
        except Exception as exc:
            print(f"skip {full_name}: {exc}")
            failed += 1

    print(f"polling summary: ok={ok} failed={failed}")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
