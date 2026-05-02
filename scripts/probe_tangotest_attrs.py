#!/usr/bin/env python3

import argparse
import sys
import tango


def main() -> int:
    parser = argparse.ArgumentParser(description="Read and subscribe all attributes on a Tango device")
    parser.add_argument("--device", default="sys/tg_test/1", help="Tango device name")
    parser.add_argument("--queue-size", type=int, default=8, help="Subscription queue size")
    args = parser.parse_args()

    proxy = tango.DeviceProxy(args.device)
    attrs = sorted(proxy.get_attribute_list())

    print(f"Device: {args.device}")
    print(f"Attributes discovered: {len(attrs)}")

    read_ok = 0
    read_fail = []
    sub_ok = 0
    sub_fail = []

    for attr in attrs:
        full = f"{args.device}/{attr}"

        try:
            proxy.read_attribute(attr)
            read_ok += 1
            read_status = "read=ok"
        except Exception as exc:
            read_fail.append((full, str(exc)))
            read_status = "read=fail"

        subscribed = False
        mode_used = ""

        for mode_name, mode in (("archive", tango.EventType.ARCHIVE_EVENT), ("change", tango.EventType.CHANGE_EVENT)):
            try:
                event_id = proxy.subscribe_event(attr, mode, args.queue_size, False)
                proxy.unsubscribe_event(event_id)
                subscribed = True
                mode_used = mode_name
                sub_ok += 1
                break
            except Exception:
                continue

        if not subscribed:
            sub_fail.append((full, "archive+change subscription failed"))
            sub_status = "sub=fail"
        else:
            sub_status = f"sub=ok({mode_used})"

        print(f"{full}: {read_status}, {sub_status}")

    print("\nSummary")
    print(f"read ok: {read_ok}/{len(attrs)}")
    print(f"subscribe ok: {sub_ok}/{len(attrs)}")

    if read_fail:
        print("\nRead failures:")
        for name, error in read_fail:
            print(f"- {name}: {error}")

    if sub_fail:
        print("\nSubscribe failures:")
        for name, error in sub_fail:
            print(f"- {name}: {error}")

    return 0 if not read_fail and not sub_fail else 1


if __name__ == "__main__":
    raise SystemExit(main())
