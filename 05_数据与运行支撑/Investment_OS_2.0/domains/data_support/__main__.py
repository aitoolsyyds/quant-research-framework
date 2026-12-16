"""Read-only discovery. This entry never acquires data or starts a scheduler."""
import argparse
import json
from . import releases


def main(argv=None):
    parser = argparse.ArgumentParser(description="只读检查数据中心发布状态和登记清单")
    parser.add_argument("action", choices=("status", "inventory"))
    action = parser.parse_args(argv).action
    try:
        if action == "status":
            output = releases.release_status()
        else:
            result = releases.inventory()
            output = {key: val for key, val in result.items() if key not in ("assets", "hashes")}
    except (ValueError, OSError, RuntimeError, KeyError, TypeError) as exc:
        parser.exit(2, f"检查未通过，未读取业务数据。{type(exc).__name__}\n")
    print(json.dumps(output, ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    main()
