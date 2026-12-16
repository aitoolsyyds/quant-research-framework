"""Read only the current upstream release state. Never start research jobs."""
import argparse
import json
from domains.data_support.releases import release_status


def main(argv=None):
    parser = argparse.ArgumentParser(allow_abbrev=False, description="投资研究只读检查")
    parser.add_argument("action", choices=("status",))
    parser.parse_args(argv)
    try:
        status = release_status()
    except (OSError, RuntimeError, TypeError, KeyError, ValueError) as error:
        parser.exit(2, f"无法确认数据版本，未读取研究数据。{type(error).__name__}\n")
    print(json.dumps(dict(release=status, operation="metadata_only", execution_eligible=False),
                     ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    main()
