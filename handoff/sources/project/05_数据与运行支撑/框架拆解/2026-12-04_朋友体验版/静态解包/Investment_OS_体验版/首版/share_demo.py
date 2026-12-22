"""Run a synthetic Investment OS case in a personal demo workspace."""
import argparse
import secrets
from pathlib import Path
from types import SimpleNamespace

import store
from common import HERE, now, read, save
from ios import replay
from workbench import serve


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--replay", action="store_true")
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("port must be 1–65535")
    root = HERE / "demo-state"
    store.init(root)
    receipt = root / "last-demo.json"
    if args.replay or not receipt.is_file():
        run_id = now().strftime("%Y%m%dT%H%M%S") + "-demo-" + secrets.token_hex(4)
        print("Running the synthetic research, scoring, backtest and paper-account case.", flush=True)
        with store.operation(root, "personal-demo"):
            result = replay(root, root / "runs" / run_id, run_id,
                            SimpleNamespace(bars=None, provenance=None, paper=True))
            save(receipt, result)
    try:
        with serve(root, args.port, "demo", "offline", demo=True) as server:
            print(f"Demo {read(receipt)['run_id']}", flush=True)
            print(f"Open http://127.0.0.1:{server.server_port}/", flush=True)
            server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
