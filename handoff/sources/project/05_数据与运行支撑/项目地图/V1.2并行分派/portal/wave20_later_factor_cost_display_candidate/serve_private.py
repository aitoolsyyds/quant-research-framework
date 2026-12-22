"""Drive the original Portal server with the two private candidate modules."""
import importlib.util
import json
import os
from pathlib import Path
import sys
from urllib.parse import unquote, urlsplit

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent))
from prepare import DOMAIN, ENGINE, HERE, need, pin


def isolate(state):
    def audit(event, args):
        if event in ("socket.bind", "socket.connect"):
            need(args[1][0] in ("127.0.0.1", "::1"), "PRIVATE_LOOPBACK_ONLY")
        if event == "sqlite3.connect":
            address = str(args[0])
            uri = urlsplit(address)
            if uri.scheme == "file" and "mode=ro" in uri.query.split("&"):
                return
            path = unquote(uri.path) if uri.scheme == "file" else address
            need(Path(path).resolve().is_relative_to(state), "NO_CANONICAL_DATABASE_WRITES")
        if event == "open" and not isinstance(args[0], int):
            flags = args[2] or 0
            path = Path(os.fsdecode(args[0])).resolve()
            if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                need(path.is_relative_to(state), "PRIVATE_STATE_ONLY")
    sys.addaudithook(audit)


def main(mode, state_arg):
    state = Path(state_arg)
    need(state.resolve() == state and state.name == "state" and state.parent.is_relative_to(HERE)
         and mode in ("baseline", "candidate"), "EXACT_PRIVATE_STATE_ONLY")
    state.mkdir(exist_ok=True)
    isolate(state)
    binding = json.loads((HERE / "PATCH_BINDING.json").read_bytes())
    sys.path.insert(0, str(ENGINE))
    for name in ("data.py", "page.py"):
        canonical = DOMAIN / name
        need(pin(canonical) == binding["canonical_original"][name], "ORIGINAL_PORTAL_SOURCE_HASH_CHANGED")
        if mode == "candidate":
            candidate = HERE / name
            need(pin(candidate) == binding["files"][name], "PRIVATE_CANDIDATE_SOURCE_HASH_CHANGED")
            key = "domains.historical_performance." + canonical.stem
            spec = importlib.util.spec_from_file_location(key, canonical)
            module = importlib.util.module_from_spec(spec)
            sys.modules[key] = module
            exec(compile(candidate.read_bytes(), str(canonical), "exec"), vars(module))
    import serve

    sys.argv = [str(ENGINE / "serve.py"), "--port", "0", "--state-dir", str(state)]
    serve.main()


if __name__ == "__main__":
    main(*sys.argv[1:])
