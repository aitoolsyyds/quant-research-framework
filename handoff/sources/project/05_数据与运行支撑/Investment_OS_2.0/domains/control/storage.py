"""Side-effect-free path definitions. Always validate before touching managed state."""
import importlib.util
import os
from pathlib import Path
import stat

PORTAL = Path(__file__).resolve().parents[2]
PROJECT = PORTAL.parents[1]
spec = importlib.util.spec_from_file_location("quant_results_volume", PROJECT / "tools/quant_results_volume.py")
guard = importlib.util.module_from_spec(spec)
spec.loader.exec_module(guard)
ENTRY = PORTAL / "local"
STATE = guard.ROOT / ENTRY.relative_to(PROJECT)
DATABASES = ("policies.sqlite3", "opportunities.sqlite3", "research-integrations/jobs.sqlite3",
             "control.sqlite3")


def regular_file(path):
    """A missing file can be created explicitly. A dangling link is never missing."""
    try:
        info = path.lstat()
    except FileNotFoundError:
        return False
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise RuntimeError(f"Unsafe state file: {path.name}")
    return True


def verify_state(state, *, initializing=False):
    """Refuse symlink redirection, absent disks and unregistered state roots."""
    state = Path(state)
    temp = guard.ROOT / ".临时计算"
    if state != STATE and (state == temp or not state.is_relative_to(temp)):
        raise RuntimeError("Use the registered state or an isolated T7 test directory")
    if state != state.resolve() or state.is_symlink():
        raise RuntimeError("State must use a direct directory on T7")
    guard.require_external_output(state)
    if state == STATE:
        if (not ENTRY.is_symlink() or ENTRY.parent / ENTRY.readlink() != STATE
                or ENTRY.resolve(strict=not initializing) != STATE):
            raise RuntimeError("Unregistered Portal state link")
    if not state.is_dir() and (not initializing or state.exists()):
        raise RuntimeError("State is not initialized")
    jobs = state / "research-integrations"
    if jobs.is_symlink() or (jobs.exists() and (not jobs.is_dir() or jobs.stat().st_dev != state.stat().st_dev)):
        raise RuntimeError("Refusing redirected jobs directory")
    for name in (*DATABASES, ".initialize.lock", "research-integrations/.owner.lock"):
        regular_file(state / name)
    return state


def verify_storage():
    verify_state(STATE)
    check_database(STATE / "policies.sqlite3")


def check_database(path, *, create=False):
    """Reject redirects and WAL side effects before opening Portal-owned SQLite files."""
    path = Path(path)
    if path.resolve() != path:
        raise RuntimeError("Redirected database")
    exists = regular_file(path)
    for suffix in ("-journal", "-wal", "-shm"):
        sidecar = path.with_name(path.name + suffix)
        if regular_file(sidecar) and (not exists or suffix != "-journal"):
            raise RuntimeError("Unsafe database sidecar")
    if not exists:
        if create:
            return
        raise RuntimeError("Missing database")
    with path.open("rb") as source:
        header = source.read(20)
    if 2 in header[18:20]:
        raise RuntimeError("WAL storage needs a separate read-only snapshot")
    if header and (not header.startswith(b"SQLite format 3\0") or len(header) < 20):
        raise RuntimeError("Invalid database header")


def read_project_file(name, error):
    """Read only the original project path or its exact, verified T7 counterpart."""
    logical = PROJECT / name
    if ".." in logical.parts or not logical.is_relative_to(PROJECT) or logical == PROJECT:
        raise ValueError(error)
    relative = logical.relative_to(PROJECT)
    actual = logical.resolve(strict=True)
    if actual == logical:
        root = PROJECT
    elif actual == guard.ROOT / relative:
        root = guard.require_external_output(actual.parent)
    else:
        raise ValueError(error)

    # Walk from the verified root. A link swapped in after resolve cannot
    # redirect the open, even if the substitute has the same contents.
    flags = os.O_RDONLY | os.O_NOFOLLOW
    directory = os.open(root, flags | os.O_DIRECTORY)
    try:
        device = os.fstat(directory).st_dev
        for part in relative.parts[:-1]:
            child = os.open(part, flags | os.O_DIRECTORY, dir_fd=directory)
            os.close(directory)
            directory = child
        fd = os.open(relative.name, flags | os.O_NONBLOCK, dir_fd=directory)
    finally:
        os.close(directory)
    with os.fdopen(fd, "rb") as src:
        original = os.fstat(fd)
        if (not stat.S_ISREG(original.st_mode) or original.st_nlink != 1 or original.st_dev != device):
            raise ValueError(error)
        data = src.read()
        if logical.resolve(strict=True) != actual or not os.path.samestat(original, actual.lstat()):
            raise ValueError(error)
    return data


def quote_database_for_read(folder):
    """Locate the registered quote source. Never create or initialize a database."""
    if folder != STATE / "data_support":
        raise ValueError("CLOSE_BATCH_PROJECT_STATE_REQUIRED")
    verify_state(STATE)
    guard.require_external_output(folder)
    db = folder / "quote_batches.sqlite3"
    check_database(db)
    if regular_file(db.with_name(db.name + "-journal")):
        raise RuntimeError("Quote database has an active or pending transaction")
    return db
