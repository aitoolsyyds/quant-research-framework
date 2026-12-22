"""Use the original resource-bounded supervisor for the bundle-3-only child."""
from types import ModuleType
from restore_bundle import ARCHIVE_SHA, BUNDLE, EXPANDED, HERE, pinned, preflight

SUPERVISOR = EXPANDED / "cross_root_restore_candidate/supervise_restore.py"
SUPERVISOR_SHA = "b55afd94b9570a0e33ea5a00380c6ba18efcbc90cfac8860b5133572424f01ab"

if __name__ == "__main__":
    preflight(BUNDLE, None, ARCHIVE_SHA)
    namespace = ModuleType("_bundle3_exact_cold_supervisor")
    namespace.__file__ = str(SUPERVISOR)
    exec(compile(pinned(SUPERVISOR, SUPERVISOR_SHA), str(SUPERVISOR), "exec"), vars(namespace))
    if namespace.HERE != HERE:
        raise ValueError("BUNDLE3_PRIVATE_SUPERVISOR")
    raise SystemExit(namespace.supervise(BUNDLE))
