"""Relocate the original monthly adapter with no factor or comparator changes."""
import importlib.util
import os
from pathlib import Path
import sys

from resume_monthly import HERE, checked, doc, pin, need


def install_write_boundary(run):
    def within(path):
        if isinstance(path, int):
            return
        resolved = Path(os.fsdecode(path)).resolve()
        if not resolved.is_relative_to(run):
            raise PermissionError(f"Write outside monthly run: {resolved}")

    def audit(event, args):
        if event == "open":
            path, mode, flags = args
            if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND):
                within(path)
        elif event in {"os.mkdir", "os.remove", "os.rmdir", "os.chmod", "os.chown", "os.utime"}:
            within(args[0])
        elif event in {"os.rename", "os.link", "os.symlink"}:
            within(args[0])
            within(args[1])
        elif event == "subprocess.Popen":
            need(args[0] == "/bin/ps" and args[1] == ["/bin/ps", "-o", "rss=", "-p", str(os.getpid())],
                 "Unexpected subprocess from frozen monthly entry")
        elif event in {"socket.connect", "os.system", "os.exec", "os.posix_spawn"}:
            raise PermissionError(f"Monthly adapter disallows {event}")

    sys.addaudithook(audit)


def main():
    run, phase, scope = sys.argv[1:]
    run = Path(run).resolve()
    need(run.is_relative_to(HERE) and run.name == scope and phase in {"compute", "check"}, "Exact isolated scope")
    install_write_boundary(run)
    node = doc(run / f"{scope}.native_plan.json")
    binding = node["isolated_binding"]
    original = checked(binding["frozen_entry"])
    need(pin(Path(__file__)) == binding["adapter"], "Isolated adapter drift")
    old = doc(checked(binding["frozen_original_node"]))
    source = original.read_text()
    if phase == "compute":
        lifecycle = checked(binding["lifecycle"])
        spec = importlib.util.spec_from_file_location("_frozen_monthly_lifecycle", lifecycle)
        patch = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(patch)
        start = "loaded = annual.binding(scope, adoption, policy, inventory, row)"
        need(source.count(start) == 1, "Exact validated lifecycle insertion")
        source = source.replace(start, start + "\npatch_evidence = lifecycle.install(loaded[0], lifecycle_events)")
        source += (
            '\nloaded[0].save(out / "producer_attempts/001/LIFECYCLE_BOUNDARY_EVENTS.json",'
            ' dict(patch=patch_evidence, events=lifecycle_events, math_changed=False))\n'
        )
    else:
        patch = None
    sys.argv = [str(original), phase, scope]
    exec(compile(source, str(original), "exec"), {
        "__file__": str(run / original.name), "__name__": "__main__",
        "lifecycle": patch, "lifecycle_events": [],
    })


if __name__ == "__main__":
    main()
