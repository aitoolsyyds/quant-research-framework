"""Export the canonical local-entry patch and build its isolated HTTP test mirror."""
import argparse
from difflib import unified_diff
from hashlib import sha256
from pathlib import Path
import shutil
import subprocess

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
AREA = Path("05_数据与运行支撑")
PORTAL = AREA / "Investment_OS_2.0"
SOURCE = PROJECT / PORTAL / "serve.py"
BASE_SHA = "d3184dc44511e8e81b4142c39d2b63082dbb1d7a503a9bfd0eb555081827528f"


def patch_for(before):
    def once(value, old, new):
        if value.count(old) != 1:
            raise ValueError("Canonical source anchor changed")
        return value.replace(old, new)

    after = once(before, 'HISTORY_PAGE = "/apps/web/research-history"',
                 'HISTORY_PAGE = "/apps/web/research-history"\nCLOSE_REPORT_API = "/api/research-close"')
    after = once(after, '    def __init__(self, *args, history_db=None, run_id=None, opportunities_db=None, **kwargs):',
                 '    def __init__(self, *args, history_db=None, run_id=None, opportunities_db=None,\n'
                 '                 research_close_source=None, **kwargs):\n'
                 '        self.research_close_source = research_close_source')
    after = once(after, '        if url.path == "/api/simulation/latest":',
                 '        if url.path == CLOSE_REPORT_API:\n'
                 '            from domains.historical_performance import close_reports\n\n'
                 '            return close_reports.get(self, url, self.research_close_source)\n'
                 '        if url.path == "/api/simulation/latest":')
    after = once(after, '    def do_HEAD(self):',
                 '    def do_HEAD(self):\n        if urlsplit(self.path).path == CLOSE_REPORT_API:\n'
                 '            return self.do_GET()')
    after = once(after, '    def reject_write(self):',
                 '    def reject_write(self):\n        if urlsplit(self.path).path == CLOSE_REPORT_API:\n'
                 '            return self.send_body(405, "application/json", b\'{"error":"READ_ONLY"}\', allow="GET, HEAD")')
    after = once(after, "    parser.add_argument('--state-dir', type=Path, default=LOCAL_STATE)",
                 "    parser.add_argument('--state-dir', type=Path, default=LOCAL_STATE)\n"
                 "    parser.add_argument('--research-close-source', type=Path,\n"
                 "                        help='Opt in to a sealed read-only day/week checkpoint manifest.')")
    after = once(after, "policy_template=policy_template, opportunities_db=opportunities,",
                 "policy_template=policy_template, opportunities_db=opportunities,\n"
                 "                      research_close_source=args.research_close_source,")
    return after


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--mirror", type=Path, required=True)
    cli.add_argument("--patch", type=Path, required=True)
    options = cli.parse_args()
    mirror, diff = options.mirror.resolve(), options.patch.resolve()
    assert all(path != HERE and path.is_relative_to(HERE) for path in (mirror, diff))
    raw = SOURCE.read_bytes()
    assert sha256(raw).hexdigest() == BASE_SHA
    before = raw.decode()
    after = patch_for(before)
    member = PORTAL / "domains/historical_performance/close_reports.py"
    patch = "".join([
        *unified_diff(before.splitlines(keepends=True), after.splitlines(keepends=True),
                      fromfile="a/" + str(PORTAL / "serve.py"), tofile="b/" + str(PORTAL / "serve.py")),
        *unified_diff([], (HERE / "close_reports.py").read_text().splitlines(keepends=True),
                      fromfile="/dev/null", tofile="b/" + str(member)),
    ])
    if diff.exists():
        assert diff.read_text() == patch
    else:
        with diff.open("x") as handle:
            handle.write(patch)
    mirror_server = mirror / PORTAL
    mirror_server.mkdir(parents=True)
    shutil.copyfile(SOURCE, mirror_server / "serve.py")
    for folder in ("domains", "apps"):
        shutil.copytree(PROJECT / PORTAL / folder, mirror_server / folder, symlinks=True,
                        ignore=shutil.ignore_patterns("__pycache__"))
    (mirror / AREA / "项目地图").symlink_to(PROJECT / AREA / "项目地图", target_is_directory=True)
    p1 = Path("01_投资目标与研究")
    (mirror / p1).symlink_to(PROJECT / p1, target_is_directory=True)
    for command in (["patch", "-p1", "-f", "--dry-run", "-i", str(diff)],
                    ["patch", "-p1", "-f", "-i", str(diff)]):
        subprocess.run(command, cwd=mirror, check=True)
    assert (mirror_server / "serve.py").read_text() == after
    assert (mirror / member).read_bytes() == (HERE / "close_reports.py").read_bytes()
    print("Candidate patch applied only to mirror")


if __name__ == "__main__":
    main()
