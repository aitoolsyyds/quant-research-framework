"""Generate the exact candidate integration diff from the current three sealed production sources."""
from difflib import unified_diff
from hashlib import sha256
from pathlib import Path


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
ENGINE = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
CONFIG = Path("domains/user_config")
OBSERVATION = Path("domains/historical_performance/close_observation.py")
CLOSE = CONFIG / "managed_close.py"
OPENING = CONFIG / "managed_opening.py"


def changes():
    return {
        CLOSE: (
            ("from . import replay\n", "from . import managed_registry_release, replay\n"),
            ('REGISTRY_SHA = "6bc4276e814849a6ad0db7431357e6ca47dc3dbcda1676df160d561716dc6cc6"\n',
             'REGISTRY_SHA = "6bc4276e814849a6ad0db7431357e6ca47dc3dbcda1676df160d561716dc6cc6"\n'
             'REGISTRY_RELEASES = REGISTRY.with_name("managed_close_registry_releases")\n'
             '# Bind the reviewed immutable release digest at the controlled installation.\n'
             'REGISTRY_TRUSTED_HEAD_SHA = None\n'),
            ('def registry():\n    value = sealed(REGISTRY, REGISTRY_SHA)\n'
             '    require(value["schema"] == "03.managed_daily_close.registry.v1", "MANAGED_CLOSE_AUTHORITY_SCHEMA_INVALID")\n'
             '    release = calendar_release.active(value.get("calendar"))\n'
             '    if release is not None:\n        value["calendar"] = release["calendar"]\n    return value\n',
             'def registry_binding(path=None, digest=None):\n'
             '    """Return the effective registry and the exact immutable file identity used."""\n'
             '    baseline = sealed(REGISTRY, REGISTRY_SHA)\n'
             '    require(baseline["schema"] == "03.managed_daily_close.registry.v1", "MANAGED_CLOSE_AUTHORITY_SCHEMA_INVALID")\n'
             '    head, versions = managed_registry_release.read(\n'
             '        REGISTRY_RELEASES, replay.PROJECT, REGISTRY, REGISTRY_SHA, baseline, REGISTRY_TRUSTED_HEAD_SHA, CURRENT)\n'
             '    if path is None and digest is None:\n'
             '        digest = head\n'
             '    else:\n'
             '        require(isinstance(digest, str) and digest in versions and versions[digest][0] == path,\n'
             '                "OPENING_CURRENT_REQUIRES_ACTUAL_CANONICAL_AUTHORITY")\n'
             '    selected, value = versions[digest]\n'
             '    release = calendar_release.active(value.get("calendar"))\n'
             '    if release is not None:\n'
             '        value = value | {"calendar": release["calendar"]}\n'
             '    return {"path": selected, "sha256": digest}, value\n'
             '\n\ndef registry():\n'
             '    return registry_binding()[1]\n'),
        ),
        OPENING: (
            ('        require(registry_path == native.REGISTRY == CANONICAL_REGISTRY and registry_sha == native.REGISTRY_SHA,\n'
             '                "OPENING_CURRENT_REQUIRES_ACTUAL_CANONICAL_AUTHORITY")\n        return native.registry(), REAL_SOURCE\n',
             '        require(native.REGISTRY == CANONICAL_REGISTRY and isinstance(registry_path, Path)\n'
             '                and isinstance(registry_sha, str) and native.DIGEST.fullmatch(registry_sha),\n'
             '                "OPENING_CURRENT_REQUIRES_ACTUAL_CANONICAL_AUTHORITY")\n'
             '        _, registry = native.registry_binding(registry_path, registry_sha)\n'
             '        return registry, REAL_SOURCE\n'),
        ),
        OBSERVATION: (
            ('RUNS = ROOT / "domains/user_config/managed_close_registry.json"\n', ''),
            ('    run_bytes = RUNS.read_bytes()\n    report_bytes = REPORT_SOURCES.read_bytes()\n'
             '    if (sha256(run_bytes).hexdigest() != readback["current_03_policy_registry"]["sha256"]\n',
             '    from domains.user_config import managed_close as native\n\n'
             '    try:\n'
             '        registry_ref, registry = native.registry_binding()\n'
             '    except (OSError, ValueError, KeyError, TypeError) as error:\n'
             '        raise ObservationError(409, "CURRENT_CLOSE_OBSERVATION_BINDING_INVALID") from error\n'
             '    report_bytes = REPORT_SOURCES.read_bytes()\n'
             '    if (registry_ref["sha256"] != readback["current_03_policy_registry"]["sha256"]\n'),
            ('    if json.loads(run_bytes)["runs"] or json.loads(report_bytes)["current_sources"]:\n',
             '    if registry["runs"] or json.loads(report_bytes)["current_sources"]:\n'),
        ),
    }


def candidate():
    for path, edits in changes().items():
        source = (ENGINE / path).read_text()
        value = source
        for before, after in edits:
            if value.count(before) != 1:
                raise ValueError(f"exact integration site has drifted: {path} {before[:90]}")
            value = value.replace(before, after)
        yield path, source, value


def main():
    source_rows = list(candidate())
    addition = CONFIG / "managed_registry_release.py"
    source_rows.append((addition, "", (HERE / addition.name).read_text()))
    patch = "".join(line for path, old, new in source_rows
                    for line in unified_diff(old.splitlines(keepends=True), new.splitlines(keepends=True),
                                             fromfile=f"a/{path}" if old else "/dev/null", tofile=f"b/{path}"))
    (HERE / "integration.patch").write_text(patch)
    for path, old, new in source_rows:
        print(f"{path}\n  before {sha256(old.encode()).hexdigest() if old else 'absent'}\n  proposed {sha256(new.encode()).hexdigest()}")


if __name__ == "__main__":
    main()
