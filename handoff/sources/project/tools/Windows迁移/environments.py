"""Inspect local venv metadata without importing packages or reading private URLs."""
import json
import os
import re
from email.parser import BytesHeaderParser
from pathlib import Path
from preflight import ROOT


def inventory(base):
    for parent, dirs, files in os.walk(base):
        if "pyvenv.cfg" not in files:
            continue
        env = Path(parent)
        config = env / "pyvenv.cfg"
        if config.is_symlink():
            continue
        version = re.search(r"^version\s*=\s*([0-9.]+)", config.read_text(), re.M)
        packages = {}
        linked = []
        if not version:
            raise ValueError(f"Unknown Python: {config}")
        minor = ".".join(version[1].split(".")[:2])
        site = env / f"lib/python{minor}/site-packages"
        target = site.resolve(strict=True)
        if not target.is_relative_to(base):
            raise ValueError(f"External packages: {site}")
        if site != target:
            linked.append(str(target.relative_to(base)))
        for meta in sorted(site.glob("*.dist-info/METADATA")):
            if not meta.resolve().is_relative_to(target) or meta.is_symlink():
                raise ValueError(f"External metadata: {meta}")
            with meta.open("rb") as stream:
                fields = BytesHeaderParser().parse(stream)
            name, value = fields["Name"], fields["Version"]
            if not name or not value or name in packages:
                raise ValueError(f"Ambiguous metadata: {meta}")
            packages[name] = value
        yield {"path": str(env.relative_to(base)),
               "python": version[1], "packages": packages, "linked_sites": linked}


if __name__ == "__main__":
    print(json.dumps(list(inventory(ROOT)), ensure_ascii=False, sort_keys=True))
