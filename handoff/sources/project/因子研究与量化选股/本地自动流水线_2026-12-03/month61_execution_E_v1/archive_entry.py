"""Reuse the existing bounded B121/B108 replay in E's exclusive output directory."""
import ast
from pathlib import Path
import sys

HOME = Path(__file__).resolve().parent
SOURCE = HOME.parent / "month61_autonomous_v1/verification_14_2010_v1"
sys.path.insert(0, str(SOURCE))
import replay_archives as replay

raw = (SOURCE / "replay_archives.py").read_text()
node, = (n for n in ast.parse(raw).body if isinstance(n, ast.FunctionDef) and n.name == "one")
source = ast.get_source_segment(raw, node)
replay.need(source.count("root.parent==HERE") == 1, "EXACT_OWNED_OUTPUT_ADAPTATION")
source = source.replace("root.parent==HERE", "root.parent==OWNED_HOME")
replay.OWNED_HOME = HOME
exec(compile(source, str(SOURCE / "replay_archives.py") + ":owned_output", "exec"), vars(replay))

scope = sys.argv[1]
bucket, year = replay.scope_slot(scope)
replay.one(scope, HOME / f"archive_{bucket:02}_{year}")
