"""Run the existing reporting snapshot with all writes scoped to this receipt."""
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path

WORK = Path(__file__).resolve().parent
ROOT = WORK.parents[3]
SOURCE = ROOT / "因子研究与量化选股/技术265进度统计/统计技术265进度.py"
spec = spec_from_file_location("_original_technical_reporting", SOURCE)
report = module_from_spec(spec)
spec.loader.exec_module(report)
report.REPORT = WORK / "coverage"
report.publish_report = lambda summary: None  # Original publisher updates the shared to-do list.
report.run()
