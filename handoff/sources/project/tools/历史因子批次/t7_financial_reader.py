"""Read the frozen D5 financial input via its verified T7 mirror."""
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import sys

import pyarrow.parquet as pq

TOOLS = Path(__file__).resolve().parents[1]
PROJECT = TOOLS.parent
sys.path.insert(0, str(TOOLS))
from quant_results_volume import ROOT, require_external_output

READER = PROJECT / "因子研究与量化选股/研究推进_2026-12-01/阶段5顺序数据验收/D_财报持仓/reader_increment_v1/reader.py"
spec = spec_from_file_location("d5_frozen_reader", READER)
frozen = module_from_spec(spec)
spec.loader.exec_module(frozen)


class T7FinancialReader(frozen.NativeFinancialReader):
    def _verify_source(self):
        meta = self.source_meta
        original = Path(meta["path"])
        expected = ROOT / original.relative_to(PROJECT)
        require_external_output(expected)
        if self.path != original or self.path.resolve(strict=True) != expected:
            raise ValueError("Unexpected T7 financial source path")
        with expected.open("rb") as data:
            stat = expected.stat()
            if (stat.st_size != meta["bytes"] or stat.st_mtime_ns != meta["mtime_ns"]
                    or pq.ParquetFile(data).metadata.num_rows != meta["rows"]):
                raise ValueError("Frozen financial source binding mismatch")
