"""Re-run the previously used metadata-only queue scanner into this private owner."""
import sys
from pathlib import Path
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from fiscal_gate import load_source

SOURCE = HERE.parents[1] / "daily_month_next_after_wave27_preview/preview.py"
SHA = "28eddfd13aa0c98c6aec99d9186d2d5f20ddb093633ed8fa37ad83219ab9530e"

if __name__ == "__main__":
    assert sys.argv[1:] == [] and sys.flags.isolated and sys.flags.dont_write_bytecode
    previous = load_source(SOURCE, "_wave27_existing_pair_queue_scan", SHA)
    previous.HERE = HERE
    sys.argv[1:] = ["scan"]
    previous.main()
