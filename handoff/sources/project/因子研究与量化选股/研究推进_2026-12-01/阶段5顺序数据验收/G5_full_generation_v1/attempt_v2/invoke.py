"""Reuse exact recorded runner; only authorization/output location overridden."""
from pathlib import Path
import importlib.util,sys
ATTEMPT=Path(__file__).resolve().parent
loader=importlib.util.spec_from_file_location('g5_exact_recorded_runner',ATTEMPT.parent/'run_generation.py')
runner=importlib.util.module_from_spec(loader);loader.loader.exec_module(runner)
runner.HERE=ATTEMPT
runner.AUTH=runner.M/'G5_财报剩余26行组运行授权_v2.json'
if __name__=='__main__':runner.main()
