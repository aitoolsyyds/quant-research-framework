"""Use the same 21-formula diagnostic under the Wave 9 owner."""
import runpy

import prepare

runpy.run_path(str(prepare.WAVE8 / "independent_arithmetic.py"), run_name="__main__")
