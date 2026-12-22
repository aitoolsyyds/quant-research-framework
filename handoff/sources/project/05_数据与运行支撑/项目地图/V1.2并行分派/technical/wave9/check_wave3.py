"""Use the existing independent compact reader in the Wave 9 owner."""
import runpy

from launch import WAVE7

runpy.run_path(str(WAVE7 / "check_wave3.py"), run_name="__main__")
