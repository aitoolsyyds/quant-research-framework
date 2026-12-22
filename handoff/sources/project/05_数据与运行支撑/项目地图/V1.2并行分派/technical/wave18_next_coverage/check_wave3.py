"""Run the proven independent decoder in the current two-owner scope."""
import runpy

from launch import WAVE7

runpy.run_path(str(WAVE7 / "check_wave3.py"), run_name="__main__")
