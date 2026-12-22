"""Run the same independent compact decoder with the Wave 8 launch binding."""
import runpy

from launch import WAVE7

runpy.run_path(str(WAVE7 / "check_wave3.py"), run_name="__main__")
