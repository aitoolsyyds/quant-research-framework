"""Invoke the exact original independent decoder under the new owner."""

import runpy

from launch import WAVE7


if __name__ == "__main__":
    runpy.run_path(str(WAVE7 / "check_wave3.py"), run_name="__main__")
