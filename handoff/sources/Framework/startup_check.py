"""Finite loopback checks only."""
import runpy
for name in ('check_main_route.py','check_notes.py','smoke.py'):
    runpy.run_path(name,run_name='__main__')
