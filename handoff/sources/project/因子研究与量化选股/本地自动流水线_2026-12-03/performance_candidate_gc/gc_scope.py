"""Bound the old-generation collection frequency during one complete output segment."""
from contextlib import contextmanager
import gc
import sys
import threading

OLD_GENERATION_THRESHOLD=30


def settings():
    return gc.isenabled(), gc.get_threshold(), gc.get_freeze_count()


@contextmanager
def shared_heap():
    """Give the long-lived shared graph fewer old-generation scans in this process.

    Keep young-generation limits and the existing permanent generation intact.
    The caller owns a dedicated CPython 3.12 worker at the post-prepare boundary.
    """
    if (sys.implementation.name!='cpython' or sys.version_info[:2]!=(3,12)
            or threading.current_thread() is not threading.main_thread()
            or threading.active_count()!=1):
        raise RuntimeError('A_DEDICATED_CPYTHON_312_WORKER_IS_REQUIRED')
    enabled, thresholds, _ = settings()
    if not enabled or not all(x>0 for x in thresholds):
        raise RuntimeError('GC_WORKER_REQUIRES_ENABLED_ORDINARY_GENERATIONS')
    first,second,old=thresholds
    try:
        gc.set_threshold(first,second,max(old,OLD_GENERATION_THRESHOLD))
        yield
    finally:
        if gc.get_threshold()!=thresholds:
            gc.set_threshold(*thresholds)
        if gc.isenabled()!=enabled:
            gc.enable() if enabled else gc.disable()
