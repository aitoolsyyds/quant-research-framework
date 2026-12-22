"""Opt-in research candidate. Preserve the original function on every cache miss."""
from functools import lru_cache


def cached_exact_str_aware(original):
    @lru_cache(maxsize=16384)
    def parse_exact_str(value):
        return original(value)

    def aware(value):
        if type(value) is str:
            return parse_exact_str(value)
        return original(value)

    aware.cache_info=parse_exact_str.cache_info
    aware.cache_clear=parse_exact_str.cache_clear
    return aware
