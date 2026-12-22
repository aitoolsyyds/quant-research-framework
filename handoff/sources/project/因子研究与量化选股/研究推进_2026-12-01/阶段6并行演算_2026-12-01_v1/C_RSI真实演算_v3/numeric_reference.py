"""Independent pinned C RSI oracle; no source data access and no alternative seed."""
from pathlib import Path
import ctypes
import hashlib
import math


class NumericMismatch(ValueError):
    pass


class PinnedRSIOracle:
    def __init__(self, policy):
        ref = policy['C_reference_library']
        path = Path(ref['path'])
        body = path.read_bytes()
        if len(body) != ref['bytes'] or hashlib.sha256(body).hexdigest() != ref['sha256']:
            raise NumericMismatch('PINNED_C_LIBRARY_CHANGED')
        self.lib = ctypes.CDLL(str(path))
        ptr = ctypes.POINTER(ctypes.c_double)
        self.lib.rsi.argtypes = [ctypes.c_int, ctypes.c_int, ptr, ctypes.c_int,
                                ctypes.POINTER(ctypes.c_int), ctypes.POINTER(ctypes.c_int), ptr]
        self.lib.rsi.restype = ctypes.c_int
        self.lib.rsi_lookback.argtypes = [ctypes.c_int]
        self.lib.rsi_lookback.restype = ctypes.c_int
        if self.lib.rsi_lookback(14) != 14:
            raise NumericMismatch('PINNED_C_LOOKBACK_CHANGED')
        self.atol, self.rtol = policy['oracle_atol'], policy['oracle_rtol']
        if (self.atol, self.rtol) != (1e-12, 1e-12):
            raise NumericMismatch('REFERENCE_TOLERANCE_NOT_FROZEN')
        self.library_sha256 = ref['sha256']

    def compare(self, security_id, values, actual):
        n = len(values)
        if n != len(actual) or not n or not all(math.isfinite(x) for x in values):
            raise NumericMismatch('FINITE_UNCOMPRESSED_VECTOR_REQUIRED')
        inputs = (ctypes.c_double * n)(*values)
        outputs = (ctypes.c_double * n)()
        begin, count = ctypes.c_int(), ctypes.c_int()
        code = self.lib.rsi(0, n - 1, inputs, 14, ctypes.byref(begin), ctypes.byref(count), outputs)
        if code != 0 or count.value != max(0, n - 14):
            raise NumericMismatch('PINNED_C_RETURN_OR_OUTPUT_COUNT')
        expected = [None] * n
        for i in range(count.value):
            expected[begin.value + i] = outputs[i]
        deltas = []
        for index, (a, b) in enumerate(zip(actual, expected)):
            if b is None:
                if math.isfinite(float(a)):
                    raise NumericMismatch(f'WARMUP_POSITION_MISMATCH:{index}')
            else:
                a = float(a)
                if not math.isfinite(a) or not math.isfinite(b) or not math.isclose(a, b, abs_tol=self.atol, rel_tol=self.rtol):
                    raise NumericMismatch(f'RSI_C_MISMATCH:{security_id}:{index}:actual={a!r}:reference={b!r}')
                deltas.append(abs(a - b))
        return {'security_id': security_id, 'status': 'PASS_PINNED_C_FINITE_PREFIX',
                'input_rows': n, 'values_compared': len(deltas), 'first_output_index': begin.value if count.value else None,
                'max_abs_diff': max(deltas, default=0), 'atol': self.atol, 'rtol': self.rtol,
                'reference_library_sha256': self.library_sha256,
                'reference_scope': 'PINNED_PRIVATE_RSI_C_UNSTABLE0_AUTO_OFF_NOT_INSTALLED_TALIB_RELEASE'}
