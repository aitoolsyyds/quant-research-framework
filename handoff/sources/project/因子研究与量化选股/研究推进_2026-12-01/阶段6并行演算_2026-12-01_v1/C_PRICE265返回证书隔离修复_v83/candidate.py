"""B64 artificial candidate with independently owned public certificates."""
from copy import deepcopy
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys

IMPLEMENTATION_VERSION = 'PRICE265_B64_CERTIFICATE_RETURN_ISOLATION_V1_CANDIDATE'
B64 = Path(__file__).resolve().parent.parent / 'B_PRICE265原生历史种子候选_v64'
B64_MANIFEST = '740eeac9daa046c33748d160271dc122e54154c190b170611256a2a3275c939d'


def _load_b64():
    manifest_path = B64 / 'delivery_manifest.json'
    manifest = manifest_path.read_bytes()
    if sha256(manifest).hexdigest() != B64_MANIFEST:
        raise ValueError('EXACT_B64_MANIFEST')
    ref = next(item for item in json.loads(manifest)['files'] if item['relative_path'] == 'native_history.py')
    path = B64 / ref['relative_path']
    raw = path.read_bytes()
    if (len(raw), sha256(raw).hexdigest()) != (ref['bytes'], ref['sha256']):
        raise ValueError('EXACT_B64_NATIVE_HISTORY')
    spec = spec_from_file_location('_c83_frozen_b64_native_history', path)
    module = module_from_spec(spec)
    sys.modules[spec.name] = module
    try:
        exec(compile(raw, str(path), 'exec'), vars(module))
    except BaseException:
        sys.modules.pop(spec.name, None)
        raise
    return module


_base = _load_b64()
HistoryBoundary = _base.HistoryBoundary
CandidateSupply = _base.CandidateSupply
PROFILE = _base.PROFILE
STC_PROFILE = _base.STC_PROFILE
STC = _base.STC
MONTH = _base.MONTH
EVENT = _base.EVENT
BOUND = _base.BOUND
UNKNOWN = _base.UNKNOWN


def _detach_certificates(rows):
    return [
        dict(row, certificate=deepcopy(row['certificate']))
        if row.get('certificate') is not None else row
        for row in rows
    ]


class Candidate(_base.Candidate):
    def calculate(self, supplied, binding):
        return _detach_certificates(super().calculate(supplied, binding))

    def calculate_fixed(self, supplied, schedules, sources=None):
        return _detach_certificates(super().calculate_fixed(supplied, schedules, sources))
