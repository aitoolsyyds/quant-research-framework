"""Declared source units only. Fraction/type/state/time/version are never converted."""
from pathlib import Path
from copy import deepcopy
import gzip
import hashlib
import importlib.util
import io
import json

H = Path(__file__).resolve().parent
N = H.parent
VERSION = 'B43_FISCAL162_DECLARED_OUTPUT_UNIT_V1'


def public(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# Reuse the established exact-type fingerprint; no new serializer or cleaning engine.
digest = public('_B43_EXACT_DIGEST', N/'D_REAL统一计算入口_v46/support.py').digest
encoded = public('_B43_B41_METADATA_ENCODING', N/'B_MONTH56输出说明修正_v41/output_metadata.py').encoded


class UnitBoundary:
    def __init__(self, mapping):
        if mapping['version'] != VERSION or len(mapping['sources']) != 162:
            raise ValueError('EXACT162_DECLARED_UNIT_MAPPING')
        self.sources = mapping['sources']
        self.keys = {(sid, native, component, '202012')
                     for sid, spec in self.sources.items()
                     for native in spec['targets'] for component in spec['components']}

    def correct(self, row):
        spec = self.sources[row['source_id']]
        if row['source_version'] != spec['source_version'] or row['project_version'] != spec['project_version']:
            raise ValueError('EXACT_SOURCE_PROJECT_VERSION')
        if encoded(row['parameters']) != encoded(spec['parameters']):
            raise ValueError('EXACT_PARAMETERS')
        key = row['source_id'], row['security_id'], row['component_id'], row['period_id']
        if key not in self.keys or row['raw_kind'] != spec['raw_kind']:
            raise ValueError('EXACT_KEY_AND_DECLARED_KIND')
        if row['signal_available_at'] != '2021-01-04T21:00:00+00:00':
            raise ValueError('FIXED_ACCEPTED_SIGNAL')
        if row['unit_basis'] not in {'BOUND_SOURCE_COMPONENT_UNITS', spec['output_unit']}:
            raise ValueError('UNKNOWN_INPUT_UNIT_DESCRIPTION')
        out = deepcopy(row)
        out['unit_basis'] = spec['output_unit']
        if {k: v for k, v in row.items() if k != 'unit_basis'} != {k: v for k, v in out.items() if k != 'unit_basis'}:
            raise ValueError('ONLY_UNIT_BASIS_MAY_CHANGE')
        return out

    def normalize_component_output(self, normalize, request, record, native, manifest, header, component):
        """Use after original successful component normalization; no kernel or catalog patch."""
        return self.correct(normalize(request, record, native, manifest, header, component))

    def overlay_buffer(self, raw, expected_sha256, expected_keys):
        """Future approved new-part bytes only; no input file is ever opened here."""
        if type(raw) is not bytes or hashlib.sha256(raw).hexdigest() != expected_sha256:
            raise ValueError('EXACT_NEW_PART_SHA')
        with gzip.GzipFile(fileobj=io.BytesIO(raw)) as reader:
            plain = reader.read(16*1024**2+1)
        if len(plain) > 16*1024**2:
            raise ValueError('UNCOMPRESSED_PART16MIB')
        rows = [json.loads(line) for line in plain.splitlines() if line]
        keys = [(r['source_id'], r['security_id'], r['component_id'], r['period_id']) for r in rows]
        expected = {tuple(k) for k in expected_keys}
        if not expected or not expected <= self.keys or len(keys) != len(set(keys)) or set(keys) != expected:
            raise ValueError('EXACT_EXPECTED_PART_KEYS_NO_EXTRA_OR_OMISSION')
        corrected = []
        proof = []
        for key, row in zip(keys, rows):
            out = self.correct(row)
            invariant = {k: v for k, v in row.items() if k != 'unit_basis'}
            if digest(invariant) != digest({k: v for k, v in out.items() if k != 'unit_basis'}):
                raise ValueError('NONUNIT_FIELDS_CHANGED')
            proof.append(dict(key=key, previous_unit=row['unit_basis'], unit=out['unit_basis'],
                              all_nonunit_fields_sha256=digest(invariant)))
            corrected.append(out)
        output = gzip.compress(b''.join((json.dumps(r, ensure_ascii=False, separators=(',', ':'), allow_nan=False)+'\n').encode() for r in corrected), mtime=0)
        return output, dict(version=VERSION, original_part_sha256=expected_sha256,
                            output_part_sha256=hashlib.sha256(output).hexdigest(), rows=len(rows),
                            changed_field_whitelist=['unit_basis'], rows_proof=proof,
                            math_calls=0, numeric_conversions=0)


def load_mapping(path=None):
    return UnitBoundary(json.loads(Path(path or H/'unit_mapping.json').read_bytes()))
