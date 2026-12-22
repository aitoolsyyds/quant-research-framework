"""MONTH56 exact metadata boundary. No factor/data reader, numeric conversion, or formula."""
from pathlib import Path
from copy import deepcopy
from types import MethodType
import gzip
import hashlib
import json

VERSION = 'B41_MONTH56_EXPLICIT_OUTPUT_METADATA_V1'
FEATURE_CHANGED = frozenset({'unit_basis', 'project_version'})
FEATURE_ADDED = frozenset({'metadata_overlay_version', 'input_role_units',
                          'native_component_project_version', 'native_component_unit',
                          'approved_math_project_version'})


def encoded(value):
    """D47 metadata float tags, without touching numerical fields or tags in rows."""
    if type(value) is float:
        return {'$d47': 'float64_hex', 'value': value.hex()}
    if isinstance(value, dict):
        return {k: encoded(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [encoded(v) for v in value]
    return value


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
                                     separators=(',', ':'), allow_nan=False).encode()).hexdigest()


class Boundary:
    def __init__(self, mapping):
        if mapping['version'] != VERSION or len(mapping['sources']) != 56:
            raise ValueError('EXACT_MONTH56_METADATA_MAPPING')
        self.sources = mapping['sources']
        self.expected_keys = {(sid, 'SHARADAR:'+str(pid), component, '202012')
                              for sid, spec in self.sources.items()
                              for pid in spec['allowed_native_ids'] for component in spec['components']}

    def source(self, row):
        spec = self.sources[row['source_id']]
        if row['source_version'] != spec['source_version']:
            raise ValueError('EXACT_AUTHOR_SOURCE_VERSION')
        if encoded(row['parameters']) != encoded(spec['parameters']):
            raise ValueError('EXACT_SOURCE_PARAMETERS')
        if row['project_version'] not in {spec['native_project_version'], spec['approved_project_version']}:
            raise ValueError('EXACT_NATIVE_OR_APPROVED_PROJECT_VERSION')
        return spec

    def native(self, row):
        """After original Engine.emit; before strict D46 normalization with adopted catalog."""
        spec = self.source(row)
        if row.get('unit') not in {spec['native_unit'], spec['output_unit']}:
            raise ValueError('NATIVE_UNIT_CONTRACT_MISMATCH')
        out = deepcopy(row)
        original_version = row.get('native_component_project_version', row['project_version'])
        original_unit = row.get('input_contract_unit_legacy', row['unit'])
        out.update(unit=spec['output_unit'], output_unit=spec['output_unit'],
                   unit_basis=spec['output_unit'], input_contract_unit_legacy=original_unit,
                   native_component_project_version=original_version,
                   input_role_units=deepcopy(spec['input_role_units']),
                   metadata_overlay_version=VERSION, project_version=spec['approved_project_version'])
        if spec['approved_project_version'] != spec['native_project_version']:
            out['approved_math_project_version'] = spec['approved_project_version']
        return out

    def install_engine(self, engine):
        """Instance-local emitter only: runtime class, calculate method, and formulas unchanged."""
        if getattr(engine, '_b41_metadata_boundary', None) is self:
            return engine
        if hasattr(engine, '_b41_metadata_boundary'):
            raise ValueError('OTHER_METADATA_BOUNDARY_ALREADY_INSTALLED')
        original = engine.emit
        boundary = self
        def emit(instance, *args, **kwargs):
            return boundary.native(original(*args, **kwargs))
        engine.emit = MethodType(emit, engine)
        engine._b41_metadata_boundary = self
        return engine

    def catalog_copy(self, catalog):
        """Explicit new catalog generation; caller must adopt this along with native boundary."""
        out = deepcopy(catalog)
        for sid, spec in self.sources.items():
            rec = out['records'][sid]
            if rec['source_version'] != spec['source_version'] or rec['parameters'] != spec['parameters']:
                raise ValueError('CATALOG_SOURCE_OR_PARAMETERS_DRIFT')
            if rec['components'] != spec['components'] or rec['raw_kind_contract'] != spec['raw_kind']:
                raise ValueError('CATALOG_COMPONENT_OR_KIND_DRIFT')
            if rec.get('metadata_overlay_version') == VERSION:
                continue
            if rec['contract_hash'] != spec['base_contract_hash'] or rec['effective_project_version'] != spec['native_project_version']:
                raise ValueError('EXACT_BASE_CATALOG_CONTRACT')
            rec['native_component_contract_hash'] = rec.pop('contract_hash')
            rec['native_component_project_version'] = rec['effective_project_version']
            rec['effective_project_version'] = spec['approved_project_version']
            rec['output_unit_contract'] = dict(output_unit=spec['output_unit'], input_role_units=deepcopy(spec['input_role_units']))
            rec['metadata_overlay_version'] = VERSION
            rec['contract_hash'] = digest(rec)
        return out

    def feature(self, row, *, native=None):
        """Correct a normalized row; all existing nonwhitelisted fields are immutable."""
        spec = self.source(row)
        if row['unit_basis'] not in {spec['native_unit'], spec['output_unit']}:
            raise ValueError('FEATURE_UNIT_CONTRACT_MISMATCH')
        if row['raw_kind'] != spec['raw_kind'] or row['component_id'] not in spec['components']:
            raise ValueError('EXACT_COMPONENT_NUMERIC_KIND')
        key = row['source_id'], row['security_id'], row['component_id'], row['period_id']
        if key not in self.expected_keys or row['signal_available_at'] != '2021-01-04T21:00:00+00:00':
            raise ValueError('FIXED_ACCEPTED_SCOPE_ONLY')
        source_evidence = native or row.get('native_binding_evidence', {})
        native_project = source_evidence.get('native_component_project_version', source_evidence.get('project_version'))
        if native_project not in {spec['native_project_version'], spec['approved_project_version']}:
            raise ValueError('NATIVE_PROJECT_EVIDENCE_REQUIRED')
        out = deepcopy(row)
        out.update(unit_basis=spec['output_unit'], project_version=spec['approved_project_version'],
                   metadata_overlay_version=VERSION, input_role_units=deepcopy(spec['input_role_units']),
                   native_component_project_version=row.get('native_component_project_version', native_project),
                   native_component_unit=row.get('native_component_unit', spec['native_unit']))
        if spec['approved_project_version'] != spec['native_project_version']:
            out['approved_math_project_version'] = spec['approved_project_version']
        old_invariant = {k: v for k, v in row.items() if k not in FEATURE_CHANGED | FEATURE_ADDED}
        new_invariant = {k: v for k, v in out.items() if k not in FEATURE_CHANGED | FEATURE_ADDED}
        if digest(old_invariant) != digest(new_invariant):
            raise ValueError('NONMETADATA_FIELD_CHANGED')
        return out

    def normalize_component_output(self, normalize, request, record, native, manifest, header, component):
        """Successful component-output lane only, never D46 internal preflight rejection path."""
        spec = self.sources[request['source_id']]
        if record.get('metadata_overlay_version') != VERSION or request['project_version'] != spec['approved_project_version']:
            raise ValueError('ADOPT_EXPLICIT_CATALOG_METADATA_FIRST')
        if native.get('_d46_metadata_only_rejection'):
            raise ValueError('NOT_AN_INTERNAL_REJECTION_ADAPTER')
        fixed = self.native(native)
        feature = normalize(request, record, fixed, manifest, header, component)
        return self.feature(feature, native=fixed)

    def overlay_buffer(self, raw, expected_sha256):
        """Future caller-supplied D47 jsonl.gz bytes, never opens a part or old result."""
        if type(raw) is not bytes or hashlib.sha256(raw).hexdigest() != expected_sha256:
            raise ValueError('EXACT_NEW_PART_SHA_REQUIRED')
        # D47 MONTH56 has one179row part. Limit decompression before allocating an unbounded payload.
        import io
        with gzip.GzipFile(fileobj=io.BytesIO(raw)) as reader:
            plain = reader.read(16*1024**2 + 1)
        if len(plain) > 16*1024**2:
            raise ValueError('PART_UNCOMPRESSED16MIB')
        rows = [json.loads(line) for line in plain.splitlines() if line]
        keys = [(r['source_id'], r['security_id'], r['component_id'], r['period_id']) for r in rows]
        if len(keys) != len(set(keys)) or set(keys) != self.expected_keys:
            raise ValueError('EXACT179_COMPLETE_KEYS')
        corrected = []
        receipts = []
        for key, row in zip(keys, rows):
            out = self.feature(row)
            invariant = {k: v for k, v in row.items() if k not in FEATURE_CHANGED | FEATURE_ADDED}
            changed = [k for k in row if row[k] != out.get(k)]
            if not set(changed) <= FEATURE_CHANGED:
                raise ValueError('CHANGED_FIELD_WHITELIST')
            receipts.append(dict(key=key, changed=changed, value_and_all_other_fields_sha256=digest(invariant)))
            corrected.append(out)
        output = gzip.compress(b''.join((json.dumps(r, ensure_ascii=False, separators=(',', ':'), allow_nan=False)+'\n').encode() for r in corrected), mtime=0)
        return output, dict(version=VERSION, original_part_sha256=expected_sha256,
                            output_part_sha256=hashlib.sha256(output).hexdigest(),
                            original_bytes=len(raw), output_bytes=len(output), rows=len(rows),
                            changed_existing_fields=sorted(FEATURE_CHANGED), rows_proof=receipts,
                            raw_numeric_conversion=False, math_calls=0, old_answer_reads=0)


def load_mapping(path=None):
    return Boundary(json.loads(Path(path or Path(__file__).with_name('metadata_mapping.json')).read_bytes()))
