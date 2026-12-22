"""Explicit old DYNAMIC/FISCAL wire adapters, no mathematics or source reads."""
import json,hashlib

def adapt_old(raw, family, record, spec, core):
    row=dict(raw);sid=row.get('source_id')
    if sid!=record['source_id']:raise ValueError('EXACT_OLD_SOURCE_ID')
    # C47 flattened only compound dict/list metadata before Parquet publication.
    if family=='DYNAMIC34'and isinstance(record['source_version'],dict)and isinstance(row.get('source_version'),str):
        row['source_version']=json.loads(row['source_version'])
    # Both wire forms may carry JSON-serialized structured reasons; strings that
    # are genuine scalar reasons remain scalar, never guessed to be field lists.
    if family=='DYNAMIC34'and isinstance(row.get('reasons'),str):
        parsed=json.loads(row['reasons'])
        if not isinstance(parsed,list):raise ValueError('FLATTENED_REASONS_MUST_BE_LIST')
        row['reasons']=parsed
    proof={}
    if family=='FISCAL162':
        if spec is None:raise ValueError('EXACT_FISCAL_SPEC_REQUIRED')
        expected={'accepted_spec_sha256':hashlib.sha256(json.dumps(spec,ensure_ascii=False,sort_keys=True).encode()).hexdigest(),
          'source_name':(spec.get('source_entry')or{}).get('name'),'strict_four_quarters':spec.get('strict_four_quarters',False),
          'dimensions':spec.get('dimensions'),'style':spec.get('style'),'model':spec.get('model')}
        if row.get('parameters')!=expected:raise ValueError('FISCAL_PROVENANCE_PARAMETERS_MISMATCH')
        if row.get('raw_exact')is not None and 'raw_numerator'in row and 'raw_denominator'in row:
            from fractions import Fraction
            if Fraction(row['raw_exact'])!=Fraction(int(row['raw_numerator']),int(row['raw_denominator'])):raise ValueError('FISCAL_NUMERATOR_DENOMINATOR_CONFLICT')
        proof={'legacy_provenance_parameters_verified':True,'accepted_spec_sha256':expected['accepted_spec_sha256']}
    components=record['components']
    component=row.get('component_id')
    if component is None:
        if len(components)!=1:raise ValueError('MISSING_MULTI_COMPONENT_ID')
        component=components[0]
    if component not in components:raise ValueError('UNREGISTERED_COMPONENT')
    kind=record['kind']
    if isinstance(kind,dict):kind=kind[component]
    if isinstance(kind,list):kind=kind[components.index(component)]
    kind={'float':'float64','decimal':'decimal80_text'}.get(kind,kind)
    bind=dict(record,component_id=component,raw_kind=kind,period_id='202012',metadata_bound_fields=['component_id','parameters','raw_kind'],origin_bound_by_pin=True)
    normalized=core.project_old(row,family,bind)
    normalized['projection_proof']=proof
    return normalized
