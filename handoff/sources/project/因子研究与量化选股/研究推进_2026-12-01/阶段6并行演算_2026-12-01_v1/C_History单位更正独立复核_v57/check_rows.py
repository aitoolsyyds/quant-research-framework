"""C57 supplied-row comparison, reuses accepted C54 wire invariance checks.
No input/result reader, no B45 correction execution, no mathematics.
"""
from collections import Counter
UNITS={'OSAP:2026.10:MeanRankRevGrowth':'weightedordinalrank','OSAP:2026.10:RDAbility':'log-sales-growth perlogRDintensity slope'}

def verify_supplied(parent_wire,corrected_wire,old_reference,records,unit_mapping,core,history_adapter,wire_checker,*,expected_rows=5180,expected_sources=2,expected_units=None):
    supplied={}
    for sid,unit in UNITS.items():
        entry=unit_mapping['sources'][sid];record=records[sid]
        if entry['output_unit']!=unit or entry['source_version']!=record['source_version']or entry['project_version']!=record['project_version']or entry['parameters']!=record['parameters']or entry['components']!=record['components']or entry['raw_kind']!=record['kind']or set(entry['targets'])!=set(record['scope_output_ids']):raise ValueError('EXACT_B45_SOURCE_UNIT_CONTRACT')
        supplied[sid]={'security_ids':entry['targets'],'components':entry['components'],'output_unit':unit}
    wire=wire_checker.verify_wire_invariance(parent_wire,corrected_wire,supplied,expected_rows=expected_rows,expected_sources=expected_sources,expected_units=expected_units if expected_units is not None else {v:2590 for v in UNITS.values()})
    old=[history_adapter.history_old(row,dict(records[row['source_id']],source_id=row['source_id']),core)for row in old_reference]
    new=[core.normalize_new(core.decode_wire(row))for row in corrected_wire]
    reference=core.compare_rows(old,new)
    states=dict(Counter(r['state']for r in new))
    return {'status':'MATCH_UNIT_ONLY_AND_EFFECTIVE_REFERENCE'if wire['status']=='MATCH_ONLY_UNIT_BASIS_CHANGED'and reference['status']=='MATCH'else'ISSUES','wire':wire,'effective_reference':reference,'states':states,'precise_numeric_rule':'Original raw_value/raw_exact dictionaries and Decimal text/tags must be unchanged; reference Decimal equality exact, no float downcast/tolerance','mathematical_kernels':0}
