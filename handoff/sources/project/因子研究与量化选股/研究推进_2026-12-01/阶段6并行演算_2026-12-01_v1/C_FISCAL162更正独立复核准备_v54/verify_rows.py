"""C54 pure compare-only checks. Accepts supplied decoded raw-wire dictionaries.
No file opens, no production kernels. REAL reading awaits exact A55/controller scope.
"""
from collections import Counter
import json

def canonical(v):return json.dumps(v,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)
def key(r):return tuple(r[k]for k in ('source_id','security_id','component_id','period_id'))

def verify_wire_invariance(parent,corrected,source_bindings,*,expected_rows=810,expected_sources=162,expected_units=None):
    """Prove all existing fields except unit_basis unchanged, no additions/deletions.
    Raw tags are compared structurally, so Fraction/int/float/NULL are not coerced.
    Correct unit per source is bound independently from C52's old effective answer.
    """
    expected_units=expected_units if expected_units is not None else {'DIMENSIONLESS_REPORTED_PERIOD_NATIVE_RATIO':790,'DAYS':20}
    differences=[]
    def index(rows,side):
        ans={}
        for r in rows:
            k=key(r)
            if k in ans:differences.append({'kind':'DUPLICATE_KEY','side':side,'key':k})
            ans[k]=r
        return ans
    old,new=index(parent,'parent'),index(corrected,'corrected')
    for k in old.keys()-new.keys():differences.append({'kind':'MISSING_KEY','key':k})
    for k in new.keys()-old.keys():differences.append({'kind':'EXTRA_KEY','key':k})
    changes=Counter();units=Counter();statecounts=Counter()
    for k in old.keys()&new.keys():
        a,b=old[k],new[k];binding=source_bindings.get(k[0])
        if not binding or k[1]not in binding['security_ids']or k[2]not in binding['components']or k[3]!='202012':differences.append({'kind':'OUTSIDE_EXACT_SCOPE','key':k})
        elif b.get('unit_basis')!=binding['output_unit']:differences.append({'kind':'WRONG_UNIT_MAPPING','key':k,'expected':binding['output_unit'],'actual':b.get('unit_basis')})
        if set(a)!=set(b):differences.append({'kind':'FIELD_SET_CHANGED','key':k,'added':sorted(set(b)-set(a)),'deleted':sorted(set(a)-set(b))})
        for field in set(a)|set(b):
            if field not in a or field not in b or canonical(a.get(field))!=canonical(b.get(field)):
                changes[field]+=1
                if field!='unit_basis':differences.append({'kind':'FORBIDDEN_EXISTING_OR_NEW_FIELD_CHANGE','field':field,'key':k})
        units[b.get('unit_basis')]+=1;statecounts[b.get('state')]+=1
    if len(old)!=expected_rows or len(new)!=expected_rows:differences.append({'kind':'ROW_COUNT','parent':len(old),'new':len(new),'expected':expected_rows})
    sources={k[0]for k in new}
    if len(sources)!=expected_sources or sources!=set(source_bindings):differences.append({'kind':'SOURCE_SET_OR_COUNT'})
    expectedkeys={(sid,security,component,'202012')for sid,b in source_bindings.items()for security in b['security_ids']for component in b['components']}
    if set(new)!=expectedkeys:differences.append({'kind':'COMPLETE_EXPECTED_KEYS'})
    if dict(changes)!={'unit_basis':expected_rows}:differences.append({'kind':'EXACT_CHANGED_COUNTS','actual':dict(changes)})
    if dict(units)!=expected_units:differences.append({'kind':'UNIT_COUNTS','actual':dict(units),'expected':expected_units})
    return {'status':'MATCH_ONLY_UNIT_BASIS_CHANGED'if not differences else'ISSUES','parent_rows':len(old),'new_rows':len(new),'sources':len(sources),'changed_counts':dict(changes),'unit_counts':dict(units),'state_counts':dict(statecounts),'differences':differences}

def compare_to_effective_reference(reference_rows,corrected_wire_rows,records,specs,core,adapter):
    """Use accepted C52 reference parsing, not calculate/kernel functions.
    Metadata provenance and mathematical request parameters remain distinct.
    """
    expected=[adapter.adapt_old(r,'FISCAL162',dict(records[r['source_id']],source_id=r['source_id']),specs[r['source_id']],core)for r in reference_rows]
    actual=[core.normalize_new(core.decode_wire(r))for r in corrected_wire_rows]
    return core.compare_rows(expected,actual)
