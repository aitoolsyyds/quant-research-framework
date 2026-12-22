"""Classify C serialization discrepancies, preserving original run1 ISSUES.

No D payload or expected answer is read. Values/statuses/ranks are not changed.
"""
from pathlib import Path
import collections,json,re,resource,sys,time
P=Path(__file__).resolve().parent
OUT=P/'checkpoint_review'
if OUT.exists():raise FileExistsError('no automatic checkpoint review replay')
OUT.mkdir()
start=time.monotonic();reads=[]


def read(p):
    data=p.read_bytes();reads.append({'path':str(p),'bytes':len(data),'opens':1})
    return json.loads(data)


def deep(x):
    stack=[x];seen=set();size=0
    while stack:
        x=stack.pop()
        if id(x) in seen:continue
        seen.add(id(x));size+=sys.getsizeof(x)
        if isinstance(x,dict):stack.extend(x.keys());stack.extend(x.values())
        elif isinstance(x,(list,tuple,set)):stack.extend(x)
    return size


diffs=read(P/'run1/differences.json')
reasons=[d for d in diffs if d['path'].endswith('.reason')]
fields=[d for d in diffs if d['path'].endswith('.field')]
assert len(reasons)==304 and len(fields)==9140 and len(diffs)==9444
bycohort=collections.defaultdict(list)
for d in reasons:
    match=re.fullmatch(r'(MeanRank_[0-9]{6})\.rows\[([0-9]+)\]\.reason',d['path']);assert match
    bycohort[match[1]].append((int(match[2]),d))
reason_evidence=[]
for cohort,items in bycohort.items():
    part=read(P/'run1/cohorts'/f'{cohort}.json')
    for i,d in items:
        r=part['rows'][i]
        assert r['rank'] is None and r['ratio'] is None and r['state']=='SOURCE_NULL' and r['input_cells']==[]
        assert d['independent']=='MISSING_CALENDAR_CARRIER' and d['producer']=='SOURCE_NULL_NO_ANNUAL_CARRIER_6_17'
        reason_evidence.append({'cohort':cohort,'security_id':r['security_id'],'state':'SOURCE_NULL','independent_raw_reason':r['reason'],'contract_reason':'SOURCE_NULL_NO_ANNUAL_CARRIER_6_17','derivation':'both annual carriers absent => SOURCE_NULL; no numeric input refs. Target states/values already exact; no data repair.'})
    del part
groups=collections.defaultdict(list)
for d in fields:
    match=re.fullmatch(r'(.+\.input_cells)\[([0-9]+)\]\.field',d['path']);assert match,d
    assert {d['independent'],d['producer']}=={'revenueusd','rnd'}
    groups[match[1]].append(d)
for key,items in groups.items():
    assert len(items)%2==0
    assert collections.Counter(d['independent'] for d in items)==collections.Counter(d['producer'] for d in items)
    positions={int(re.search(r'\[([0-9]+)\]\.field$',d['path'])[1]):d for d in items}
    for i,d in positions.items():
        neighbors=[positions[j] for j in (i-1,i+1) if j in positions and positions[j]['independent']==d['producer'] and positions[j]['producer']==d['independent']]
        assert len(neighbors)==1
# Every non-field property at these same positions compared exactly in run1.
# Source refs are semantically a set of named fields, not a positional vector.
# No ordinal/time/status/quality/key/numeric discrepancy was in the exhaustive
# difference ledger. This is an encoding-order issue in C's FIELDS sequence.
evidence=read(P/'run1/independent_evidence.json')
evidence_deep=deep(evidence)
assert evidence_deep<=80*1024**2
del evidence
first_review=json.loads((P/'difference_read_receipt.json').read_text())
base_IO=first_review['total_IO_including_this']
total_IO=base_IO+sum(r['bytes'] for r in reads)
assert total_IO<=80*1024**2
result={'status':'SCOPED_NUMERIC_STATUS_CLOCK_REF_MATCH_WITH_C_SERIALIZATION_ISSUES_CLASSIFIED_WAIT_ROOT',
        'original_run_status':'ISSUES preserved unchanged',
        'raw_differences':9444,'numeric_differences_outside_frozen_tolerance':0,
        'state_clock_ordinal_quality_differences':0,
        'C_reason_encoding':{'count':304,'action':'new interpretation overlay only; empty carrier sourceNULL, original checkpoint reason unchanged'},
        'C_ref_list_order':{'field_leaf_differences':9140,'distinct_input_lists':len(groups),'action':'named-field reference multiset equivalent; list positional mismatch preserved'},
        'support_IO':4028924,'all_payloads_each_once':True,'D_reopens':0,
        'own_checkpoint_reads':reads,'total_related_data_IO':total_IO,
        'transient_parsed_evidence_deep_bytes':evidence_deep,'prior80MiB_transient_bound_supported':True,
        'RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'elapsed_seconds':time.monotonic()-start,
        'root_acceptance':'PENDING','production_code_or_values_changed':False}
(OUT/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
(OUT/'carrier_reason_evidence.json').write_text(json.dumps(reason_evidence,ensure_ascii=False,indent=2)+'\n')
print(json.dumps(result,ensure_ascii=False),flush=True)
