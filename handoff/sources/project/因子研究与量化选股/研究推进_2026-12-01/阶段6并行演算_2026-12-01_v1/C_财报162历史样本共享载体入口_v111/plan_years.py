"""Plan first-run annual independent expectation partitions using controls only."""
import hashlib
import json
from collections import Counter
from pathlib import Path

from carrier import (C109,C110,C110_CARRIER_SHA,C110_SCHEDULE_SHA,HERE,N,VERSION,manifest_pin,sha,wire,write)

B96=N/'B_财报28完整月池事前独立预期_v96'
B99=N/'B_财报8年季混合事前独立预期_v99'
B107=N/'B_财报8季度重叠优先级修复复验_v107'
C102=N/'C_财报47余额增长事前独立预期_v102'
C104=N/'C_财报75严格四季流量事前独立预期_v104'
C105=N/'C_财报4统计事前独立预期_v105'
C106=N/'C_财报75七来源参数元数据独立检查_v106'
known={
    C110/'carrier_read_plan.json':C110_CARRIER_SHA,
    C110/'monthly_sample_schedule.json':C110_SCHEDULE_SHA,
    B107/'EXPECTED_READY.json':'e1a4c8d76ed7050ec550c4eefe0b40e6a52878ad902a8ab3075354ebc54caee1',
    C102/'EXPECTED_READY.json':'364f252f2336b0ed052c1e653461acf3b7c3f947b07d3fe122c97f29b22bfd1c',
    C104/'EXPECTED_READY.json':'62ab403750a4324d941905c2ba4701cb999f8dcf70430e3eaf246d850387e679',
    C105/'EXPECTED_READY.json':'0df0d403d17c84ab6b01d1be2f2eb0a97e8eb3edbff28282c23162de5c0314e9',
    C109/'EXPECTED_READY.json':'bf5d7a0edda9cbc5fafff35e80c62c07b98e9b7867b181b301550bbb4bf0474a',
    C106/'c104_metadata_overlay.json':'47d68353a5283a678736c8760fcbf34bcbcfefcb81f713d4d45175f5ee6867ce',
}
readset={}
def load(path,parent_manifest=False):
    data=path.read_bytes()
    p=dict(path=str(path),bytes=len(data),sha256=sha(data))
    if path in known:
        assert p['sha256']==known[path]
    if parent_manifest:
        m=load(path.parent/'delivery_manifest.json')
        doc=m.get('members')
        if doc is not None:
            d=doc[path.name]
        else:
            d,=[v for v in m['files'] if v['path']==str(path)]
        assert all(d[k]==v for k,v in p.items()),path
    readset[str(path)]=p
    return json.loads(data)

m=load(C110/'monthly_sample_schedule.json')
carrier=load(C110/'carrier_read_plan.json')
by_month={r['period']:r for r in m['months']}
first=load(C109/'EXPECTED_READY.json',True)
old2010=load(C109/'CODE_READY.json',True)
firstrow=by_month['201001']
assert first['period']=='201001' and first['decision_at']==firstrow['score'] and first['keys']==2916
assert set(old2010['targets'])=={f'SHARADAR:{n}' for n in firstrow['sample_native_ids']}
assert set(first['source_states'])==set(m['source_ids'])
amend=load(C106/'c104_metadata_overlay.json',True)
static=by_month['202012']
native_set=set(static['sample_native_ids'])
sources=set(m['source_ids'])
reuse={'201001':dict(keys=first['keys'],data_pins=[first['expected_rows']],clock=first['decision_at'],
                    reads_this_planning_run=0,confirm_exact_key_census_before_prospective_use=True),
       '202012':dict(keys=0,groups=[],clock=static['score'],reads_this_planning_run=0,
                    confirm_exact_key_census_before_prospective_use=True)}

for label,path,definition,sample_key,ids_key,sources_key,expected_key in (
    ('annual28',B96,B96,'sample','sample_native_ids','all_28_sources','actual_keys'),
    ('quarter8_corrected',B107,B99,'sample','native_ids','sources','actual_keys'),
    ('balance47',C102,C102,'sample','native_ids','sources','keys'),
    ('flow75_metadata_overlay',C104,C104,'exact_sample','native_ids','sources','keys'),
    ('statistics4',C105,C105,'exact_sample','native_ids','sources','keys'),
):
    exp=load(path/'EXPECTED_READY.json',True)
    sample=load(definition/'CODE_READY.json',True)[sample_key]
    assert set(sample[ids_key])==native_set and sample['period']=='202012'
    clock=sample.get('decision_at') or sample['signal_at']
    assert clock==static['score']
    group=set(sample[sources_key])
    declared=set(exp.get('source_states',exp.get('by_source',{})))
    assert declared==group and group<=sources and exp[expected_key]==len(group)*18
    points=exp.get('expected_rows',exp.get('result'))
    if label=='flow75_metadata_overlay':
        assert amend['base_expected_rows_pin']==points and set(amend['changes_by_source'])<=group
    reuse['202012']['groups'].append(dict(group=label,keys=exp[expected_key],sources=sorted(group),data_pin=points,
                metadata_overlay_pin=readset[str(C106/'c104_metadata_overlay.json')] if label=='flow75_metadata_overlay' else None))
    reuse['202012']['keys']+=exp[expected_key]
    sources-=group
assert not sources and reuse['202012']['keys']==2916

years=[]
global_hash=hashlib.sha256()
for y in range(2010,2026):
    months=[r for r in m['months'] if r['period'][:4]==str(y)]
    assert len(months)==12
    missing=[r for r in months if r['period'] not in reuse]
    index={}
    local=hashlib.sha256()
    for q in missing:
        for n in q['sample_native_ids']:
            index.setdefault(n,[]).append(q['period'])
        local.update((q['key_sha256']+'\n').encode())
    global_hash.update((local.hexdigest()+'\n').encode())
    years.append(dict(year=y,calendar_months=[r['period'] for r in months],reuse=[r['period'] for r in months if r['period'] in reuse],
                    new_oracle_months=[r['period'] for r in missing],new_keys=sum(r['sample_keys'] for r in missing),
                    owned_native_queries=len(index),native_to_periods=index,ordered_month_key_digest_sha256=local.hexdigest(),
                    temporal_policy='each query filters independent immutable versions by exact decision clock; carrier body only'))
summary=Counter(q['new_keys'] for q in years)
assert summary==Counter({34992:14,32076:2})
assert sum(y['new_keys'] for y in years)==554040
new_count=sum(len(y['new_oracle_months']) for y in years)
assert new_count==190
baseline=first['expected_rows']['bytes']
write(HERE/'annual_expectation_plan.json',dict(status='PROSPECTIVE_ANNUAL_ORACLE_ONLY_NOT_RELEASED',years=years,
     full_keys=559872,referenced_keys=5832,new_calculation_keys=554040,new_months=new_count,preparation_body_reopens=0,
     c110_union=558,needed_owned_carrier_format=VERSION,old_expected_reuse=reuse,key_digest_root=global_hash.hexdigest(),
     example_bytes_201001=baseline,planning_bytes_point=baseline*new_count,
     storage_proposal=dict(per_year_package_bytes=64<<20,total_new_expectation_bytes=640<<20,rss_bytes=2<<30,threads=2,
        disk_reserve_bytes=8<<30,carrier_bytes_separate=128<<20),
     state='year commits only when all new months and any linked frozen previous checks pass',
     control_pins=list(readset.values()),numerical_bodies_read=0,formula_calls_this_plan=0,effects=False))
print('C111_ANNUAL_PLAN years=16 reused_months=2 new_months=190 new_keys=554040',flush=True)
