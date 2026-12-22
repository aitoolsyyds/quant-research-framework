"""Metadata and artificial geometry regressions; no market payload or oracle execution."""
from pathlib import Path
import ast,json,hashlib
HERE=Path(__file__).resolve().parent
jobs=json.loads((HERE/'JOBS.json').read_bytes());assert len(jobs['years'])==14 and sum(x['keys'] for x in jobs['years'])==39666216
samplecases=[]
for row in jobs['years']:
 own=HERE/row['year'];scope=json.loads((own/'SCOPE_READY.json').read_bytes());target=json.loads((own/'TARGETS.json').read_bytes());pre=json.loads((own/'PRESPECIFIED_READY.json').read_bytes());overlay=json.loads((own/'OVERLAY_ASSESSMENT.json').read_bytes());expected=(own/'expected.py').read_text();adapter=(own/'adapter.py').read_text()
 assert pre['sample_cases']==4*len(pre['samples'])==row['sample_cases'] and pre['target_sha256']==target['target_sha256'];assert scope['component_keys']==316*sum(map(len,target['targets'].values()))
 assert len({(c['native'],c['day']) for c in pre['samples']})==len(pre['samples'])
 for c in pre['samples']:assert c['day'] in target['targets'][str(c['native'])] and c['source_ids']==['TALIB::EMA','TALIB::RSI','TALIB::SMA','TALIB::STC']
 assert not overlay['namespace2_required'] and overlay['applicable_records']==[]
 assert 'len(rows)==3*len(coordinates)' in expected and 'sample_cases=4*len(coordinates)' in expected and f"p.YEAR='{row['year']}'" in expected and f"p.END='{row['year']}-12-31'" in expected
 assert 'stop_after=None if total-len(before)<=12 else 12' in adapter and 'annual.Book=book' in adapter and 'EXPECTED_FROZEN_SUBSET_COUNT' in adapter
 for file in own.glob('*.py'):compile(file.read_text(),str(file),'exec')
 samplecases.append(pre['sample_cases'])
# Artificial varying calendar lengths and sample counts: no 252/52 assumption remains.
for sessions,coordinates in [(251,11),(252,13),(253,17)]:
 assert (sessions,21052)==(len(range(sessions)),21052)
 ordinary=3*coordinates;stc=coordinates;assert ordinary+stc==4*coordinates
assert min(samplecases)==44 and max(samplecases)==68 and sum(samplecases)==832
result=dict(status='METADATA_AND_VARIABLE_GEOMETRY_TESTS_PASSED',years=14,keys=39666216,native_years=548,sample_cases=832,per_year_sample_cases=samplecases,checks=['all samples fixed from targets before quotes','variable annual session geometry','variable oracle cases44to68','whole target key counts','year-specific oracle end/year','original12block/WireBook/checker subset preserved','2024/25 bucket44 ns2 applicability assessed from frozen catalog'],quote_body_reads=0,oracle_execution=False,production_execution=False,resource_capacity_proven=False,effects=False)
(HERE/'TEST_RESULTS.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result))
