"""Complete supplementary93 dependency records from existing C answers only."""
from pathlib import Path
import hashlib,json,resource,time
P=Path(__file__).resolve().parent
if(P/'result.json').exists():raise FileExistsError('no replay')
start=time.monotonic();meta=(P/'binding.json').read_bytes();binding=json.loads(meta)
reads=[]


def read(x):
    q=Path(x['path']);assert q.is_relative_to(P.parents[1])
    d=q.read_bytes();assert len(d)==x['bytes']and hashlib.sha256(d).hexdigest()==x['sha256']
    reads.append({'path':str(q),'bytes':len(d),'sha256':x['sha256'],'opens':1});return json.loads(d)


family=read(binding['independent_FAM_answer']);supp=read(binding['verified_supplement_copy'])
expected={str(r['permaticker']):{'prefilter_dependencies':r['dependencies'],'return_states':r['return_states'],'status':r['status']}for r in family if r['status']=='LAG_MISSING_FILTERED_OR_UNKNOWN_RETURN'}
assert len(expected)==93 and set(expected)==set(supp)
for sid,row in expected.items():
    assert row==supp[sid],sid
    assert len(row['prefilter_dependencies'])==5 and len(row['return_states'])==6
    for r in row['prefilter_dependencies']+row['return_states']:
        assert type(r['month_index'])is int
        if r['locator'] is not None:
            assert r['locator']['kind']=='monthly'and type(r['locator']['bucket'])is int and type(r['locator']['file_ordinal'])is int
result={'status':'PASS_ALL93_SUPPLEMENTARY_MISSING_DEPENDENCY_RECORDS_WAIT_ROOT','records':93,'prefilter_lag_records':465,'return_state_records':558,'exact_keys_status_months_and_typed_locators':True,'producer_original_reopens':0,'mathematical_recomputation':0,'data_checkpoint_reads':reads,'data_checkpoint_bytes':sum(r['bytes']for r in reads),'control_binding_read_bytes':len(meta),'RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'elapsed_seconds':time.monotonic()-start,'supersedes_limit_only':'prior supplementSHA/structure-only limit is now closed by independent exact93record comparison; no oldresult modified'}
(P/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k!='data_checkpoint_reads'},ensure_ascii=False),flush=True)
