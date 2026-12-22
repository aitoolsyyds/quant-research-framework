"""Compare A70's own resumed and baseline streams, without opening source inputs."""
from collections import Counter
from datetime import datetime
import gzip
from hashlib import sha256
from itertools import zip_longest
import json
import math
import os
from pathlib import Path
import resource
from struct import pack
import sys
import time

H=Path(__file__).resolve().parent
RUN=H.parent/'A_MONTH61共享计算与恢复_v69'/'real_calibration_v70'
CAP=268435456
RSS=1073741824
MISSING=object()
REFERENCE_STATES={'FINITE','SOURCE_NULL','HELD'}


def require(ok,reason):
    if not ok:
        raise ValueError(reason)


def encode(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def bits(value):
    if value is None:
        return None
    require(type(value) is float and math.isfinite(value),'FLOAT64_VALUE_REQUIRED')
    return pack('>d',value)


def key(row):
    return row['period_id'],row['native_security_id'],row['source_id'],row['component_id']


def leaf_stats(node,out):
    if type(node) is dict:
        for v in node.values():
            leaf_stats(v,out)
    elif type(node) is list:
        for v in node:
            leaf_stats(v,out)
    elif type(node) is str:
        s=node.split(':')
        if len(s)==10 and s[:2]==['A61_REAL','P'] and s[2] in ('1','2'):
            require(all(x.isascii() and x.isdecimal() for x in s[3:9]),'NUMERIC_LOCATOR_COMPONENTS')
            out['physical_namespace_'+s[2]]+=1
        elif s[:2]==['A61_REAL','ABSENT']:
            out['explicit_absence_leaves']+=1
        elif s[:2]==['A61_REAL','FF3']:
            out['FF3_boolean_leaves']+=1
        elif s[:2]==['A61_REAL','RF']:
            out['RF_monthly_leaves']+=1
        elif s[0]=='A61_REAL_STOCKS' and s[-1]=='closeadj_return':
            out['derived_monthly_nodes']+=1
        else:
            raise ValueError('UNKNOWN_DEPENDENCY_LOCATOR:'+node)
    else:
        raise ValueError('NONSTRING_LOCATOR_LEAF')


class Counters:
    def __init__(self, raw):
        self.raw=raw
        self.count=0
        self.digest=sha256()

    def read(self,n=-1):
        b=self.raw.read(n)
        self.count+=len(b)
        self.digest.update(b)
        return b


def metadata(name):
    return json.loads((RUN/name).read_bytes())


def compare_year(year,resume,baseline,run_id):
    ap=RUN/'shards'/year/'features.jsonl.gz'
    bp=RUN/'baseline'/year/'features.jsonl.gz'
    require(ap.is_file() and bp.is_file(),'MISSING_YEAR_PART')
    af,bf=ap.stat(),bp.stat()
    meta=[resume,baseline]
    require(all(st.st_size==m['compressed']['bytes'] for st,m in zip((af,bf),meta,strict=True)),
            'COMMITTED_COMPRESSED_SIZE')
    require(af.st_size+bf.st_size<=CAP,'YEAR_ENCODED_CAP')
    plain=[sha256(),sha256()]
    states=Counter()
    leaves=Counter()
    keys=set()
    errors=[]
    with ap.open('rb',buffering=0) as ra, bp.open('rb',buffering=0) as rb:
        a,b=Counters(ra),Counters(rb)
        with gzip.GzipFile(fileobj=a) as ga,gzip.GzipFile(fileobj=b) as gb:
            for la,lb in zip_longest(ga,gb,fillvalue=MISSING):
                require(la is not MISSING and lb is not MISSING,'OUTPUT_ROW_COUNT_DRIFT')
                plain[0].update(la);plain[1].update(lb)
                x,y=json.loads(la),json.loads(lb)
                k,other=key(x),key(y)
                require(k==other and k not in keys,'ORDER_DUPLICATE_OR_KEY_DRIFT')
                keys.add(k)
                require(k[0][:4]==year and x['origin']==y['origin']=='REAL' and
                        x['typed_supply_manifest_hash']==y['typed_supply_manifest_hash']==run_id,'YEAR_RUN_ID')
                require(x['raw_kind']=='float64' and x['state'] in REFERENCE_STATES,'RESULT_TYPE_OR_STATE')
                require(x['actual_published_at'] is x['actual_available_at'] is x['score'] is None,'ACTUAL_CLOCK_OR_SCORE')
                require(x['signal_available_at']==x['qualification_model_clock'],'SCORE_VS_QUALIFICATION_CLOCK')
                if x['latest_input_available_at'] is not None:
                    require(datetime.fromisoformat(x['latest_input_available_at'])<=
                            datetime.fromisoformat(x['signal_available_at']),'FUTURE_INPUT_CLOCK')
                bx,by=bits(x['raw_value']),bits(y['raw_value'])
                require((bx is not None)==(x['state']=='FINITE') and bits(x['raw'])==bx,'RAW_STATE_OR_ALIAS')
                same_deps=(encode(x['dependency_locators'])==encode(y['dependency_locators'])
                           and encode(x['physical_month_dependencies'])==encode(y['physical_month_dependencies']))
                if bx!=by or not same_deps or la!=lb:
                    errors.append(dict(key=k,bits_equal=bx==by,complete_leaves_equal=same_deps,
                        changed_fields=sorted(n for n in x.keys()|y.keys()
                                              if n not in x or n not in y or encode(x[n])!=encode(y[n]))))
                states[x['state']]+=1
                leaf_stats([x['dependency_locators'],x['physical_month_dependencies']],leaves)
    p=[s.hexdigest() for s in plain]
    digests=[a.digest.hexdigest(),b.digest.hexdigest()]
    require(all(c.count==m['compressed']['bytes'] and h==m['compressed']['sha256']
                for c,m,h in zip((a,b),meta,digests,strict=True)),'COMPRESSED_COMMIT_HASH')
    require([m['plain_sha256'] for m in meta]==p,'PLAIN_COMMIT_HASH')
    axis=sha256(encode(sorted(keys))).hexdigest()
    require(all(m['keys']==len(keys) and m['key_sha256']==axis for m in meta),'KEY_COMMIT_HASH')
    require(dict(states)==resume['states'],'STATE_COUNTS')
    for path,before in ((ap,af),(bp,bf)):
        after=path.stat()
        require((after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns)==
                (before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns),'COMPARE_FILE_DRIFT')
    peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    require(peak<RSS,'COMPARE_RSS_CAP')
    return dict(year=year,rows=len(keys),states=dict(states),leaves=dict(leaves),key_sha256=axis,
              resumed=resume,baseline=baseline,raw_bits_and_full_row_equal=len(keys)-len(errors),
              differences=len(errors),difference_samples=errors[:12],
              actual_compare_encoded_bytes=a.count+b.count,gzip_bytes_equal=digests[0]==digests[1],
              elapsed_peak_rss_bytes=peak)


def main():
    t=time.monotonic()
    prefix,resume,base=(metadata(s+'_receipt.json') for s in ('prefix','resume','baseline'))
    run=prefix['run_id']
    require(run==resume['run_id']==base['run_id'] and len({x['pid'] for x in (prefix,resume,base)})==3,
            'CROSS_PROCESS_SAME_RUN_REQUIRED')
    require(prefix['combined_scope_keys']==5856 and resume['combined_scope_keys']==base['combined_scope_keys']==16287,
            'FIXED_RELEASED_COUNTS')
    require(set(prefix['completed'])=={'2010','2019'} and set(resume['years_newly_committed'])=={'2020','2024','2025'},
            'CONFIRMED_RESUME_CUTOFF')
    require(set(resume['completed'])==set(base['completed']),'BASELINE_YEAR_SCOPE')
    require(all(resume['completed'][y]==x for y,x in prefix['completed'].items()),'PAST_COMMIT_DRIFT')
    results=[]
    states=Counter()
    leaves=Counter()
    for year in sorted(resume['completed']):
        result=compare_year(year,resume['completed'][year],base['completed'][year],run)
        results.append(result)
        states.update(result['states'])
        leaves.update(result['leaves'])
        print(json.dumps(dict(stage='A70_YEAR_SELF_COMPARE',year=year,rows=result['rows'],
                              mismatches=result['differences'],equal_gzip=result['gzip_bytes_equal']),
                         ensure_ascii=False),flush=True)
    count=sum(r['rows'] for r in results)
    differences=sum(r['differences'] for r in results)
    require(count==16287 and states.total()==count and leaves['physical_namespace_2']>0,'FULL_SCOPE_COMPARISON')
    report=dict(status='A70_SELF_COMPARE_PASS' if differences==0 else 'A70_SELF_COMPARE_DIFFERENCES',
         run_id=run,pid=os.getpid(),expected_keys=16287,rows=count,states=states,leaves=leaves,
         differences=differences,per_year=results,owned_result_files_opened=2*len(results),
         compressed_bytes_consumed=sum(r['actual_compare_encoded_bytes'] for r in results),
         real_source_store_opens=0,A68_parts_opened=0,C76_independent_numeric_expected_opened=0,
         effects=0,elapsed_seconds=time.monotonic()-t,
         peak_rss=max(r['elapsed_peak_rss_bytes'] for r in results))
    with (H/'resume_vs_uninterrupted.json').open('x',encoding='utf8') as f:
        json.dump(report,f,ensure_ascii=False,sort_keys=True,indent=2)
        f.write('\n');f.flush();os.fsync(f.fileno())
    print(json.dumps(dict(stage=report['status'],pid=os.getpid(),rows=count,states=states,
                          mismatch_count=differences,encoded_bytes=report['compressed_bytes_consumed'])),flush=True)
    return 0 if differences==0 else 2


if __name__=='__main__':
    sys.exit(main())
