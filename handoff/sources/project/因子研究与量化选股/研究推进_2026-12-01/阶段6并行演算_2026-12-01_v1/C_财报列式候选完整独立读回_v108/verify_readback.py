"""Full ordered, typed, independent D107 readback from the C108 exact release."""
import gzip
import hashlib
import io
import json
import os
import resource
import shutil
import sys
import time
from collections import Counter
from fractions import Fraction
from itertools import zip_longest
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc

H=Path(__file__).resolve().parent
CTL=H.parents[2]/'中控/新中控接手_2026-12-01'
RELEASE=CTL/'C108财报列式候选419580行独立读回准读_v1.json'
RELEASE_SHA='c9a49b14c5335346a5d86928ecff5e6e535b03a966e18d899518307749c8fb91'
CORE_DIR=H.parent/'C_财报列式共享依赖独立读取验收准备_v107'
ORDER=('security_id','source_id','period_id','component_id')
ROLES={'envelopes','facts','leaf_paths','leaves','refs','version_paths','versions'}
GROUPS=['D95','D98','D101','D103','D105']
SENTINEL=object()

def require(ok,code):
    if not ok:
        raise ValueError(code)

def sha(b):
    return hashlib.sha256(b).hexdigest()

def native_rss():
    value=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return value if sys.platform=='darwin' else value*1024

def write(name,body):
    with (H/name).open('x',encoding='utf-8') as file:
        json.dump(body,file,ensure_ascii=False,indent=2)
        file.write('\n')

class Once:
    def __init__(self,log):
        self.log=log
        self.seen=set()
        self.totals=Counter()
        self.files=Counter()
        self.pins={}
    def note(self,event,**fields):
        self.log.write(json.dumps(dict(event=event,**fields),separators=(',',':'),ensure_ascii=False)+'\n')
        self.log.flush()
    def read(self,descriptor,kind):
        path=Path(descriptor['path'])
        require(path.is_absolute() and path.resolve()==path and path not in self.seen,'OUTSIDE_OR_REPEATED_PIN')
        if kind in ('baseline','candidate'):
            require(self.pins.get(path)==(descriptor,kind),'DATA_PATH_OUTSIDE_RELEASE')
        self.seen.add(path)
        self.note('OPEN',role=kind,**descriptor)
        with path.open('rb') as source:
            before=os.fstat(source.fileno())
            raw=source.read(descriptor['bytes']+1)
            after=os.fstat(source.fileno())
        self.totals[kind]+=len(raw)
        self.files[kind]+=1
        digest=sha(raw)
        self.note('RETURNED',role=kind,path=str(path),actual_bytes=len(raw),actual_sha256=digest)
        require(len(raw)==descriptor['bytes'] and digest==descriptor['sha256'] and
                (before.st_size,before.st_mtime_ns,before.st_ino)==(after.st_size,after.st_mtime_ns,after.st_ino),
                'SIZE_HASH_OR_INODE_DRIFT:'+str(path))
        return raw

def setup(reader):
    actual=RELEASE.read_bytes()
    require(len(actual)==25250 and sha(actual)==RELEASE_SHA,'RELEASE_PIN')
    auth=json.loads(actual)
    require(auth['status']=='ROOT_RELEASED_FULL_REAL_CODEC_INDEPENDENT_READBACK_ONLY' and
            Path(auth['output_directory'])==H and auth['effects'] is False and auth['full_keys']==419580,
            'RELEASE_SCOPE')
    require(auth['source_payload_passes']==auth['candidate_payload_passes']==1 and
            auth['prepared709_reads']==auth['original_raw_table_reads']==auth['formula_calls']==0,
            'RELEASE_SCOPE')
    schema=json.loads(reader.read(auth['producer_schema'],'control'))
    reader.read(auth['producer_protocol'],'control')
    plan=json.loads(reader.read(auth['input_plan'],'control'))
    encoded=json.loads(reader.read(auth['candidate_encode'],'control'))
    indep=json.loads(reader.read(auth['reader_public_manifest'],'control'))
    prior=CORE_DIR/'delivery_manifest.json'
    prev_raw=prior.read_bytes()
    require(sha(prev_raw)=='33aa5e4c77e8da7a7b4804361649b6f0985620b1983fd27571fe5795c9a00b8a','CORE_RELEASE_PIN')
    prev=json.loads(prev_raw)
    reader.read(prev['members']['reader_core.py'],'control')
    adapter_pin=indep['members']['adapter.py']
    reader.read(adapter_pin,'control')
    sys.path.insert(0,str(Path(adapter_pin['path']).parent))
    from adapter import Partition
    from reader_core import read_wire,wire,difference
    require(auth['candidate_commits']==encoded['buckets'] and
            auth['source_payload_files']==plan['input_files']==320 and
            auth['source_payload_bytes']==plan['input_bytes']==267750105 and
            [b['bucket'] for b in plan['buckets']]==list(range(64)) and
            sum(b['keys'] for b in plan['buckets'])==419580 and set(schema['tables'])==ROLES,
            'CALIBRATION_PLAN_AXIS')
    partition_root=Path(auth['candidate_encode']['path']).parent/'buckets'
    commits=[]
    for b,cp in zip(plan['buckets'],auth['candidate_commits'],strict=True):
        j=b['bucket']
        parent=partition_root/f'bucket={j:02d}'
        require(Path(cp['path'])==parent/'commit.json' and [x['group'] for x in b['inputs']]==GROUPS,'PARTITION_SCOPE')
        commit=json.loads(reader.read(cp,'candidate_commit'))
        files=commit['files']
        require(commit['bucket']==j and commit['keys']==b['keys'] and commit['version']==schema['version'] and
                set(files)==ROLES and
                all(Path(p['path'])==parent/(role+'.parquet') for role,p in files.items()),'COMMIT_SCOPE')
        commits.append(commit)
        for role,pin in [('baseline',r['input']) for r in b['inputs']]+[('candidate',p) for p in files.values()]:
            path=Path(pin['path'])
            require(path not in reader.pins and path.stat().st_size==pin['bytes'],'MEMBER_SIZE_OR_UNIQUENESS')
            reader.pins[path]=(pin,role)
    for kind,files_key,bytes_key in (
        ('baseline','source_payload_files','source_payload_bytes'),
        ('candidate','candidate_payload_files','candidate_table_bytes')):
        items=[p for p,role in reader.pins.values() if role==kind]
        require(len(items)==auth[files_key] and sum(x['bytes'] for x in items)==auth[bytes_key],'BODY_CAP_BINDING')
    require(reader.totals['candidate_commit']==auth['candidate_commit_bytes']==173897 and
            auth['candidate_table_bytes']+auth['candidate_commit_bytes']==auth['candidate_table_and_commit_bytes']==43845750,
            'COMMIT_VS_PAYLOAD_ACCOUNTING')
    return auth,schema,plan,encoded,commits,Partition,read_wire,wire,difference

def key(r):
    k=tuple(r[x] for x in ORDER)
    require(all(type(p) is str and p for p in k),'BAD_KEY')
    return k

def key_digest(keys):
    return sha(''.join('\t'.join(k)+'\n' for k in sorted(keys)).encode())

def exact_scalar(row,counts):
    if row['state']!='FINITE':
        require(row['state'] in ('HELD','SOURCE_NULL') and row['raw_exact'] is None,'NONFINITE_STATE_OR_EXACT')
        counts[row['state']]+=1
        return
    raw=row['raw_exact']
    require(type(raw) is str and row['raw_kind']=='rational_exact','FINITE_WIRE_KIND')
    val=Fraction(raw)
    require(str(val)==raw,'FINITE_RATIONAL_NOT_CANONICAL')
    if 'raw_value' in row:
        require(row['raw_value']==raw,'RAW_VALUE_WIRE_MISMATCH')
    if 'raw_numerator' in row or 'raw_denominator' in row:
        require(row.get('raw_numerator')==str(val.numerator) and row.get('raw_denominator')==str(val.denominator),
                'EXACT_INTEGER_PAIR_MISMATCH')
        counts['integer_pairs']+=1
    counts['FINITE']+=1

def projected_queries(facts,reference):
    fields=[*ORDER,'state']
    actual=facts.read(columns=fields,use_threads=False)
    require(actual.to_pylist()==reference,'NARROW_FACTS_WIRE_MISMATCH')
    first=reference[0]
    queries=[
        {'period_id':'202012'},
        {'source_id':first['source_id']},
        {'security_id':first['security_id']},
        {'state':'HELD'},
        {'period_id':'202012','source_id':first['source_id'],'security_id':first['security_id'],'state':first['state']},
        {'period_id':'202011'},
    ]
    evidence=[]
    for where in queries:
        conditions=[pc.equal(actual[col],value) for col,value in where.items()]
        mask=conditions[0]
        for condition in conditions[1:]:
            mask=pc.and_kleene(mask,condition)
        queried=actual.filter(mask).to_pylist()
        wanted=[r for r in reference if all(r[col]==value for col,value in where.items())]
        require(queried==wanted,'PREDICATE_MISMATCH:'+str(where))
        evidence.append(dict(filters=where,keys=len(wanted)))
    return evidence

def partition(reader,schema,b,c,pclass,read_wire,wire,difference,global_ref,global_dec,cap):
    j=b['bucket']
    all_candidates={k:reader.read(p,'candidate') for k,p in c['files'].items()}
    reader.note('BUCKET_INPUT_TABLES_PASSED',bucket=j,candidate_bytes=sum(map(len,all_candidates.values())))
    p=pclass(schema,all_candidates)
    # References compare in the published sequence; date/source/native/state queries use the same physical facts.
    candidate=iter(p.rows())
    expected_hash=hashlib.sha256()
    actual_hash=hashlib.sha256()
    seen=set()
    projected=[]
    hist=Counter()
    coverage=Counter()
    differences=[]
    for item in b['inputs']:
        local=set()
        data=reader.read(item['input'],'baseline')
        with gzip.GzipFile(fileobj=io.BytesIO(data)) as gz:
            for raw in gz:
                ref=read_wire(raw)
                got=next(candidate,SENTINEL)
                require(got is not SENTINEL,'MISSING_CANDIDATE_ROW')
                k=key(ref)
                require(k not in seen and int(k[0].split(':')[-1])%64==j and k[2:] == ('202012','raw_exact'),
                        'DUPLICATE_OR_OFF_AXIS_BASELINE_KEY')
                seen.add(k)
                local.add(k)
                a,b_wire=wire(ref)+b'\n',wire(got)+b'\n'
                expected_hash.update(a)
                actual_hash.update(b_wire)
                global_ref.update(a)
                global_dec.update(b_wire)
                if a!=b_wire:
                    paths=[]
                    for path,kind in difference(ref,got):
                        paths.append(dict(path=path,kind=kind))
                        if len(paths)>=8:
                            break
                    differences.append(dict(key=k,decoded_key=key(got),first_fields=paths))
                    if len(differences)==16:
                        break
                exact_scalar(ref,hist)
                projected.append({x:ref[x] for x in (*ORDER,'state')})
                branches=ref.get('details',{}).get('branches',{})
                if isinstance(branches,dict):
                    for dim in ('ARY','ARQ'):
                        branch=branches.get(dim)
                        if isinstance(branch,dict):
                            coverage[f'{dim}_branch']+=1
                            if 'used' in branch:
                                coverage[f'{dim}_used_present']+=1
                                if branch['used']==[]:
                                    coverage[f'{dim}_used_empty']+=1
                coverage['rows_with_actual_publication_key']+=int('actual_published_at' in ref)
                coverage['rows_with_explicit_actual_publication_null']+=int('actual_published_at' in ref and ref['actual_published_at'] is None)
                coverage['rows_with_top_used_key']+=int('used' in ref)
            if differences:
                write('first_difference.json',dict(bucket=j,mismatches=differences))
                raise ValueError('COMPLETE_TYPED_WIRE_DIFF')
        require(len(local)==item['keys'] and key_digest(local)==item['keys_sha256'],'BASELINE_GROUP_KEY_DIGEST')
        del data
        require(native_rss()<=cap,'RSS_CAP')
    require(next(candidate,SENTINEL) is SENTINEL and len(seen)==b['keys']==c['keys'] and
            key_digest(seen)==c['key_sha256'],'COMPLETE_PARTITION_KEY_OR_ORDER')
    require(actual_hash.hexdigest()==expected_hash.hexdigest()==c['typed_rows_sha256'],'INDEPENDENT_BUCKET_DIGEST')
    checks=projected_queries(p.facts,projected)
    for name in ('leaf_paths','version_paths'):
        for cell in p.book[name]['ids']:
            ids=cell.as_py()
            require(type(ids) is list,'NULL_PATH_TABLE')
            coverage[f'{name}_occurrences']+=len(ids)
            coverage[f'{name}_repeated_occurrences']+=len(ids)-len(set(ids))
    p.release_cache()
    return dict(bucket=j,keys=len(seen),states=dict(hist),coverage=dict(coverage),queries=checks,
                typed_rows_sha256=actual_hash.hexdigest(),key_sha256=key_digest(seen),
                candidate_bytes=sum(map(len,all_candidates.values())),
                support_decoded_bytes=p.support_decoded_bytes,peak_rss=native_rss())

def main():
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    with (H/'read_ledger.jsonl').open('x',encoding='utf-8') as ledger:
        rd=Once(ledger)
        auth,schema,plan,encoded,commits,pclass,decode,wire,diff=setup(rd)
        cap=auth['caps']
        require(cap['threads']==2 and shutil.disk_usage(H).free>=cap['disk_reserve_bytes']+cap['output_bytes'],
                'RESOURCE_PREFLIGHT')
        print(f'C108_START pid={os.getpid()} buckets=64 old_objects=320 new_tables=448',flush=True)
        expected_hash=hashlib.sha256()
        actual_hash=hashlib.sha256()
        receipts=[]
        states=Counter()
        coverage=Counter()
        start=time.monotonic()
        for b,c in zip(plan['buckets'],commits,strict=True):
            one=partition(rd,schema,b,c,pclass,decode,wire,diff,expected_hash,actual_hash,cap['rss_bytes'])
            receipts.append(one)
            states.update(one['states'])
            coverage.update(one['coverage'])
            rd.note('BUCKET_COMPLETE',**one)
            require(native_rss()<=cap['rss_bytes'] and shutil.disk_usage(H).free>=cap['disk_reserve_bytes'] and
                    sum(p.stat().st_size for p in H.iterdir() if p.is_file())<cap['output_bytes'],'RESOURCE_DURING_RUN')
            if one['bucket']%8==7 or one['bucket']==0:
                print(f'C108_PROGRESS pid={os.getpid()} bucket={one["bucket"]} keys={sum(r["keys"] for r in receipts)} rss={native_rss()}',flush=True)
        require(sum(r['keys'] for r in receipts)==419580 and all(Path(p['path']) in rd.seen for p,_ in rd.pins.values())
                and rd.files['baseline']==320 and rd.files['candidate']==448 and rd.files['candidate_commit']==64,
                'COMPLETE_FILE_AND_ROW_SCOPE')
        require(rd.totals['baseline']==267750105 and rd.totals['candidate']==43671853 and
                rd.totals['candidate_commit']==173897,'EXACT_READ_BYTES')
        digest=actual_hash.hexdigest()
        require(digest==expected_hash.hexdigest()==encoded['typed_rows_sha256'],'INDEPENDENT_GLOBAL_DIGEST')
        require(sum(states[k] for k in ('FINITE','SOURCE_NULL','HELD'))==419580,'EXACT_OUTPUT_STATES')
        result=dict(status='C108_FULL_INDEPENDENT_ROW_AND_QUERY_READBACK_PASS',pid=os.getpid(),keys=419580,
            buckets=receipts,states=states,coverage=coverage,query_checks=sum(len(r['queries']) for r in receipts),
            root_reference_sha256=expected_hash.hexdigest(),root_candidate_sha256=digest,
            matches_producer_encode_root=True,mismatches=0,opening_counts=rd.files,read_bytes=rd.totals,
            preliminary_control_rejection='Controller corrected old payload_bytes terminology before release; no C108 real reads then',
            peak_rss_bytes=native_rss(),elapsed_seconds=time.monotonic()-start,threads=2,source709_reopens=0,
            original_raw_table_opens=0,formula_calls=0,effects=False)
        write('result.json',result)
        print(f'C108_COMPLETE pid={os.getpid()} keys=419580 root={digest} queries={result["query_checks"]} rss={native_rss()}',flush=True)

if __name__=='__main__':
    main()
