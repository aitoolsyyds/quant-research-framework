"""Reuse B71/C76 for B74's locked bucket-00 coordinates, with a D75 rich reader."""
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from types import ModuleType
import json
import os
import shutil
import sys
import time
import traceback

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
N=H.parent
CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
RELEASE=CTL/'B80桶00三年独立预期实际输入准读_v1.json'
RELEASE_SHA='ba955f20658bdc5c8a7fa206510d578849375bc2dc4ab1f791aa7d1cd8bfda71'
B74=N/'B_A84与D74独立人工审查_v74'
B74_MAN='14194347b03ba585415eadc871ae7c874a8237aa478d3af5ce553f7d154c2a96'
B71=N/'B_跨期独立预期_2015_2025_v71'
B71_MAN='028886b8924165630b89b77d2041b0bbf4b5e0435d44d371c4f4fb5873143d42'
B75=N/'B_桶08余13年独立预期_v75'
B75_READY='8d6aae4c046bfa161748cc2a3bee89df5414070f1169daa6759430a4daaf177b'
A68=N/'A_MONTH61校准输入物化_v68'
A68_MAN='7479dc9027569d80b5a0a70dd3e219869d06f5006d1ca7dcd37604086cd89f55'
D74=N/'D_其余63桶价量共享缓存准备_v74'
D74_MAN='720f33dca171cbe16ec2f897dab9f4fe2b71400ba5c878dd4884ad5a40cd07dc'
D75=D74/'bucket_00_input_v1'
D75_MAN='9531705a85f35e27226cf7b2945627713b28a9c2d174c736a9518bf7c69bfdec'
G2=N.parent/'阶段5顺序数据验收/G2_既有行情注册适配_v1/source_descriptor.json'
G2_DIGEST='4672ac12721d4ec08c5e04e5870fd3b1472fb27685adbbcd0c389ed114257674'
YEARS=('2010','2015','2025')
MIB=1<<20
CAPS=dict(cache_encoded=64*MIB,arrow_per_step=256*MIB,rss=1024*MIB,threads=2,output=32*MIB,disk_reserve=8*1024*MIB)


def need(ok,message):
    if not ok:raise ValueError(message)


def sha(b):return sha256(b).hexdigest()

def file_pin(p,b):return dict(path=str(p),bytes=len(b),sha256=sha(b))

def listed(doc,root):
    entries=doc.get('files') or doc['members']
    return entries if isinstance(entries,dict) else {t.get('relative_path') or str(Path(t['path']).relative_to(root)):t for t in entries}


def bootstrap():
    p=B71/'delivery_manifest.json';b=p.read_bytes();need(sha(b)==B71_MAN,'FROZEN_B71_MANIFEST')
    heads=[file_pin(p,b)];refs=listed(json.loads(b),B71)
    for name,base in (('freeze_scope','freeze_scope.py'),('_b80_numerical_reuse','run_expectations.py')):
        p=B71/base;raw=p.read_bytes();fp=file_pin(p,raw)
        need((fp['sha256'],fp['bytes'])==(refs[base]['sha256'],refs[base]['bytes']),'FROZEN_B71_COMPONENT')
        heads.append(fp);m=ModuleType(name);m.__file__=str(p);sys.modules[name]=m
        exec(compile(raw,str(p),'exec'),vars(m))
    f=sys.modules['freeze_scope'];f.H=H;m.H=H
    # Keep the pinned independent kernels and dependency wire. Narrow only
    # the local result writer's limit for this separately budgeted task.
    old=m.oracle_definitions
    def defs(r):
        q=old(r);wire_writer=q[-1]['Limited']
        q[-1]['Limited']=lambda s,o,cap:wire_writer(s,o,min(cap,31*MIB))
        return q
    m.oracle_definitions=defs
    return f,m,heads


def room(f,extra=0,arrow=0):
    used=sum(p.stat().st_size for p in H.rglob('*') if p.is_file())
    need(used+extra<=CAPS['output'] and shutil.disk_usage(H).free>=CAPS['disk_reserve']+extra and
         arrow<=CAPS['arrow_per_step'] and f.rss()<=CAPS['rss'],'B80_LOCAL_RESOURCE_LIMIT')


def save(f,p,x):
    raw=f.wire(x)+b'\n';room(f,len(raw))
    with p.open('xb') as stream:stream.write(raw)
    return file_pin(p,raw)


def controls(r):
    release=r.json(RELEASE,RELEASE_SHA)
    need(release['status']=='B80_BUCKET00_PREDECLARED_ORACLE_INPUTS_RELEASED' and release['caps']==CAPS and
         release['years']==list(map(int,YEARS)) and release['sample_keys_total']==4392 and release['prior_sampling_unchanged'] is True and
         release['only_original_source_reads']==release['other_bucket_cache_reads']==0 and release['output_or_ef_tests'] is False and
         release['manifest']['sha256']==D75_MAN and release['prior_sample_plan']==str(B74/'bucket00_selection_plan.json'),
         'EXACT_B80_CONTROLLER_RELEASE')
    return release


def freeze(f,r):
    release=controls(r)
    pref=listed(r.json(B74/'delivery_manifest.json',B74_MAN),B74)['bucket00_selection_plan.json']
    p=B74/'bucket00_selection_plan.json';d=r.json(p,pref)
    need(d['status']=='BUCKET00_PUBLIC_METADATA_ONLY_SAMPLE_PLAN' and d['bucket']==0 and
         d['full_archive_manifest_sha256']==D75_MAN and d['D75_prepared_payload_opens']==0 and
         d['original_prices_opened']==d['formula_calls']==0 and tuple(d['years'])==YEARS and len(d['source_ids'])==61,
         'UNCHANGED_B74_COORDINATE_INPUT')
    outer={};identities=set();scopes={}
    for y,b in d['years'].items():
        q=b['picks'];need(len(q)==12 and not b['missing_second_slots'],'TWELVE_TWO_POSITION_B74_MONTHS')
        membership={period:[v['control']['native'],v['stress']['native']] for period,v in q.items()}
        k=f.scope_keys(membership,d['source_ids'])
        need(k==b['sample'] and len(k)==len(set(map(tuple,k)))==1464 and sha(f.wire(k))==b['sample_keys_sha256'] and
             all(a!=b and a%64==b%64==0 for a,b in membership.values()),'EXACT_B74_ANNUAL_SAMPLE_KEYS')
        identities.update(n for a in membership.values() for n in a)
        outer[y]=dict(full_keys=b['full_keys'],full_key_sha256=b['full_key_sha256'],sample_key_sha256=b['sample_keys_sha256'],
                      sample=b['sample'],sample_keys=1464,picks=b['picks'],monthly_axis=b['reference_monthly_axes'],
                      selected_native_caps=b['selected_native_caps'],exact_parts=b['exact_parts'])
        scopes[y]=dict(expected_keys=b['full_keys'],sample_keys=1464,full_sha=b['full_key_sha256'],sample_sha=b['sample_keys_sha256'])
    need(sum(x['expected_keys'] for x in scopes.values())==88328,'B74_COMPLETE_THREE_YEARS')
    a=save(f,H/'prespecified_scope.json',dict(status='B74_EXACT_SAMPLE_PREQUOTE_FROZEN',bucket=0,years=outer,sources=d['source_ids'],
        distinct_sample_natives=len(identities),unchanged_B74_sample_plan_sha256=pref['sha256'],B80_read_authority=RELEASE_SHA,
        original_market_opens=0,D75_prepared_parquet_opens=0,formula_calls=0,labels_or_effects=0))
    return dict(status='B80_SAMPLE_FROZEN_BEFORE_D75_BODY',B74_plan=pref,B80_release_sha=RELEASE_SHA,
                frozen_scope=a,profiles=scopes,distinct_sample_natives=len(identities),data_opens=0)


def sample_loader(f,snapshot):
    def read_scope(r):
        d=r.json(H/'prespecified_scope.json',snapshot['frozen_scope']);per=defaultdict(list);wanted=set()
        need(d['D75_prepared_parquet_opens']==0 and d['bucket']==0 and tuple(d['years'])==YEARS,'B80_PREQUOTE_SAMPLE_BOUND')
        for y,q in d['years'].items():
            sample=q['sample'];picked={period:[v['control']['native'],v['stress']['native']] for period,v in q['picks'].items()}
            need(sample==f.scope_keys(picked,d['sources']) and len(sample)==1464 and
                 sha(f.wire(sample))==q['sample_key_sha256']==snapshot['profiles'][y]['sample_sha'],'UNCHANGED_B74_SAMPLE_YEAR')
            for period,n in picked.items():
                row=q['picks'][period]
                for native in n:
                    per[native].append(dict(period_id=period,observation_endpoint=row['observation_endpoint'],score_at=row['score_at']))
            wanted.update(map(tuple,sample))
        need(len(wanted)==4392 and len(per)==d['distinct_sample_natives'],'ONLY_PREDECLARED_4392_KEYS')
        return d,per,wanted
    return read_scope


def rich_contract(r):
    refs=listed(r.json(A68/'delivery_manifest.json',A68_MAN),A68)
    code=r.get(A68/'projection_domain.py',refs['projection_domain.py']);m=ModuleType('_b80_a68_projection');m.__file__=str(A68/'projection_domain.py')
    exec(compile(code,m.__file__,'exec'),vars(m))
    dref=listed(r.json(D74/'delivery_manifest.json',D74_MAN),D74)['prepared_contract.json']
    d=r.json(D74/'prepared_contract.json',dref)
    schema=pa.schema([*m.SCHEMA,('open',pa.float64()),('open_purpose_quality_ready',pa.bool_()),('open_domain_ready',pa.bool_())])
    need(len(schema)==37 and [{'name':x.name,'type':str(x.type),'nullable':x.nullable} for x in schema]==d['storage']['exact_schema'],
        'EXACT_FROZEN_D74_37_FIELD_STORAGE_CONTRACT')
    return schema,m.exact_hash


def d75_controls(r):
    release=controls(r);m=r.json(D75/'INPUT_DATA_MANIFEST.json',release['manifest']);comp=r.json(D75/'INPUT_COMPLETE.json',release['input_complete'])
    need(m['contract']=='D74_SHARED_BASE_QUOTE_INPUT_V1' and m['schema']=='A73_SHARED_FULL_14_COLUMNS_NORMALIZED_V1' and
         m['bucket']==comp['bucket']==0 and m['run_id']==comp['run_id'] and
         m['input_complete']==release['input_complete'] and m['no_fallback_to_source'] is True and
         m['prepared_observation_rows']==comp['observations']==704361 and comp['formula_calls']==0 and
         comp['native_coverage_unresolved']==[] and comp['controls']==release['metadata_controls'], 'EXACT_D75_CACHE_HANDOFF')
    ctl={Path(x['path']).name:r.json(x['path'],x) for x in release['metadata_controls']}
    idx=ctl['native_index.json'];contract=ctl['input_contract.json'];led=ctl['source_read_ledger.json']
    need(idx['run_id']==m['run_id']==led['run_id'] and idx['blocking_input_issues'] is False and
         idx['base_clock_inconsistency_rows']==idx['duplicate_native_date_rows']==idx['unknown_assumed_clocks']==0 and
         idx['natives_without_observations']==comp['natives_without_observations'] and
         contract['actual_available_at'] is contract['actual_published_at'] is None and contract['base_only'] is True and
         led['formula_calls']==0 and comp['public_references'],'D75_QUALITY_AND_PROVENANCE_METADATA')
    cache=release['cache_facts'];expected=comp['source_groups']
    need(len(expected)==len(cache)==len({t['path'] for t in cache})==12 and cache==[t['facts'] for t in expected] and
         sum(t['bytes'] for t in cache)==release['cache_encoded_bytes']==54817381 and
         sum(t['rows'] for t in expected)==704361,'EXACT_D75_12_FILE_ENCODED_SCOPE')
    for k,t in enumerate(cache):
        p=Path(t['path']);need(p==D75/'parts'/f'source_rg{k:02}.parquet' and p.resolve()==p and p.stat().st_size==t['bytes'],'EXACT_CACHE_PART_META')
    return release,m,comp,idx,contract


def input_pass(f,oracle,r,state):
    selection,per,_=oracle.scope(r)
    release,m,complete,idx,contract=d75_controls(r)
    schema,logical_hash=rich_contract(r)
    require=f.require
    refs=f.members(f.B65,r)
    validator=oracle.pure_defs(r.get(f.B65/'input_qa.py',refs['input_qa.py']),
        {'parse_clocks','col','integer','validate_domain'},dict(vars(oracle),need=need))
    iv=validator['integer']
    descriptor=r.json(G2,G2_DIGEST);original=descriptor['source_row_group_prefix']
    limit=descriptor['source']['source_rows']
    need(contract['source']==descriptor['source'] and len(original)==373 and original[0]==0 and original[-1]==limit and
         all(x<y for x,y in zip(original,original[1:])),'D75_ORIGINAL_ARCHIVE_BOUNDARIES')
    origins=np.array(original,dtype=np.int64)
    caps={n:max(t['observation_endpoint'] for t in hist) for n,hist in per.items()}
    need(len(caps)<=48 and all(n%64==0 for n in caps),'B80_FIXED_SAMPLE_NATIVE_CAPS')
    union={}
    for y,q in selection['years'].items():
        independent={(a['pin']['path'],v['row_group']):(v['native'],v['cap'],v['rows_before_clipping'],v['frame_hash'])
                     for a in q['exact_parts'] for v in a['exact_row_groups']}
        direct={(w['path'],w['cache_row_group']):(int(n),cap,w['rows'],w['hash'])
                for n,cap in q['selected_native_caps'].items() for w in idx['observations'].get(n,{'windows':[]})['windows']
                if w['day_start']<=cap}
        need(independent==direct,f'EXACT_B74_SELECTED_RGS_STILL_BOUND:{y}')
        for key,(native,rc,rows,digest) in direct.items():
            prev=union.setdefault(key,(native,rows,digest));need(prev==(native,rows,digest),'SHARED_D75_NATIVE_FRAME_NO_ALIAS')
    for n,cap in caps.items():
        for w in idx['observations'].get(str(n),{'windows':[]})['windows']:
            if w['day_start']<=cap:
                need(union[w['path'],w['cache_row_group']]==(n,w['rows'],w['hash']),'ALL_NATIVE_PREFIX_FRAMES_FROM_B74')
    need(all(any(k[0]==t['path'] for k in union) for t in release['cache_facts']),'ALL_12_APPROVED_CACHE_MEMBERS_IN_COMBINED_PLAN')
    by_path=defaultdict(list)
    for (p,rg),(n,rows,digest) in sorted(union.items()):by_path[p].append((rg,n,rows,digest))
    b75=r.json(B75/'EXPECTED_READY.json',B75_READY)
    refs75=listed(b75,B75)
    out=H/'verified_input_v1';out.mkdir()
    clocks=None;public={}
    for nm,t in sorted(complete['public_references'].items()):
        p=B75/'verified_input_v1'/nm;ref=refs75[f'verified_input_v1/{nm}']
        need(ref['bytes']==t['bytes'] and ref['sha256']==t['sha256'],'FIXED_B75_PUBLIC_INPUT_BYTES_SAME_AS_D75')
        raw=r.get(p,ref,'own_checkpoint')
        local=out/nm;room(f,len(raw))
        with local.open('xb') as dest:dest.write(raw)
        public[nm]=file_pin(local,raw)
        if nm.endswith('.gz'):clocks=validator['parse_clocks'](raw)
    need(clocks is not None and len(public)==3 and sum(x['bytes'] for x in public.values())==301548,'B80_ONLY_3_PUBLIC_REFERENCE_BUFFERS')
    for q in selection['years'].values():
        for month,anchor in q['monthly_axis'].items():
            need(anchor['actual_qualification_published_at'] is None and clocks[anchor['observation_endpoint']]+timedelta(seconds=1)==datetime.fromisoformat(anchor['score_at'])
                 and anchor['qualification_model_at']==anchor['score_at'],'B80_NEXT_CLOSE_PLUS_ONE_SECOND')
    room(f,32*MIB-sum(t.stat().st_size for t in H.rglob('*') if t.is_file()))
    tmp=out/'sample_prefix.pending';writing=None;groups=[];seen=set();orig_seen=set();carrier_seen=set();qual=Counter()
    try:
        for i,spec in enumerate(complete['source_groups']):
            cache=spec['facts'];path=Path(cache['path'])
            # This is the only read of this paid cache file. Hashing and the
            # Arrow footer and row-group decoders share the verified buffer.
            raw=r.get(path,cache,'payload');pf=pq.ParquetFile(pa.BufferReader(raw))
            need(pf.schema_arrow.equals(schema,check_metadata=True) and pf.metadata.num_rows==spec['rows'],'FULL_D75_FOOTER_SCHEMA')
            statpart=Counter();bounds=idx['source_carriers'][f'1:{i}']
            for rg,n,rows,expected in by_path[str(path)]:
                need(rg<pf.num_row_groups and pf.metadata.row_group(rg).num_rows==rows,'FROZEN_D75_CACHE_ROW_GROUP_COUNT')
                frame=pf.read_row_group(rg,use_threads=False)
                state['arrow_bytes']+=frame.nbytes;state['decoded_rows']+=len(frame);state['full_hash_frames']+=1
                room(f,arrow=state['arrow_bytes'])
                need(frame.schema.equals(schema,check_metadata=True) and len(frame)==rows and logical_hash(frame)==expected,
                     f'D75_EXACT_FULL_37_FIELD_FRAME_HASH_BEFORE_PROJECTION:{i}:{rg}')
                iv_native=iv(frame,'native_security_id');ns=iv(frame,'source_namespace_id')
                col_date=iv(frame,'date',pa.int32());raw_date=frame['date'].to_pylist()
                phys=iv(frame,'source_row_id');or_rg=iv(frame,'original_row_group');or_off=iv(frame,'original_row_offset')
                cache_rg=iv(frame,'carrier_row_group');cache_off=iv(frame,'carrier_row_offset');cache_ord=iv(frame,'carrier_physical_ordinal')
                valid_group=(np.all(iv_native==n) and np.all(ns==1) and np.all(cache_rg==i) and
                    np.all((cache_off>=0)&(cache_off<bounds['rows'])) and np.array_equal(cache_ord,cache_off+bounds['start']) and
                    np.all((phys>=0)&(phys<limit)) and np.all((or_rg>=0)&(or_rg<len(original)-1)) and
                    np.all(or_off>=0) and np.all(col_date[1:]>col_date[:-1]))
                need(valid_group and np.array_equal(phys,origins[or_rg]+or_off) and np.all(phys<origins[or_rg+1]),
                     'D75_DISTINCT_EXACT_ORIGINAL_AND_CARRIER_POSITIONS')
                need(frame['available_at'].null_count==frame['published_at'].null_count==len(frame) and
                     frame['ordinary_observation_ready'].null_count==len(frame) and
                     frame['assumed_available_at'].to_pylist()==[clocks[d.isoformat()] for d in raw_date],
                     'D75_REAL_PUBLICATION_NULL_AND_MODELED_CLOCK')
                validator['validate_domain'](frame,qual)
                cap=np.datetime64(caps[n],'D').astype('int64');count=int(np.searchsorted(col_date,cap,side='right'))
                need(count>0,'B74_FRAME_HAS_OBSERVATION_BEFORE_BOUND_DATE')
                coordinates={(n,t.isoformat()) for t in raw_date[:count]};carrier=set(map(int,cache_ord[:count]));orig=set(map(int,phys[:count]))
                need(len(coordinates)==len(carrier)==len(orig)==count and not (coordinates&seen or carrier&carrier_seen or orig&orig_seen),
                     'D75_B80_GLOBAL_UNIQUE_OBSERVATIONS')
                seen.update(coordinates);carrier_seen.update(carrier);orig_seen.update(orig)
                # Selection is after full validation, and a common prefix is
                # used for all three years. The B71 oracle still caps per anchor.
                selected=frame.slice(0,count).select(oracle.KEEP)
                if writing is None:writing=pq.ParquetWriter(tmp,selected.schema,compression='zstd')
                room(f,selected.nbytes+MIB,state['arrow_bytes']);writing.write_table(selected)
                statpart.update(frames=1,decoded=rows,retained=count)
            groups.append(dict(part=i,cache_sha256=cache['sha256'],encoded_bytes=len(raw),**dict(statpart)))
            print(f'B80 D75 part {i:02d}: {statpart["frames"]} full hashes, {statpart["retained"]} retained rows',flush=True)
            del pf,raw
    finally:
        if writing is not None:writing.close()
    need(len(groups)==12 and state['full_hash_frames']==len(union) and r.bytes['payload']==54817381 and seen,
         'EXACT_ACTUAL_ONE_READ_OF_ALL_12_D75_FILES')
    p=out/'sample_prefix.parquet';tmp.rename(p);pin=file_pin(p,p.read_bytes())
    enddiag=[]
    for y,q in selection['years'].items():
        for month,picks in q['picks'].items():
            for role in ('control','stress'):
                obj=picks[role];n=obj['native'];d=picks['observation_endpoint'];observed=(n,d) in seen
                need((obj['endpoint_evidence']!='CONFIRMED_WINDOW_BOUNDARY' or observed) and
                     (obj['endpoint_evidence']!='OUTSIDE_ALL_OBSERVED_WINDOWS' or not observed),'POSTSELECT_ARCHIVE_ENDPOINT_EVIDENCE')
                enddiag.append(dict(period=month,native=n,role=role,endpoint=d,observed=observed))
    return dict(status='PASS_INPUT_ONLY',archive='D75_BUCKET00',D75_manifest_sha256=D75_MAN,D75_run=m['run_id'],
        prepared_sample_rows=len(seen),sample=pin,selected_natives=len(per),full_schema_fields=37,
        rich_frame_hashes_verified=state['full_hash_frames'],public_reference_checkpoints=public,
        actual_cache_parts=groups,endpoint_observations=enddiag,quality_counts=qual,
        selected_no_observation_natives=sorted(set(per)-{n for n,_ in seen}),actual_market_opens=0,A73_source_opens=0)


def main():
    phase=sys.argv[1];need(phase in {'freeze','input','expected','readback'},'B80_MODE');start=time.monotonic()
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    print(f'B80 {phase} PID={os.getpid()}',flush=True)
    f,oracle,boot=bootstrap();r=f.Reader();state=Counter();res={}
    try:
        room(f)
        if phase=='freeze':res=freeze(f,r)
        else:
            plan=r.json(H/'SAMPLE_FROZEN.json',sys.argv[2]);need(plan['status']=='B80_SAMPLE_FROZEN_BEFORE_D75_BODY','B80_APPROVED_FREEZE')
            oracle.scope=sample_loader(f,plan)
            if phase=='input':res=input_pass(f,oracle,r,state)
            else:
                q=r.json(H/'verified_input_v1/input_receipt.json',sys.argv[3])
                need(q['status']=='PASS_INPUT_ONLY' and q['D75_manifest_sha256']==D75_MAN and q['bytes']['payload']==54817381 and
                     q['formula_calls']==q['actual_market_opens']==0,'B80_OWN_CHECKPOINT_ONLY')
                if phase=='expected':res=oracle.compute(r,q,state)
                else:
                    res=oracle.readback(r,q,sys.argv[4],state)
                    res['status']='PASS_B80_4392_PREDECLARED_EXPECTED_ROWS_AND_DEPENDENCIES'
    except Exception:
        res.update(status='FAIL',error=traceback.format_exc());print(res['error'],flush=True);raise
    finally:
        p=H/{'freeze':'SAMPLE_FROZEN.json','input':'verified_input_v1/input_receipt.json','expected':'expected_v1/oracle_receipt.json',
             'readback':'expected_v1/readback_receipt.json'}[phase];p.parent.mkdir(exist_ok=True)
        res.update(pid=os.getpid(),stage=phase,elapsed_s=time.monotonic()-start,peak_rss_bytes=f.rss(),actual_market_opens=0,
                   non_D75_cache_opens=0,market_results_opened=0,labels_or_effects=0,bytes=dict(r.bytes),stats=dict(state),
                   bootstrap_reads=boot,reads=list(r.reads.values()),formula_calls=res.get('keys',0) if phase=='expected' else 0)
        save(f,p,res)
    print(json.dumps({k:res[k] for k in ('status','pid','keys','prepared_sample_rows','stats','states_by_year','bytes','peak_rss_bytes') if k in res}),flush=True)


if __name__=='__main__':main()
