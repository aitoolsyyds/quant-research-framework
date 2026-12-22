"""Bind frozen independent formula modules to an explicit month and cutoff."""
import gzip
import hashlib
import importlib.util
import io
import json
import os
import resource
import shutil
import sys
import time
from calendar import monthrange
from collections import Counter,defaultdict
from datetime import date,timedelta
from fractions import Fraction as F
from itertools import pairwise
from pathlib import Path

import pyarrow as pa

H=Path(__file__).resolve().parent
NUM=H.parent
CTL=H.parents[2]/'中控/新中控接手_2026-12-01'
AUTH=CTL/'C109财报162首201001月2916键独立预期准备放行_v1.json'
AUTH_SHA='19c2a72ee41b54bb608ce234e65bf89eb9e3f022405ca935141b5f923e2bbfda'
C102=NUM/'C_财报47余额增长事前独立预期_v102'
C104=NUM/'C_财报75严格四季流量事前独立预期_v104'
C105=NUM/'C_财报4统计事前独立预期_v105'
B107=NUM/'B_财报8季度重叠优先级修复复验_v107'
OVERLAY=NUM/'C_财报75七来源参数元数据独立检查_v106/c104_metadata_overlay.json'
PUBLIC_PINS={
 C102/'prepare.py':'76180ebb78ac482717306b18a6244d1f97960de08c9e1152cfee25ea68e71dc6',
 C102/'oracle.py':'5e81ca5a26f142028968c198732a599466c10685a63324c11fcde03c94fc300f',
 C104/'flow_oracle.py':'35f609424ae927dafea292dbb8db4d82df3de4956d5c5380c005728bcac17414',
 C105/'statistics_oracle.py':'1947ee80c162c3dee7109ec77b914e106e039414e8ffc451737d4d18deebe227',
 B107/'repair.py':'c89144ee1d45e18b139bc3d324c599880aa99d07988bced4c95e680071338143',
 OVERLAY:'47d68353a5283a678736c8760fcbf34bcbcfefcb81f713d4d45175f5ee6867ce'}
A,B,C,D,E=('A_ARY_ONLY','B_OSAP_MIXED_QUARTER','C_JKP_BALANCE_AND_GROWTH',
           'D_JKP_STRICT4Q_FLOW','E_JKP_STRICT4Q_STATISTICS')
GROUP_COUNTS={A:28,B:8,C:47,D:75,E:4}

def need(ok,why):
    if not ok:
        raise ValueError(why)

def sha(buf):
    return hashlib.sha256(buf).hexdigest()

def pin(path):
    buf=path.read_bytes()
    return dict(path=str(path),bytes=len(buf),sha256=sha(buf))

def pinned(desc):
    path=Path(desc['path'])
    need(path.resolve()==path,'CANONICAL_PIN_PATH')
    buf=path.read_bytes()
    need(len(buf)==desc['bytes'] and sha(buf)==desc['sha256'],'PUBLIC_OR_LOCAL_PIN_DRIFT:'+path.name)
    return buf

def write(path,obj):
    with path.open('x',encoding='utf-8') as out:
        json.dump(obj,out,ensure_ascii=False,indent=2,default=str)
        out.write('\n')

def scope():
    raw=AUTH.read_bytes()
    need(len(raw)==2717 and sha(raw)==AUTH_SHA,'AUTH_PIN')
    a=json.loads(raw)
    need(Path(a['output_directory'])==H and a['effects'] is False and a['period']=='201001','AUTH_SCOPE')
    sample,ledger,plan,units=(json.loads(pinned(a[k])) for k in
                              ('fixed_axis_sample','source_ledger','prepared_read_plan','canonical_wire_mapping'))
    need(a['decision_at']==sample['first_decision_at']=='2010-02-01T21:00:01+00:00' and
         a['keys']==sample['sample_cases']==2916,'SAMPLE_SCORE')
    cards=ledger['all_162_individual_rows']
    need(Counter(c['group'] for c in cards)==GROUP_COUNTS and len({x['source_id'] for x in cards})==162,
         'EXACT_SOURCE_GROUPS')
    need(len(sample['sample_native_ids'])==len(set(sample['sample_native_ids']))==a['sample_natives']==18,
         'EXACT_SAMPLE_AXIS')
    targets={f'SHARADAR:{i}' for i in sample['sample_native_ids']}
    frozen_fields={}
    for c in cards:
        spec=units['sources'][c['source_id']]
        need(all(c[k]==spec[k] for k in ('source_version','project_version','output_unit')) and
             c['source_parameters']==spec['parameters'] and spec['components']==['raw_exact'],
             'CANONICAL_WIRE_DRIFT:'+c['source_id'])
    specdesc=Path(a['prepared_read_plan']['path']).parent/'execution_code_manifest.json'
    flow_file=specdesc.parent/'source_specs.json'
    flow_raw=flow_file.read_bytes()
    need(sha(flow_raw)=='119def950644e609f61d2269c412f20b0440b4f7d6becbc29f488aa6637dd76b','C104_FLOW_SPECS')
    flow_specs={x['source_id']:x for x in json.loads(flow_raw)['sources']}
    need(set(flow_specs)=={x['source_id'] for x in cards if x['group']==D},'FLOW_SPECS_AXIS')
    parts=plan['prepared_reads']['parts']
    need(len(parts)==len({p['part_id'] for p in parts})==177,'PHYSICAL_PART_AXIS')
    ranges=sorted(tuple(x['physical_ordinal_range']) for x in parts)
    need(all(a<=b for a,b in ranges) and all(a[1]<b[0] for a,b in pairwise(ranges)),'DISJOINT_ORDINAL_AXIS')
    roles=('keys','report_context','facts','quality')
    need(all(set(t['files'])==set(roles) for t in parts),'EXACT_PART_ROLES')
    pins=[plan['reference_snapshot'],*(t['files'][r] for t in parts for r in roles)]
    need(len(pins)==len({x['path'] for x in pins})==a['prepared_objects']==709 and
         sum(x['bytes'] for x in pins)==a['prepared_once_bytes']==350760923,'EXACT_PREPARED_ONCE_PLAN')
    return a,sample,cards,parts,pins,targets,flow_specs

def module_import(name,path):
    spec=importlib.util.spec_from_file_location(name,path)
    mod=importlib.util.module_from_spec(spec)
    sys.modules[name]=mod
    spec.loader.exec_module(mod)
    return mod

def modules():
    public=[pin(p) for p in PUBLIC_PINS]
    need(all(x['sha256']==PUBLIC_PINS[Path(x['path'])] for x in public),'FROZEN_INDEPENDENT_CODE')
    sys.path[:0]=[str(C102),str(C104),str(C105)]
    try:
        import prepare as P
        import oracle as T
        import flow_oracle as Flow
        import statistics_oracle as Stat
    finally:
        del sys.path[:3]
    repair=module_import('_c109_b107_repair',B107/'repair.py')
    try:
        Mixed,_,_,_=repair.patch()
    finally:
        sys.modules['prepare']=P
        sys.modules['oracle']=T
    return P,T,Flow,Stat,Mixed,public

class AtDate:
    """A vintage catalogue and all reusable views are addressed by native and explicit cutoff."""
    def __init__(self,mods,cards,flow_specs):
        self.P,self.T,self.Flow,self.Stat,self.Mixed,_=mods
        self.Ann=self.Mixed.O
        self.cards=cards
        self.flow_specs=flow_specs
        self.annual_fields=sorted({f for c in cards if c['group']==A for f in
                                   c['effective_numeric_fields']+c['additional_validated_preparation_fields']})
        self.cross_views={}

    def context(self,sid,period,score,records,jkp_ref,osap_ref):
        token=sid,period,score
        if token not in self.cross_views:
            self.cross_views[token]=self.prepare(sid,period,score,records,jkp_ref,osap_ref)
        return self.cross_views[token]

    def prepare(self,sid,period,score,records,jkp_ref,osap_ref):
        y,m=int(period[:4]),int(period[4:])
        last=date(y,m,monthrange(y,m)[1])
        need(jkp_ref.following(last)+timedelta(seconds=1)==score,'EXACT_NEXT_XNAS_SCORE_CLOCK')
        target=self.T.month(last)
        jkp_v,ary_v,mix_v=[],[],[]
        for r in records:
            jkp_v.extend(v for _,v in self.T.bind(r,{sid},jkp_ref))
            mix_v.extend(v for _,v in self.Mixed.bind(r,{sid},osap_ref))
            # B96 deliberately closes only the annual report dimension.
            dims=(r['fact']['dimension'],r['evidence']['source_key_locator']['k1'])
            if 'ARY' in dims:
                ary_v.extend(v for _,v in self.Ann.bind(r,{sid},osap_ref))
        axes,jkp_issue=self.T.catalog(jkp_v,score)
        reports,annual_issue,annual_ordinals=self.Ann.catalog(ary_v,self.annual_fields,score,osap_ref,sid)
        grid=self.Ann.month_grid(reports,target)
        mixed={q:self.Mixed.report_index(mix_v,self.Mixed.NUMERIC,score,osap_ref,sid,q) for q in (True,False)}
        return dict(sid=sid,period=period,score=score,target=target,jkp_axes=axes,jkp_issue=jkp_issue,
              reports=reports,annual_issue=annual_issue,annual_ordinals=annual_ordinals,grid=grid,mixed=mixed,
              jkp_ref=jkp_ref,osap_ref=osap_ref,cache={},windows={},cadence=set(),
              linked_count=len(jkp_v),visible_count=sum(v.clock is not None and v.clock<=score for v in jkp_v),
              later_version_count=sum(v.clock is not None and v.clock>score for v in jkp_v))

    def answer(self,ctx,card):
        T=self.T
        sid,period,score,target=(ctx[k] for k in ('sid','period','score','target'))
        source=card['source_id']
        name=source.rsplit(':',1)[1]
        group=card['group']
        if group==A:
            if ctx['annual_issue']:
                r=dict(state='HELD',reason=ctx['annual_issue'],raw_exact=None,used=[],
                       issue_ordinals=ctx['annual_ordinals'],latest_input_available_at=None)
            else:
                r=self.Ann.evaluate(name,ctx['reports'],ctx['grid'],target,score)
        elif group==B:
            reports,issue,ordinals=ctx['mixed'][name!='ChTax']
            r=self.Mixed.answer(name,reports,card['effective_numeric_fields'],target,sid,score,ctx['osap_ref'],issue,ordinals)
        else:
            r=self.jkp(ctx,card,name)
        approx=group==E and name not in self.Stat.LONG
        return dict(source_id=source,security_id=sid,component_id='raw_exact',period_id=period,
                    source_version=card['source_version'],project_version=card['project_version'],
                    parameters=card['source_parameters'],unit_basis=card['output_unit'],origin='REAL',
                    signal_available_at=score.isoformat(),actual_available_at=None,actual_published_at=None,
                    raw_kind='decimal100_reference' if approx else 'rational_exact',producer_wire_kind='rational_exact',
                    comparison='abs1e-12_plus_rel1e-12' if approx else 'exact_fraction',**r)

    def jkp(self,ctx,card,name):
        T=self.T
        sid,target,score,ref,cache,windows,cadence=(ctx[k] for k in
                               ('sid','target','score','jkp_ref','cache','windows','cadence'))
        if ctx['jkp_issue']:
            return dict(state='HELD',reason=ctx['jkp_issue'],raw_exact=None,used=[],latest_input_available_at=None)
        def branch(dim,axis):
            if card['group']==C:
                return T.evaluate_branch(name,dim,axis,target,score,ref,sid,cache)
            if card['group']==D:
                return self.Flow.eval_branch(name,self.flow_specs[card['source_id']],dim,axis,target,score,ref,
                                             sid,cache,windows,cadence)
            return self.Stat.branch(name,dim,axis,target,score,ref,sid,cache,windows)
        both={dim:branch(dim,axis) for dim,axis in ctx['jkp_axes'].items()}
        r,required,why=T.merge(both['ARY'],both['ARQ'])
        raw,state,reason=(r[k] for k in ('raw','state','reason'))
        used=[leaf for dim in required for leaf in both[dim]['used']]
        if state=='SOURCE_NULL' and (not used or reason in ('NO_ACTIVE_DECLARED_REPORT','SOURCE_NO_ACTIVE_AUTHOR_MODEL_REPORT')):
            state,reason='HELD','NATIVE_REPORT_CATALOG_COVERAGE_NOT_PROVED:'+reason
        return dict(raw_exact=str(raw) if raw is not None else None,state=state,reason=reason,used=used,
               latest_input_available_at=T.iso(max(T.clocks(used),default=None)),branch_details=both,
               merge_reason=why,required_branches=required)

def stage(auth,parts,pins,targets,P):
    path=H/'actual_prepared'
    path.mkdir()
    print(f'C109_INPUT_START pid={os.getpid()} parts=177 objects=709',flush=True)
    counts=Counter()
    rows=path/'sample_rows.ndjson.gz'
    refs=path/'sample_reference.json'
    ledger=path/'prepared_read_ledger.ndjson'
    with ledger.open('x',encoding='utf8') as log:
        reader=P.Reader(pins,auth['prepared_once_bytes'],log)
        data=json.loads(gzip.decompress(reader.read(pins[0],'reference_snapshot')))
        need(data['origin']=='REFERENCE_SNAPSHOT_ONLY' and data['report_catalog_complete'] is False,'REFERENCE_SCOPE')
        notices=[e for e in data['notices']['selected'] if e['snapshot_notice_native_id'] in targets]
        write(refs,dict(calendar=data['calendar'],notices=notices))
        del data
        with gzip.open(rows,'xt',encoding='utf8',compresslevel=4) as out:
            for i,part in enumerate(parts,1):
                for f,q,e in P.extract_part(reader,part,P.ALL_MONEY,targets):
                    counts[e['selection_state']]+=1
                    out.write(json.dumps(dict(fact=f,quality=q,evidence=e),ensure_ascii=False,default=str,
                                         separators=(',',':'))+'\n')
                need(P.rss()<=auth['caps']['rss_bytes'] and rows.stat().st_size<auth['caps']['output_bytes']//2,
                     'INPUT_RESOURCE_CAP')
                if i%50==0:
                    print(f'C109_INPUT_PROGRESS parts={i}/177 rows={sum(counts.values())}',flush=True)
        need(reader.opened==set(reader.pins) and reader.total==auth['prepared_once_bytes'],'INPUT_COMPLETE_ONCE')
    write(path/'INPUT_CHECKPOINT.json',dict(status='C109_18_NATIVE_30_FIELD_REUSABLE_OWNED_INPUT',origin='REAL',
           sample_rows=pin(rows),reference=pin(refs),ledger=pin(ledger),selected_states=counts,
           selected_rows=sum(counts.values()),numeric_fields=P.ALL_MONEY,selected_notices=len(notices),
           prepared_objects=len(reader.opened),prepared_bytes=reader.total,
           cumulative_arrow_bytes=reader.decode_bytes,formula_calls=0,source_open_count=0,
           production_answer_open_count=0,peak_rss=P.rss(),pid=os.getpid()))
    print(f'C109_INPUT_COMPLETE pid={os.getpid()} rows={sum(counts.values())} bytes={reader.total}',flush=True)

def calculate(auth,cards,targets,mods,flow_specs):
    P,T,_,_,Mixed,_=mods
    cp=json.loads((H/'actual_prepared/INPUT_CHECKPOINT.json').read_bytes())
    exact=json.loads(pinned(cp['reference']))
    jkp,osap=T.Reference(exact),Mixed.O.Reference(exact)
    score=T.instant(auth['decision_at'])
    seen=set()
    records=defaultdict(list)
    with gzip.GzipFile(fileobj=io.BytesIO(pinned(cp['sample_rows']))) as data:
        for line in data:
            r=json.loads(line)
            f,q,e=(r[k] for k in ('fact','quality','evidence'))
            ordinal=f[P.ORD]
            need(ordinal==q[P.ORD]==e[P.ORD] and ordinal not in seen,'OWNED_SAMPLE_ALIGNMENT')
            seen.add(ordinal)
            identity=e['decoded_native_id']
            claims={c['requested_native_id'] for c in e['candidate_native_states']}
            for sid in targets & (claims|{identity}):
                records[sid].append(r)
    need(len(seen)==cp['selected_rows'],'OWNED_SAMPLE_COUNT')
    oracle=AtDate(mods,cards,flow_specs)
    output=H/'expected_rows.ndjson.gz'
    partial=H/'expected_rows.partial.ndjson.gz'
    need(not output.exists() and not partial.exists(),'NO_AUTOMATIC_REPUBLISH')
    keys=set()
    states,visibility=Counter(),{}
    per_source=defaultdict(Counter)
    print(f'C109_EXPECT_START pid={os.getpid()} keys=2916',flush=True)
    with gzip.open(partial,'xt',encoding='utf8',compresslevel=4) as out:
        for sid in sorted(targets):
            context=oracle.context(sid,auth['period'],score,records[sid],jkp,osap)
            visibility[sid]={k:context[k] for k in ('linked_count','visible_count','later_version_count')}
            for card in cards:
                row=oracle.answer(context,card)
                row_key=tuple(row[k] for k in ('security_id','source_id','period_id','component_id'))
                need(row_key not in keys,'EXPECTED_KEY_DUPLICATE')
                keys.add(row_key)
                states[row['state']]+=1
                per_source[row['source_id']][row['state']]+=1
                out.write(json.dumps(row,ensure_ascii=False,default=str,separators=(',',':'))+'\n')
            oracle.cross_views.clear()
    expected={(sid,c['source_id'],auth['period'],'raw_exact') for sid in targets for c in cards}
    need(keys==expected and len(keys)==2916 and len(per_source)==162,'201001_OUTPUT_SCOPE')
    partial.rename(output)
    used=sum(p.stat().st_size for p in H.rglob('*') if p.is_file())
    need(used<auth['caps']['output_bytes'] and P.rss()<auth['caps']['rss_bytes'],'EXPECTED_RESOURCE_CAP')
    write(H/'EXPECTED_READY.json',dict(status='C109_FIXED_201001_INDEPENDENT_EXPECTATIONS_READY',
          expected_rows=pin(output),input_checkpoint=pin(H/'actual_prepared/INPUT_CHECKPOINT.json'),
          keys=2916,source_count=162,native_count=18,period=auth['period'],decision_at=score.isoformat(),
          expected_key_sha256=sha(json.dumps(sorted(keys),separators=(',',':')).encode()),
          states=states,source_states=per_source,asof_candidate_counts=visibility,
          source709_reopens_after_input_stage=0,original_table_opens=0,production_result_opens=0,
          peak_rss=P.rss(),pid=os.getpid(),effects=False))
    print(f'C109_EXPECT_COMPLETE pid={os.getpid()} keys=2916 states={dict(states)}',flush=True)

def main():
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    auth,sample,cards,parts,pins,targets,flow_specs=scope()
    mods=modules()
    ready=json.loads((H/'CODE_READY.json').read_bytes())
    need(ready['authority_sha256']==AUTH_SHA and ready['pins']==pins and ready['public_upstream']==mods[-1] and
         all(pin(Path(x['path']))==x for x in ready['code']),'ACTUAL_PRERUN_FROZEN_BINDINGS')
    need(shutil.disk_usage(H).free>=auth['caps']['disk_reserve_bytes']+auth['caps']['output_bytes'],'SPACE_RESERVE')
    if sys.argv[1:] == ['--stage']:
        stage(auth,parts,pins,targets,mods[0])
    elif sys.argv[1:] == ['--calculate']:
        calculate(auth,cards,targets,mods,flow_specs)
    else:
        raise ValueError('EXPECTED_ONE_EXPLICIT_PHASE')

if __name__=='__main__':
    main()
