"""Two explicitly authorized source opens for the A68 shared input materialization."""
import ast
from collections import Counter
from contextlib import ExitStack
import csv
from datetime import date,datetime
import gzip
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import re
import shutil
import sys
import time
import traceback
from types import ModuleType
from uuid import uuid4
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq

from projection_domain import COLUMNS, OVERLAY_COLUMNS, PRICES, SCHEMA, check_overlay, exact_hash, fixture, normalize, select, validate_schema

H=Path(__file__).resolve().parent
P=H.parent
BOARD=P.parents[1]
CTL=BOARD/'中控/新中控接手_2026-12-01'
A65=P/'A_B53首批61独立验收_v65'
A66=P/'A_正式月度61网格与列式原型_v66'
A67=P/'A_正式月度61精确预热物理计划_v67'
B52=P/'B_正式供给采用与参考准备_v52'
G2=P.parent/'阶段5顺序数据验收/G2_既有行情注册适配_v1'
A66_SHA='ea8acad0e6ca15c2c8b1875cc475408ab9f04a1b45f2241a1be70dae57d05b28'
A65_SHA='460282074b0d98946c5967f870273f2ed86a6237a85a55a612c7c58604af0331'
A67_SHA='96323369a13623775e2987fdd5d26268bbbdbd98a1c463ee12554e072c2dcf92'
B52_SHA='ecfedd50a13b245d738bc8b5cfd0b5239a1ce94bca25f8660c7ef3ec57b9b5cc'
RECEIPT_SHA='f1908f5de434598767af3f60ebd9c3fe54194a1d86eb8b7682f71081dea9c148'
DESC_SHA='4672ac12721d4ec08c5e04e5870fd3b1472fb27685adbbcd0c389ed114257674'
LEGACY_SHA='af4afce82773ddd106e4a821c215342ef8d65b713de5b70cad4bf2d69920c633'
MIB=2**20
LIMITS=dict(typed=25098325,overlay=57058,footer=2*MIB,reference=301548,control=64*MIB,
            decoded_plus_prepared_arrow=128*MIB,rss=1024*MIB,output=128*MIB,min_free=8*1024*MIB,threads=2)
MODEL='MONTH61_FORMAL_CONDITIONAL_NY_QUAL_MODEL_CLOSE_PLUS_ONE_V1_PROPOSAL'
ROLE='REAL_SHARED_INPUT_ONLY_NO_FORMULAS'
OUTPUT=H/'materialized_v1'


def bootstrap():
    p=A66/'delivery_manifest.json'; data=p.read_bytes()
    assert sha256(data).hexdigest()==A66_SHA
    m=json.loads(data)
    pin=next(x for x in m['files'] if x['relative_path']=='local_io.py')
    source=A66/'local_io.py'; b=source.read_bytes()
    assert len(b)==pin['bytes'] and sha256(b).hexdigest()==pin['sha256']
    c=ModuleType('_a68_bounded_local_io');c.__file__=str(source)
    exec(compile(b,str(source),'exec'),vars(c))
    c.HERE=H
    return c,[dict(c.ref(p,data),role='control',opens=1),dict(c.ref(source,b),role='control',opens=1)]


def members(manifest):
    table=manifest.get('files',manifest.get('members'))
    return {r['relative_path']:r for r in table}


def save_json(path,value):
    payload=(json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)+'\n').encode()
    write_bytes(path,payload)


def write_bytes(path,payload):
    with path.open('xb') as f:
        f.write(payload)
        f.flush()
        os.fsync(f.fileno())


def fsync_dir(p):
    fd=os.open(str(p),os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def projection_scope(inp):
    p=CTL/'A67精确读集与研究时钟中控限定验收_v1.json'
    a=inp.load(p,RECEIPT_SHA)
    assert a['base_absence_proof_adopted_for_two_overlay_ids'] and a['clock_profile_adopted']==MODEL
    assert a['calibration_keys']==16287 and not a['numerical_calibration_accepted']
    m=members(inp.load(A67/'delivery_manifest.json',A67_SHA))
    v=lambda n:inp.load(A67/n,m[n])
    scope=v('calibration_scope_and_execution.json')
    clock=v('qualification_scoring_clock_profile.json')
    all_quote=v('exact_quote_readset.json')
    overlay=v('overlay_deferred_input_scope.json')
    reduced=v('overlay_calibration_read_reduction_candidate.json')
    assert reduced['optional_dense_bucket_and_overlay_only_byte_envelope']==25456931
    calib=scope['expected_input_readset']['typed_bucket']
    typed=next(x for x in all_quote['physical_parts'] if x['source']['bucket']==8)
    assert tuple(calib['columns'])==tuple(all_quote['logical_columns'])==COLUMNS
    assert typed['source']['path']==calib['path'] and calib['physical_group_indexes']==list(range(13))
    assert typed['source_identity']['footer_span']==calib['footer_source_pin']
    assert typed['total_compressed_bytes']==calib['projected_compressed_bytes']==LIMITS['typed']
    assert overlay['bindings']['overlay_identity']['bytes']==LIMITS['overlay']
    assert scope['expected_counts']['total']==16287 and len(scope['overlay_endpoints'])==38
    descriptor=inp.load(G2/'source_descriptor.json',DESC_SHA)
    assert descriptor['source']==all_quote['source']
    sources=scope['expected_counts']['source_ids']
    profiles={p['period_id']:p for p in clock['periods']}
    bounds={}
    defs=[]
    keys=[]
    for r in [*scope['dense_endpoints'],*scope['overlay_endpoints']]:
        p=profiles[r['period_id']]
        assert r['scoring_model_clock']==p['proposed_minimum_score_clock']==p['original_qualification_model_clock']
        assert r['data_input_endpoint']==p['observation_endpoint']
        d=date.fromisoformat(r['data_input_endpoint'])
        for n in r['native_ids']:
            bounds[n]=max(d,bounds.get(n,d))
            defs.append(dict(native_security_id=n,period_id=r['period_id'],score_at=r['scoring_model_clock'],
                qualification_model_clock=p['original_qualification_model_clock'],observation_end=r['data_input_endpoint'],
                actual_published_at=None,origin='TYPED_BUCKET8' if n%64==8 else 'B5_ORDINARY_OVERLAY',raw_keys=len(sources)))
            keys.extend((r['period_id'],n,s,'raw') for s in sources)
    assert sha256(json.dumps(sorted(keys),ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()).hexdigest()==scope['expected_key_sha256']
    assert len(set(keys))==16287 and len(defs)==267==len({(r['native_security_id'],r['period_id']) for r in defs})
    assert sorted(n for n in bounds if n%64==8)==calib['target_ids']
    assert sorted(n for n in bounds if n%64!=8)==[641563,641950]
    return scope,typed,overlay,descriptor,sources,sorted(defs,key=lambda x:(x['native_security_id'],x['period_id'])),bounds


def reader_and_reference_parsers(inp,descriptor):
    path=G2/'legacy_stocks.py'
    b=inp.read(path,LEGACY_SHA)
    g=ModuleType('_A68_g2_pure_functions'); g.__file__=str(path)
    exec(compile(b,str(path),'exec'),vars(g))
    reader=object.__new__(g.LegacyStocks)
    reader.spec=descriptor
    archive=members(inp.load(A65/'delivery_manifest.json',A65_SHA))
    name=A65/'prepare_expected.py'
    text=inp.read(name,archive['prepare_expected.py'])
    tree=ast.parse(text,filename=str(name))
    todo=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in ('parse_ff','parse_calendar')]
    assert len(todo)==2
    env=dict(zipfile=zipfile,io=io,re=re,gzip=gzip,csv=csv,
             stamp=datetime.fromisoformat,month=lambda x:int(x[:4])*12+int(x[5:7])-1)
    exec(compile(ast.Module(body=todo,type_ignores=[]),str(name),'exec'),env)
    return reader,env


def references(inp,env,scope,defs,output):
    m=members(inp.load(B52/'delivery_manifest.json',B52_SHA))
    b={}
    out=[]
    root=output/'public_reference'
    root.mkdir()
    for p in scope['expected_input_readset']['public_roles']:
        name=Path(p['path']).name
        role=('calendar' if name.endswith('.gz') else 'ff3_daily_bool' if '_daily_' in name else 'ff_monthly_rf')
        f='public_reference_buffers/'+name
        assert all(m[f][k]==p[k] for k in ('bytes','sha256'))
        raw=inp.read(B52/f,m[f],role='reference')
        write_bytes(root/name,raw)
        b[role]=raw
        out.append(dict(path=str(root/name),relative_path='public_reference/'+name,bytes=len(raw),sha256=sha256(raw).hexdigest(),
                        purpose=role,source_inputs_open_count=1))
    assert inp.counts['reference']==LIMITS['reference'] and len(out)==3
    calendar,days=env['parse_calendar'](b['calendar'],'1997-12-31','2025-12-31')
    ff=env['parse_ff'](b['ff3_daily_bool'],'daily')
    rf=env['parse_ff'](b['ff_monthly_rf'],'monthly')
    month=lambda d:int(d[:4])*12+int(d[5:7])-1
    close,ready,ends,month_ready=calendar
    proof={}
    for r in defs:
        p=r['period_id']
        if p in proof:
            continue
        target=month(r['observation_end'])
        assert ends[target]==r['observation_end']
        assert (datetime.fromisoformat(r['score_at'])-ready[r['observation_end']]).total_seconds()==1
        indexes=[i for i,d in enumerate(days) if target-11<=month(d)<=target]
        dependencies=sorted({days[i] for i in indexes}|{days[i-1] for i in indexes if i})
        refs=sorted({days[i][:7].replace('-','') for i in indexes})
        proof[p]=dict(required_window_calendar_month_max=12,calendar_sessions_price_window=len(indexes),
               ff3_with_prior_endpoint_dates=len(dependencies),
               ff3_missing_dates=[d for d in dependencies if d.replace('-','') not in ff],
               ff3_known_false=sum(not ff[d.replace('-','')][2] for d in dependencies if d.replace('-','') in ff),
               rf_required_months=len(refs),rf_missing_months=[n for n in refs if n not in rf or rf[n][2] is None],
               modeled_latest_completed_month_reference_at=month_ready[target].isoformat())
    fsync_dir(root)
    return out,calendar,proof


def range_layout(c,meta,columns,groups,footer):
    schema=meta.schema.to_arrow_schema()
    out=[]
    for i in groups:
        g=meta.row_group(i)
        spans=[]
        for name in columns:
            a,b,_=c.chunk(g,name,schema.get_field_index(name),footer)
            spans.append(dict(column=name,offset=a,end_exclusive=b,compressed_bytes=b-a))
        assert sum(b-a for a,b in c.merge([ (r['offset'],r['end_exclusive']) for r in spans ]))==sum(r['compressed_bytes'] for r in spans)
        out.append(dict(group=i,source_rows=g.num_rows,columns=spans,compressed_bytes=sum(x['compressed_bytes'] for x in spans)))
    return out


def preflight_source(c,stack,scope,spec,ledger,output):
    path=Path(spec['path'])
    key=spec['name']
    identity=c.identity(path)
    assert identity==tuple(spec['identity']) and path.resolve()==path
    stream=stack.enter_context(path.open('rb',buffering=0))
    opened=os.fstat(stream.fileno())
    assert (opened.st_dev,opened.st_ino,opened.st_size,opened.st_mtime_ns)==identity
    note=dict(name=key,path=str(path),opens=1,before=list(identity),events=[],groups=[],footer_bytes=0,body_bytes=0)
    ledger.append(note)
    class Metered(c.RangeFile):
        def read(self,n=-1):
            at=self.tell()
            block=super().read(n)
            item=dict(phase=self.phase,offset=at,bytes=len(block),sha256=sha256(block).hexdigest())
            note['events'].append(item)
            note['footer_bytes' if self.phase=='footer' else 'body_bytes']+=len(block)
            return block
    remaining=LIMITS['footer']-sum(r['footer_bytes'] for r in ledger)
    meter=Metered(stream,identity[2],remaining,LIMITS[key])
    md,footer=c.parquet_footer(meter)
    assert len(note['events'])==3 and note['body_bytes']==0
    overlay=(key=='overlay')
    schema=validate_schema(md.schema.to_arrow_schema(),overlay)
    columns=OVERLAY_COLUMNS if overlay else COLUMNS
    assert md.num_rows==spec['rows'] and md.num_row_groups==spec['groups']
    exact=range_layout(c,md,columns,range(md.num_row_groups),footer)
    if not overlay:
        pin=spec['footer']
        assert {k:note['events'][-1][k] for k in ('bytes','sha256')}=={k:pin[k] for k in ('bytes','sha256')}
        assert note['events'][-1]['offset']==pin['start']
        frozen=spec['exact_groups']
        for order,prev in zip(exact,frozen,strict=True):
            assert order['group']==prev['row_group'] and order['source_rows']==prev['rows']
            assert order['columns']==[{k:p[k] for k in ('column','offset','end_exclusive','compressed_bytes')}
                                      for p in prev['chunks']]
    cap=sum(x['compressed_bytes'] for x in exact)
    assert (cap<=LIMITS['overlay'] if overlay else cap==LIMITS['typed'])
    meter.caps['body']=cap
    save_json(output/('prebody_'+key+'.json'),dict(source=spec['path'],version=scope['status'],
        identical_source_stat=list(identity),footer_start=footer,footer_reads=note['events'],
        source_schema=schema,groups=exact,body_bytes_before_proof=0,projected_compressed_cap=cap,
        original_frozen_sha_reused=spec.get('sha256'),metadata_required_not_body_sha=True))
    return md,meter,note,exact


def process_sources(c,source_data,specs,reader,desc,bounds,overlay_map,calendar,output,counts):
    root=output/'committed_parts'
    root.mkdir()
    all_keys=set()
    input_ordinals=set()
    input_parts=[]
    obs_by_id=Counter()
    clock_map=calendar[1]
    for key,(md,meter,note,plan) in source_data.items():
        overlay=(key=='overlay')
        cols=OVERLAY_COLUMNS if overlay else COLUMNS
        part_bounds={n:d for n,d in bounds.items() if ((n in overlay_map)==overlay)}
        stream=pq.ParquetFile(pa.PythonFile(meter,mode='r'),metadata=md,pre_buffer=False)
        carrier_start=0
        for r in plan:
            rg=r['group']
            assert len(note['groups'])==rg
            meter.enable_body([(a['offset'],a['end_exclusive']) for a in r['columns']])
            start_body=note['body_bytes']; start_events=len(note['events'])
            raw=stream.read_row_group(rg,columns=list(cols),use_threads=False)
            assert raw.num_rows==r['source_rows'] and note['body_bytes']-start_body==r['compressed_bytes']
            assert raw.column_names==list(cols)
            counts['decoded_rows']+=len(raw)
            counts['decoded_arrow_bytes']+=raw.nbytes
            if overlay:
                check_overlay(raw,overlay_map,desc['source']['source_snapshot_id'])
            filtered, offsets=select(raw,part_bounds)
            source_rows=len(raw);raw_bytes=raw.nbytes
            del raw
            ready,fact_digest=normalize(filtered,offsets,reader,desc['source'],rg,carrier_start,overlay_map if overlay else None)
            del filtered
            counts['prepared_arrow_bytes']+=ready.nbytes
            assert counts['decoded_arrow_bytes']+counts['prepared_arrow_bytes']<=LIMITS['decoded_plus_prepared_arrow']
            assert c.rss()<=LIMITS['rss'] and shutil.disk_usage(output).free>=LIMITS['min_free']
            for n,d,original,at in zip(ready['native_security_id'].to_pylist(),ready['date'].to_pylist(),
                   ready['source_row_id'].to_pylist(),ready['assumed_available_at'].to_pylist(),strict=True):
                k=(n,d)
                assert k not in all_keys and original not in input_ordinals and d<=bounds[n]
                assert (n in overlay_map)==overlay
                all_keys.add(k);input_ordinals.add(original);obs_by_id[n]+=1
                if at is None:
                    counts['assumed_clock_null_rows']+=1
                elif d.isoformat() in clock_map:
                    assert at>=clock_map[d.isoformat()]
                    counts['assumed_clock_calendar_match']+=int(at==clock_map[d.isoformat()])
                else:
                    counts['calendar_non_session_observed']+=1
            received=dict(source=key,group=rg,source_group_rows=source_rows,selected_rows=len(ready),
                          row_group_value_decodes=1,decoded_arrow_bytes=raw_bytes,prepared_arrow_bytes=ready.nbytes,
                          initial_carrier_rg_ordinal=carrier_start,body_bytes_actual=note['body_bytes']-start_body,
                          data_read_events=note['events'][start_events:],price_values_exact_sha256=fact_digest)
            name=f'{key}_{rg:02d}'
            dest=root/(name+'.parquet')
            temp=root/(name+'.parquet.pending')
            writer=dict(compression='zstd',compression_level=5,use_dictionary=['ticker','source_namespace_id','carrier_row_group'])
            with temp.open('xb') as f:
                pq.write_table(ready,f,**writer)
                f.flush()
                os.fsync(f.fileno())
            logical_sha=exact_hash(ready)
            os.replace(temp,dest)
            fsync_dir(root)
            fp=c.ref(dest)
            received.update(payload=dict(fp,relative_path='committed_parts/'+dest.name),logical_row_and_value_sha256=logical_sha)
            save_json(root/(name+'.commit.json'),received)
            fsync_dir(root)
            note['groups'].append(received)
            input_parts.append(received)
            counts['prepared_rows']+=len(ready)
            counts['output_part_bytes']+=fp['bytes']
            carrier_start+=source_rows
            print(json.dumps(dict(stage='A68_SOURCE_GROUP_COMMITTED',pid=os.getpid(),source=key,group=rg,
                      projected_rows=len(ready),compressed_bytes=received['body_bytes_actual'])),flush=True)
            del ready
        stream.close()
        note['after']=list(c.identity(Path(specs[key]['path'])))
        assert note['before']==note['after'] and note['body_bytes']==meter.caps['body']
        assert carrier_start==md.num_rows
    assert len(all_keys)==len(input_ordinals)==counts['prepared_rows']
    assert set(obs_by_id)<=set(bounds)
    return input_parts,obs_by_id


def source_specs(typed,overlay):
    pin=overlay['bindings']['overlay_identity']
    return dict(typed=dict(
        name='typed',path=typed['source']['path'],identity=typed['source_identity']['before_after_stat'],
        rows=typed['source']['rows'],groups=typed['source']['row_groups'],
        footer=typed['source_identity']['footer_span'],exact_groups=typed['row_groups']),
        overlay=dict(name='overlay',path=pin['path'],identity=pin['stat'],sha256=pin['sha256'],
                     rows=overlay['accepted_rows'],groups=1))


def domain_contract(desc,overlay_map,specs):
    units=desc['units']
    return dict(
        role=ROLE,source_file=desc['source'],source_row_id='physical ordinal in the original fixed-snapshot stocks Parquet',
        original_row_group_and_offset='G2.locate using the accepted original source prefix',
        carrier_namespace={
            '1':dict(path=specs['typed']['path'],identity='fixed snapshot direct native class, no historical per-bar ordinary certificate'),
            '2':dict(path=specs['overlay']['path'],identity='B5 direct same native FIGI/CUSIP, only after explicit separation',
                     frozen_sha256=specs['overlay']['sha256'],mappings=overlay_map)},
        date_only='date32; timezone-less timestamp only accepted if a midnight round-trip recovers the original',
        pricing={**{f:units['open/high/low/close'] for f in ('high','low','close')},
                 **{f:units[f] for f in ('closeadj','closeunadj','volume')}},
        price_mapping='identity float64 bytes with null bitmap, no price recomputation or adjustment multipliers',
        field_quality='G2 purpose_field_quality is applied per field to original uint16 mask, separate from finite/positive check',
        domain='price >0, volume >=0; retain invalid and null original values and no inferred trade',
        published_at=None,available_at=None,
        assumed_available_at=units['availability'],qualification_score_model=MODEL,
        qualification_and_prices_separate=True,not_historical_strict_pit=True,
        mapping_does_not_claim_contemporaneous_ticker=True,pre_separation_unassigned_rows_excluded=55,
        raw_stage6_analysis_or_formula_runs=0)


def range_reader_fixture(c):
    # Arrow must perform only the exact projected chunk reads across disjoint columns.
    payload=pa.BufferOutputStream()
    t=pa.table({'first':[1,2,3,4],'must_not_open':['s','u','v','w'],'third':[3.0,None,0.0,2.0]})
    pq.write_table(t,payload,row_group_size=2)
    block=payload.getvalue()
    f=c.RangeFile(io.BytesIO(block.to_pybytes()),len(block),4096,4096)
    md,footer=c.parquet_footer(f)
    p=range_layout(c,md,('third','first'),range(2),footer)
    pf=pq.ParquetFile(pa.PythonFile(f,mode='r'),metadata=md,pre_buffer=False)
    for group in p:
        before=f.counts['body']
        allowed=[(chunk['offset'],chunk['end_exclusive']) for chunk in group['columns']]
        f.enable_body(allowed)
        assert pf.read_row_group(group['group'],columns=['third','first'],use_threads=False).equals(
            t.select(['third','first']).slice(group['group']*2,2))
        assert f.counts['body']-before==group['compressed_bytes']
        f.seek(md.row_group(group['group']).column(1).dictionary_page_offset)
        try:
            f.read(1)
        except ValueError as e:
            assert 'OUTSIDE_COLUMN_CHUNKS' in str(e)
        else:
            raise ValueError('UNSELECTED_COLUMN_RANGE_ADMITTED')
    pf.close()
    return dict(footer_and_exact_projected_chunks=True,denied_out_of_scope_reads=2,real_source_opens=0)


def main(mode):
    pa.set_cpu_count(LIMITS['threads'])
    pa.set_io_thread_count(LIMITS['threads'])
    t=time.monotonic()
    c,bootstrap_ledger=bootstrap()
    inp=c.Inputs(dict(control=LIMITS['control']-sum(x['bytes'] for x in bootstrap_ledger),reference=LIMITS['reference']))
    scope,typed,overlay,desc,sources,defs,bounds=projection_scope(inp)
    reader,env=reader_and_reference_parsers(inp,desc)
    test={**fixture(reader),**range_reader_fixture(c)}
    specs=source_specs(typed,overlay)
    overlay_map={r['permaticker']:r for r in overlay['historical_separation_mapping']}
    assert set(overlay_map)=={641563,641950}
    assert all(Path(v['path']).resolve()==Path(v['path']) for v in specs.values())
    print(json.dumps(dict(stage='A68_PUBLIC_FIXTURE_PASS',pid=os.getpid(),fixture=test,
                          keys=len(defs)*len(sources),native_ids=len(bounds))),flush=True)
    if mode=='--synthetic-only':
        fsync_dir(H)
        return
    assert mode=='--materialize-once'
    disk_before=shutil.disk_usage(H).free
    assert disk_before>=LIMITS['min_free']+LIMITS['output'] and c.rss()<=LIMITS['rss']
    OUTPUT.mkdir()
    run_id='A68_'+uuid4().hex
    print(json.dumps(dict(stage='A68_START',pid=os.getpid(),run_id=run_id)),flush=True)
    save_json(OUTPUT/'started.json',dict(run_id=run_id,pid=os.getpid(),command=[sys.executable,*sys.argv],
        cwd=os.getcwd(),role=ROLE,limits=LIMITS,free_bytes_before=disk_before,synthetic_fixture=test,
        python=sys.version,pyarrow=pa.__version__))
    fsync_dir(OUTPUT)
    ledger=[]
    counts=Counter()
    phase='scope_materialization'
    try:
        save_json(OUTPUT/'targets.json',dict(run_id=run_id,contract=MODEL,expected_key_sha256=scope['expected_key_sha256'],
                  expected_keys=16287,total_targets=len(defs),source_ids=sources,targets=defs,
                  max_observation_end_by_native={n:d.isoformat() for n,d in bounds.items()}))
        save_json(OUTPUT/'conversion_contract.json',domain_contract(desc,overlay_map,specs))
        with ExitStack() as stack:
            phase='both_quote_footer_proofs'
            source_data={name:preflight_source(c,stack,scope,spec,ledger,OUTPUT) for name,spec in specs.items()}
            phase='pinned_public_references'
            refs,calendar,proof=references(inp,env,scope,defs,OUTPUT)
            save_json(OUTPUT/'public_reference_coverage.json',proof)
            phase='exact_quote_source_pages'
            parts,obs=process_sources(c,source_data,specs,reader,desc,bounds,overlay_map,calendar,OUTPUT,counts)
        phase='manifest'
        reference_bytes=inp.counts['reference']
        assert sum(r['body_bytes'] for r in ledger)==LIMITS['typed']+sum(
            r['body_bytes'] for r in ledger if r['name']=='overlay')
        assert sum(r['footer_bytes'] for r in ledger)<=LIMITS['footer']
        assert len(parts)==14 and reference_bytes==LIMITS['reference'] and c.rss()<=LIMITS['rss']
        assert counts['output_part_bytes']<LIMITS['output']
        pins=[c.ref(OUTPUT/n) for n in ('targets.json','conversion_contract.json','public_reference_coverage.json',
                                       'prebody_typed.json','prebody_overlay.json')]
        save_json(OUTPUT/'source_io.json',dict(run_id=run_id,sources=ledger,controls=bootstrap_ledger+inp.reads,
            counts=dict(inp.counts,control=inp.counts['control']+sum(x['bytes'] for x in bootstrap_ledger)),
            scope_excluded=['buckets_27_30','quarantine','unresolved_preseparation','old_A60_audit_cache',
                                  'original_ZIP_and_string_Parquet','legacy_reader_constructor']))
        pins.append(c.ref(OUTPUT/'source_io.json'))
        save_json(OUTPUT/'prepared_manifest.json',dict(run_id=run_id,role=ROLE,pid=os.getpid(),
              status='PROJECTED_PENDING_LOCAL_READBACK',expected_targets=len(defs),expected_raw_key_slots=16287,
              source_ids=sources,output_parts=parts,public_references=refs,control_pins=pins,
              prepared_counts=dict(counts),obs_by_id=dict(obs),no_observations_natives=sorted(set(bounds)-set(obs)),
              counts_by_namespace={r['name']:dict(rows=sum(p['selected_rows'] for p in r['groups']),
                   groups=len(r['groups']),footer_bytes=r['footer_bytes'],body_bytes=r['body_bytes']) for r in ledger},
              typed_exact_projected_bytes=LIMITS['typed'],original_quotes_sha_recomputed=False,
              memory_peak_bytes=c.rss(),free_bytes_before=disk_before,free_bytes_after=shutil.disk_usage(H).free,
              elapsed_seconds=time.monotonic()-t,actual_published_available_null=True,formula_runs=0))
        fsync_dir(OUTPUT)
        print(json.dumps(dict(stage='A68_SOURCE_COMMIT_COMPLETE_AWAIT_READBACK',pid=os.getpid(),run_id=run_id,
                   parts=len(parts),rows=counts['prepared_rows'],typed_body=ledger[0]['body_bytes'],
                   overlay_body=ledger[1]['body_bytes'],memory_peak_bytes=c.rss())),flush=True)
    except BaseException:
        save_json(OUTPUT/'failed.json',dict(phase=phase,pid=os.getpid(),run_id=run_id,sources=ledger,
           counts=dict(counts),controls=bootstrap_ledger+inp.reads,traceback=traceback.format_exc(),
           complete=False,elapsed_seconds=time.monotonic()-t,memory_peak_bytes=c.rss()))
        fsync_dir(OUTPUT)
        raise


if __name__=='__main__':
    if len(sys.argv)!=2 or sys.argv[1] not in ('--synthetic-only','--materialize-once'):
        raise SystemExit('choose --synthetic-only or --materialize-once')
    main(sys.argv[1])
