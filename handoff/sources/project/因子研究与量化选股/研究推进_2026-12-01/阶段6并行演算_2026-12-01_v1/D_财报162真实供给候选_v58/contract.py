"""D58 controlled metadata-only contract generation. No financial column reads."""
import hashlib
import json
import os
from pathlib import Path
import resource
import struct

import pyarrow as pa
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
B=H.parent
D57=B/'D_财报四锚点事实质量物化_v57'
D55=B/'D_财报四锚点真实键恢复_v55'
D52=B/'D_财报四锚点供给读集_v52'
D49=B/'D_财报162跨日期人工输入适配_v49'
D51=B/'D_财报非依赖通知解除修复_v51'
UNITS=B/'B_财报162输出单位边界_v43/unit_mapping.json'
CONTROL=[]
RANGES=[]
CAP=32<<20
def sha(b):return hashlib.sha256(b).hexdigest()
def dump(path,data):
    (H/path).write_text(json.dumps(data,ensure_ascii=False,indent=2)+'\n')
def counted(path,ref=None):
    n=path.stat().st_size
    assert sum(x['bytes'] for x in CONTROL)+n<=CAP
    raw=path.read_bytes()
    tag=sha(raw)
    assert len(raw)==n
    if ref is not None:
        assert n==ref['bytes'] and tag==ref['sha256'],path
    CONTROL.append(dict(path=str(path),bytes=n,sha256=tag))
    return raw
def manifest(root,expected):
    raw=counted(root/'delivery_manifest.json')
    assert sha(raw)==expected
    return {str((root/row['path']).resolve()):row for row in json.loads(raw)['files']}
def local(path,manifest):
    return json.loads(counted(path,manifest[str(path)]))
def footer(path,pin):
    n=path.stat().st_size
    assert n==pin['bytes']
    with path.open('rb',buffering=0) as f:
        tail=f.seek(-8,2)
        x=f.read(8)
        body,magic=struct.unpack('<I4s',x)
        assert magic==b'PAR1' and 0<body<=min(128<<10,n-12)
        stable=f.seek(-8-body,2)
        raw=f.read(body)
        assert len(raw)==body
    RANGES.append(dict(path=str(path),offset=stable,bytes=len(raw)+8,sha256=sha(raw+x)))
    return pq.ParquetFile(pa.BufferReader(b'PAR1'+raw+x))
def main():
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    m57=manifest(D57,'267ef9f97c3aa43182215c0bbda2cf882341e9983e6b3b8cc8399a7df81d55fc')
    m55=manifest(D55,'7fa6d69c0540e5be5bad2e9efc5a905a33d55a7819f64933bfda79ee70b5ba23')
    m52=manifest(D52,'9b61f0b5c4aa066355400c3f9e9703fb99ce522806d38bb372c0fe584a3464cf')
    m49=manifest(D49,'355de1f9b00d575198498d73c26651c7249cbf89c2dd0649aaa83f24bdc872bd')
    m51=manifest(D51,'6be28f7cbae737c796087a6bcba12cb466a47199b9739b1861878679f7517f98')
    units=json.loads(counted(UNITS))['sources']
    field=local(D52/'field_map.json',m52)
    specs={r['source_id']:r for r in field['sources']}
    assert len(units)==len(specs)==162 and units.keys()==specs.keys()
    for sid,s in specs.items():
        u=units[sid]
        assert (s['source_version'],s['project_version'])==(u['source_version'],u['project_version'])
        s.update(component_id=u['components'][0],parameters=u['parameters'],output_unit=u['output_unit'])
        assert len(u['components'])==1 and u['raw_kind']=='rational_exact'
    grid=local(D52/'key_plan.json',m52)['anchors']
    expected=[[s,a['period_id'],sid,specs[s]['component_id']] for a in grid for sid in a['security_ids'] for s in specs]
    assert len(expected)==len(set(map(tuple,expected)))==2592
    checkpoints=local(D55/'run_v2/reference_checkpoint.json',m55)
    notices=local(D55/'run_v2/notice_candidates.json',m55)
    routes=local(D55/'run_v2/ticker_routes.json',m55)
    evidence=local(D55/'run_v2/identity_route_evidence.json',m55)
    q=local(D57/'readback_result.json',m57)
    status=local(D57/'run_v1/result.json',m57)
    assert status['fact_rows']==status['quality_rows']==722 and status['reviewed_related_input_candidates']==113
    assert set(routes)==set(evidence)=={sid for a in grid for sid in a['security_ids']} and len(routes)==14
    assert q['dims']=={'ARY':149,'ARQ':573}
    typed_inputs=[]
    schemas={}
    for name in ('candidate_facts.parquet','candidate_field_quality.parquet','candidate_clock.parquet','identity_clock_notice.ndjson'):
        p=D57/'run_v1'/name
        ref=m57[str(p)]
        assert p.stat().st_size==ref['bytes']
        typed_inputs.append(ref)
        if p.suffix=='.parquet':
            meta=footer(p,ref)
            assert meta.metadata.num_rows==722
            schemas[name]=dict(rows=meta.metadata.num_rows,row_groups=meta.num_row_groups,
                   schema={f.name:str(f.type) for f in meta.schema_arrow})
    for role,name in (('fact','candidate_facts.parquet'),('quality','candidate_field_quality.parquet')):
        assert list(schemas[name]['schema'])==field[role+'_columns']
    assert len(field['numeric_fields_union'])==30 and all(schemas['candidate_facts.parquet']['schema'][n]=='decimal256(76, 18)' for n in field['numeric_fields_union'])
    assert all(schemas['candidate_clock.parquet']['schema'][n]=='timestamp[us, tz=UTC]' for n in ('actual_published_at','actual_available_at','research_assumed_available_at'))
    refs=[m55[str(D55/'run_v2'/name)] for name in checkpoints['files']]
    assert all(next(r for r in refs if Path(r['path']).name==name)['sha256']==h
               for name,h in checkpoints['files'].items())
    notice_classes=dict(total=len(notices['selected']),exact_period_and_field_ids=0,explicit_named_corrections=0,
        earliest_filing=min(n['source_fields']['filing_date'] for n in notices['selected']),
        latest_filing=max(n['source_fields']['filing_date'] for n in notices['selected']))
    assert all(n['source_fields']['affected_periods'].startswith('UNKNOWN') and
               n['source_fields']['affected_concepts'].startswith('UNKNOWN') for n in notices['selected'])
    candidate_body=sum(x['bytes'] for x in typed_inputs)
    scoped_ref_bytes=sum(x['bytes'] for x in refs)
    obj=dict(status='D58_REAL_FISCAL162_SUPPLY_CANDIDATE_NO_REAL_FORMULA_RELEASE',
     origin_plan='REAL only after independent D57 acceptance and exact D58 future call adoption',
     source_count=162,qualified_security_periods=16,qualified_security_ids=14,expected_rows=2592,
     anchors=grid,requested_key_order=['source_id','period_id','security_id','component_id'],
     expected_keys=expected,sources=list(specs.values()),physical_inputs=typed_inputs,reference_inputs=refs,
     retained_ordinals=dict(total=722,ARY=149,ARQ=573,direct_native_snapshot=609,candidate_native_differs_held=113,
         affected_native_no_proved_direct_rows='SHARADAR:114116@201801'),
     notice_scope=notice_classes,schemas=schemas,
     future_input_budget=dict(projected_fact_quality_clock_and_lineage_file_bytes=candidate_body,
          approved_scoped_reference_file_bytes=scoped_ref_bytes,prepared_payload_once_bytes=candidate_body+scoped_ref_bytes,
          proposed_prepared_payload_cap=4<<20,proposed_public_code_control_cap=24<<20,proposed_total_local_cap=32<<20,
          proposed_rss_cap=1<<30,threads=2,proposed_output_cap=16<<20,
          reuse='one input buffer per exact SHA; 722 row typed index; 16 per-native case clocks; one memo per field/report/score, no source reload',
          row_source_typed_raw_keys_and_full_refs=0),
     reuse_entry_pins=[m49[str(D49/'adapter.py')],m51[str(D51/'adapter.py')]],
     oracle_plan=dict(oracle_population='fixed 4×4×162 keys; retain every NULL and HELD',
         exact_lanes=['one per-source family plus selected AssetGrowth/quarter growth, JKP current and lagged denominators, operating signed-role helpers',
                      'construct separate raw ordinal/version/quality and next-XNAS clock oracle, no reuse of selection function',
                      'check latest bad no fallback, timestamps at each anchor, same native and report-period labels',
                      'independently hand-calculate representative finite Fraction expressions; cache gaps/negative/unit/date/notice holds and full key coverage',
                      'truncate inputs to each score boundary and add future records; compare earlier rows and component clocks',
                      'control review chooses fixed ordinal/security recipes before viewing future outputs']),
     execution_blocks_open_use=['no formula runner authorized in D58','small prepared files/REAL request are a new limited call',
                              'historical identity/entity/currency outside snapshot assumption remains unknown'])
    dump('proposed_real_call_contract.json',obj)
    metric=dict(pid=os.getpid(),status='PASS_CANDIDATE_METADATA_SCHEMA_ONLY',control_bytes=sum(x['bytes'] for x in CONTROL),
                source_footer_bytes=sum(x['bytes'] for x in RANGES),metadata_range_reads=RANGES,controls=CONTROL,
                real_candidate_data_pages_read=0,prior_source_data_read_bytes=0,formula_calls=0,
                actual_peak_rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,threads=[pa.cpu_count(),pa.io_thread_count()])
    dump('metadata_receipt.json',metric)
    print(json.dumps({k:v for k,v in metric.items() if k not in ('controls','metadata_range_reads')}),flush=True)

if __name__=='__main__':
    main()
