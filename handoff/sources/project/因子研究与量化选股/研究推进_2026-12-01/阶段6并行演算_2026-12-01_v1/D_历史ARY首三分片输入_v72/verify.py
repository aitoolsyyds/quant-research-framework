"""D72 output-only QA and deterministic scope for the other G5 parts."""
from collections import Counter
from datetime import date
import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
D68=H.parent/'D_历史收入研发ARY共享准备_v68'
RUN=D68/'ary_tapes_v1'
PLAN=D68/'residual_footers_v1/projection_completed.json'
ORD='parquet_physical_ordinal'
ROLES=('facts','quality','keys')
NUM=('revenue','revenueusd','rnd')


def pin(p):
    b=p.read_bytes()
    return b,dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())


def j(p):
    raw,bound=pin(p)
    return json.loads(raw),bound


def save(name,d):
    with (H/name).open('x') as f:
        json.dump(d,f,ensure_ascii=False,indent=2);f.write('\n')


def part_desc(part):
    lanes={}
    for kind,c in part['roles'].items():
        spans=[s for g in c['groups'] for s in g['spans']]
        lanes[kind]=dict(rows=part['rows'],body_bytes=sum(s[1] for s in spans),exact_pages=len(spans))
    return lanes


def qa_part(pid, record, source, linked):
    root=RUN/pid
    c,pc=j(root/'part_commit.json')
    assert c==dict(status='COMPLETE_INPUT_TAPE',part_id=pid,files=record['tapes'],counts=record['counts'])
    assert record['lane_reads']==part_desc(source)
    linked.append(pc)
    tables={}
    for name in ROLES:
        prior=c['files'][name]
        file=Path(prior['path']);raw,po=pin(file)
        assert file.parent==root and all(prior[k]==po[k] for k in ['path','bytes','sha256'])
        f=pq.ParquetFile(pa.BufferReader(raw))
        t=f.read(use_threads=False)
        assert len(t)==f.metadata.num_rows==prior['rows']
        assert t.schema.field(ORD).type==pa.int64()
        tables[name]=t
        linked.append(po)
    ft=tables['facts'];qt=tables['quality'];kt=tables['keys']
    axes=[tables[p][ORD].to_pylist() for p in ROLES]
    lo,hi=source['ordinal']
    assert axes[0]==axes[1]==axes[2]==sorted(set(axes[0])) and all(lo<=o<=hi for o in axes[0])
    assert len(axes[0])==record['counts']['PRESERVED_ARY_INPUT']
    assert set(ft['dimension'].to_pylist())==set(kt['k1'].to_pylist())=={'ARY'}
    assert set(kt['d68_selection_state'].to_pylist())=={'PRESERVED_ARY_INPUT'}
    assert all(kt['source_key_context_equal'].to_pylist()) and all(o=='AR' for o in ft['revision_state'].to_pylist())
    state_fields=['ticker','dimension','date','reportperiod','fiscalperiod','calendardate','lastupdated']
    semantic=[(r['ticker'],r['dimension'],r['date'].isoformat(),r['reportperiod'].isoformat())
              for r in ft.select(['ticker','dimension','date','reportperiod']).to_pylist()]
    keys=list(zip(*(kt[f'k{i}'].to_pylist() for i in range(4)),strict=True))
    assert semantic==keys
    assert all(d==p and d<=date(2026,1,2) for d,p in zip(ft['date'].to_pylist(),ft['public_date'].to_pylist(),strict=True))
    quality={}
    for k in (*state_fields,*NUM):
        assert k in qt.column_names and 'domain__'+k in qt.column_names
        assert pa.types.is_integer(qt[k].type) and pa.types.is_integer(qt['domain__'+k].type)
        q=qt[k].to_pylist();d=qt['domain__'+k].to_pylist()
        assert all(type(v) is int and v>=0 for v in q+d)
        summary=dict(parse={str(k):v for k,v in sorted(Counter(q).items())},
                     domain={str(k):v for k,v in sorted(Counter(d).items())})
        if k in NUM:
            assert ft[k].type==pa.decimal256(76,18)
            summary['fact_null']=ft[k].null_count
            assert all((v is None)==(code in (1,2,3)) for v,code,x in zip(ft[k].to_pylist(),q,d,strict=True)
                       if code<4 and x==0)
        quality[k]=summary
    return axes[0],dict(retained=len(axes[0]),dropped_counts={k:v for k,v in c['counts'].items() if not k.startswith('PRESERVED')},
       observed_native_binding=Counter(ft['native_key_state'].to_pylist()),quality_counts=quality,
       monetary_field_roles={'revenue':'native reporting currency','revenueusd':'official USD, scale 0',
                             'rnd':'same report native currency'},
       actual_intraday_publication_bound=False,source_filing_public_date_only=True)


def batches(plan,completed,px):
    rest=sorted((p for p in plan['source_parts'] if p['part_id'] not in completed),key=lambda p:p['ordinal'][0])
    assert len(rest)==174
    result=[]
    for i in range(0,len(rest),16):
        t=rest[i:i+16]
        subt={k:sum(part_desc(p)[k]['body_bytes'] for p in t) for k in ROLES}
        refs={}
        for p in t:
            for lane in p['roles'].values():
                f=lane['metadata']['local'];refs[f['path']]=f['bytes']
        result.append(dict(batch=len(result)+1,part_ids=[p['part_id'] for p in t],
           status_for_future_release='D68_ARY_NARROW_BODY_RELEASED',completed_sha256=px['sha256'],
           rows_per_lane=sum(p['rows'] for p in t),body_cap=sum(subt.values()),
           lane_body_bytes=subt,native_source_opens_max=3*len(t),original_footer_reads=0,
           cached_footer_controls_bytes=sum(refs.values()),threads=2,output_cap=33554432,rss_cap=1073741824,
           disk_reserve_bytes=8589934592))
    assert sum(t['body_cap'] for t in result)==197451892
    assert sum(t['rows_per_lane'] for t in result)==3201099
    assert not set(completed)&{p for n in result for p in n['part_ids']}
    return dict(status='PROPOSED_REMAINING_174_NOT_RELEASED',source_body_bytes=197451892,
        physical_rows_per_lane=3201099,batches=result,no_D72_parts_reopened=True,
        output_budget_note='32 MiB per proposed stage, retain committed output. The first sample is not a whole-volume performance guarantee; stop and reconcile any read-started, uncommitted unit.')


def main():
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    pre,pp=j(H/'preflight.json')
    readset,ps=j(PLAN)
    receipt,pr=j(RUN/'run_receipt_18684.json')
    run_binding,pb=j(RUN/'run_binding.json')
    assert receipt['status']=='COMPLETE_ARY_TAPES_PENDING_NATIVE_REFERENCE_ADOPTION'
    assert receipt['pid']==18684 and receipt['new_exact_columns_bytes']==2435646 and receipt['actual_source_page_reads']==315
    assert receipt['source_footer_body_reads']==receipt['formula_calls']==0 and receipt['rss']<=1<<30
    assert set(receipt['new_parts'])==set(pre['release']['part_ids'])
    assert run_binding==dict(completed_sha256=ps['sha256'],part_ids=pre['release']['part_ids'],
                            token_sha256=pre['release_pin']['sha256'])
    cache=pre['footer_cache_stat_pins']
    led=receipt['control_ledger']
    assert len({e['path'] for e in led})==len(led)
    assert {e['path'] for e in led if e['path'] in cache}==set(cache)
    assert all((e['bytes'],e['sha256'])==(cache[e['path']]['bytes'],cache[e['path']]['sha256'])
               for e in led if e['path'] in cache)
    footer=sum(e['bytes'] for e in led if e['path'] in cache)
    assert footer==1127108
    parts={p['part_id']:p for p in readset['source_parts']}
    linked=[pr,pb]
    report={}
    allord=set()
    for pid,r in receipt['new_parts'].items():
        started,psr=j(RUN/f'part_{pid}_started.json')
        assert started==dict(part_id=pid,state='READ_STARTED_ONCE')
        linked.append(psr)
        native,report[pid]=qa_part(pid,r,parts[pid],linked)
        assert not allord.intersection(native)
        allord.update(native)
    committed=set(report)
    assert {p.name for p in RUN.iterdir() if p.is_dir()}==committed
    assert len(allord)==2209
    remaining=batches(readset,committed,ps)
    save('remaining_174_scope.json',remaining)
    output=sum(p['bytes'] for p in linked)
    assert output<33554432
    result=dict(status='D72_3_ARY_PARTS_OWN_PUSH_READBACK_PASS_WAIT_INDEPENDENT_INPUT_QA',
        terminal=dict(pid=18684,pty=True,session=None,tool_chunk='1d0035',exit=0),
        source_body=2435646,source_original_footers=0,cached_metadata_footers_bytes=footer,
        listed_control_bytes=sum(e['bytes'] for e in led),source_read_calls=315,
        original_body_parts=3,physical_rows_per_lane=39343,retained_ARY_rows=len(allord),rss_peak=receipt['rss'],
        output_linked_bytes=output,per_part=report,remaining_body_release=False,
        raw_value_history_or_factor_calls=0,actual_publication_claim=False,
        linked_outputs=linked,completed_plan=ps)
    save('readback.json',result)
    own={n:pin(H/n)[1] for n in ('README.md','verify.py','preflight.json','native.log','readback.json','remaining_174_scope.json')}
    assert output+sum(x['bytes'] for x in own.values())<33554432
    save('delivery_manifest.json',dict(status=result['status'],members=own,linked_outputs=linked,
                                     all_history_input_ready=False,formula_effects_released=False))
    dst=pin(H/'delivery_manifest.json')[1]
    save('DATA_READY.json',dict(status=result['status'],manifest=dst,retained_inputs=2209))
    print(json.dumps(dict(manifest=dst,retained=len(allord),body_bytes=2435646,owned_cached_footers=footer,
       stage_receipt_output_bytes=output,remaining_batches=len(remaining['batches']),rss=receipt['rss']),ensure_ascii=False))


if __name__=='__main__':main()
