"""Output-only D71 readback, using no original source footer or column page."""
from collections import defaultdict
import hashlib
import io
import json
from pathlib import Path
import struct
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
D68=H.parent/'D_历史收入研发ARY共享准备_v68'
RUN=D68/'residual_footers_v1'


def pin(p):
    raw=p.read_bytes()
    return raw,dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())


def j(p):
    raw, bound=pin(p)
    return json.loads(raw),bound


def sha(data):return hashlib.sha256(data).hexdigest()


def write(name,data):
    with (H/name).open('x') as f:
        json.dump(data,f,ensure_ascii=False,indent=2);f.write('\n')


def verify_ranges(old,complete,receipt,archive):
    original={(p['part_id'],k):v for p in old['source_parts'] for k,v in p['roles'].items()}
    final={(p['part_id'],k):v for p in complete['source_parts'] for k,v in p['roles'].items()}
    missing={(m['part_id'],m['role']):m for m in old['missing_footer_plan']}
    assert len(original)==len(final)==531 and set(original)==set(final) and len(missing)==22
    assert all(original[k]==final[k] for k in original if k not in missing)
    led=defaultdict(list)
    for line in receipt['source_footer_ledger']:
        led[line['path']].append(line)
    with zipfile.ZipFile(io.BytesIO(archive)) as f:
        assert len(f.namelist())==22
        for k,m in missing.items():
            a,b=original[k],final[k]
            assert a['source']==b['source']
            p=b['metadata']
            packed=f.read(p['member'])
            assert len(packed)==p['bytes'] and sha(packed)==p['sha256']
            assert packed[:4]==b'PAR1' and packed[-4:]==b'PAR1'
            raw,trailer=packed[4:-8],packed[-8:]
            n,magic=struct.unpack('<I4s',trailer)
            assert n==len(raw) and magic==b'PAR1'
            eof=m['source']['bytes']
            spans=led[m['source']['path']]
            if a['metadata']['mode']=='PENDING_EXACT_RESIDUAL_FOOTER':
                assert spans==[dict(path=m['source']['path'],offset=eof-n-8,bytes=n+8,sha256=sha(raw+trailer))]
                assert spans[0]['offset']==a['metadata']['offset'] and spans[0]['bytes']==a['metadata']['length']
            else:
                assert spans==[dict(path=m['source']['path'],offset=eof-8,bytes=8,sha256=sha(trailer)),
                               dict(path=m['source']['path'],offset=eof-n-8,bytes=n,sha256=sha(raw))]
                assert n<=a['metadata']['body_cap'] and a['metadata']['offset']==eof-8
            meta=pq.read_metadata(pa.BufferReader(packed))
            cols=complete['columns'][k[1]]
            names=meta.schema.to_arrow_schema().names
            if k[1]=='facts':
                assert all(meta.schema.to_arrow_schema().field(f).type==pa.decimal256(76,18)
                           for f in ('revenue','revenueusd','rnd'))
            for g in b['groups']:
                rg=meta.row_group(g['rg'])
                assert rg.num_rows==g['rows']
                expected=[]
                for field in cols:
                    c=rg.column(names.index(field))
                    start=min(x for x in (c.dictionary_page_offset,c.data_page_offset) if x is not None and x>=4)
                    assert start+c.total_compressed_size<=eof-n-8
                    expected.append([start,c.total_compressed_size,c.total_uncompressed_size])
                assert g['spans']==expected
            assert sum(x[1] for g in b['groups'] for x in g['spans'])==a['V21_projection_bound']
    return dict(files=len(led),segments=sum(map(len,led.values())),
                actual_footer_bytes=sum(x['bytes'] for rows in led.values() for x in rows))


def census(plan):
    parts=sorted(plan['source_parts'],key=lambda p:p['ordinal'][0])
    expected=0
    totals={r:dict(files=0,row_groups=0,rows=0,page_bytes=0) for r in plan['columns']}
    per_part={}
    for p in parts:
        lo,hi=p['ordinal']
        assert expected==lo and hi-lo+1==p['rows']
        expected=hi+1
        bins={}
        for kind,entry in p['roles'].items():
            n=lo
            for g in entry['groups']:
                begin,last=g['ordinal']
                assert begin==n and last-begin+1==g['rows']
                n=last+1
            assert n==expected
            b=sum(s[1] for g in entry['groups'] for s in g['spans'])
            c=totals[kind]
            c['files']+=1
            c['row_groups']+=len(entry['groups'])
            c['rows']+=p['rows']
            c['page_bytes']+=b
            bins[kind]=dict(row_groups=len(entry['groups']),bytes=b)
        per_part[p['part_id']]=dict(ordinal=p['ordinal'],rows_per_lane=p['rows'],roles=bins)
    assert expected==3240442 and len(parts)==177
    assert totals=={
      'facts':dict(files=177,row_groups=528,rows=3240442,page_bytes=153536258),
      'quality':dict(files=177,row_groups=528,rows=3240442,page_bytes=10005213),
      'keys':dict(files=177,row_groups=528,rows=3240442,page_bytes=36346067)}
    return parts,totals,per_part


def first_batch(parts,complete,initial,summary,binding):
    # Input QA can cover all three footer-provenance routes in a small fixed
    # forerun. Selection is whole part and independent of financial values.
    known={p['part_id'] for p in initial['missing_footer_plan']
           if p['footer_range']['mode']=='PENDING_EXACT_RESIDUAL_FOOTER'}
    standard=parts[0]
    residual=next(p for p in parts if p['part_id'] in known)
    small=parts[-1]
    chosen=[p['part_id'] for p in (standard,residual,small)]
    assert len(set(chosen))==3
    b={k:sum(summary[p]['roles'][k]['bytes'] for p in chosen) for k in complete['columns']}
    rows=sum(summary[p]['rows_per_lane'] for p in chosen)
    assert sum(b.values())==2435646 and rows==39343
    cached={}
    for p in (standard,residual,small):
        for entry in p['roles'].values():
            x=entry['metadata']['local']
            cached[x['path']]=x['bytes']
    return dict(status='PROPOSED_FIRST_BODY_CHECK_ONLY_WAIT_CONTROLLER_RELEASE',
      selection_rule='Ordinal-first cache part, earliest prior exact-tail residual part, final trailer-measured short part. No numeric or finiteness selection.',
      required_release=dict(status='D68_ARY_NARROW_BODY_RELEASED',completed_sha256=binding['sha256'],
          part_ids=chosen,rows_per_lane=rows,body_cap=sum(b.values()),output_cap=33554432,threads=2),
      lane_compressed_bytes=b, per_part={p:summary[p] for p in chosen},
      owned_footer_inputs_read_once=cached,owned_footer_input_bytes=sum(cached.values()),
      additional_control='Frozen completed plan, G5 state/spec, runtime pins, D57 helper and release. Combined controls under 64 MiB.',
      original_source_footer_reads_planned=0, source_file_max_opens=9,
      reserve_bytes=8*(1<<30),rss_cap=1<<30,
      acceptance='Verify nine projections and aligned physical ordinals, Decimal256 unscaled, dates/possible ARY controls/unknown latest evidence, committed hashes and read-start guard. This sample does not establish full 69-node archive completeness. No factor computation.')


def main():
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    producer,producer_pin=j(D68/'delivery_manifest.json')
    assert producer_pin['sha256']=='e47677581c445e04ab3d7815026478a7058dc86524bb75e2ed40ce0d843ca65c'
    assert all(pin(D68/name)[1]==bound for name,bound in producer['members'].items())
    old,pold=j(D68/'projection_plan.json')
    r,pr=j(RUN/'receipt.json')
    final,pc=j(RUN/'projection_completed.json')
    archive,pa0=pin(RUN/'residual_footers.zip')
    assert r['pid']==17870 and r['source_body_reads']==0 and r['rss']<=1<<30
    assert r['complete_plan']==pc and final['residual_footer_archive']==pa0
    observed=verify_ranges(old,final,r,archive)
    assert observed==dict(files=22,segments=24,actual_footer_bytes=1781279)
    assert r['source_footer_bytes']==1781279<old['prospective_residual_footer_cap']
    parts,totals,by_part=census(final)
    next_=first_batch(parts,final,old,by_part,pc)
    write('first_ary_body_candidate.json',next_)
    total=sum(x['page_bytes'] for x in totals.values())
    result=dict(status='D71_22_FOOTERS_COMPLETE_PROJECTION_READBACK_PASS_PENDING_INDEPENDENT_QA',
       terminal=dict(pid=17870,pty=True,session=None,tool_chunk='6ab42d',exit=0),
       source_footer_io=observed,source_column_pages_read=0,source_formula_calls=0,
       rss_peak_bytes=r['rss'],elapsed_seconds=r['elapsed'],roles=totals,compressed_page_total=total,
       planned_existing_and_residual_footers_separate=True,
       page_sources_untouched_after_metadata_run=True,frozen_D68_members_verified=len(producer['members']),
       linked_outputs=[pr,pc,pa0],full_part_spans_link=pc,outputs_pending_independent_QA=True)
    write('projection_readback.json',result)
    own=[pin(H/x)[1] for x in ['README.md','verify.py','preflight.json','first_ary_body_candidate.json','projection_readback.json','native.log']]
    assert sum(x['bytes'] for x in own+[pr,pc,pa0])<32*(1<<20)
    write('delivery_manifest.json',dict(status=result['status'],members=own,linked_outputs=[pr,pc,pa0],
         ready_for_independent_metadata_review=True,body_reads_released=False))
    write('DATA_READY.json',dict(status=result['status'],manifest=pin(H/'delivery_manifest.json')[1]))
    print(json.dumps(dict(manifest=pin(H/'delivery_manifest.json')[1],observation=observed,lanes=totals,
       first=next_['required_release'],RSS=r['rss']),ensure_ascii=False),flush=True)


if __name__=='__main__':main()
