"""Build exact ARY source readsets from frozen metadata only."""
from collections import Counter, defaultdict
from datetime import datetime
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import struct
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
BASE=H.parent
CTL=BASE.parents[1]/'中控/新中控接手_2026-12-01'
D52=BASE/'D_财报四锚点供给读集_v52'
D55=BASE/'D_财报四锚点真实键恢复_v55'
D56=BASE/'D_财报事实质量页脚补齐_v56'
D63=BASE/'D_四锚点参考节点与资格供给_v63'
D66=BASE/'D_四锚点109日资格名册恢复_v66'
D67=BASE/'D_剩余39共享输入适配_v67'
A45=BASE/'A_REAL财报162共享输入_v45'
D21=BASE/'D_余七项核心与总体方案_v21'
D22=BASE/'D_收入研发共享输入_v22'
MIB=1<<20
CONTROL={}
FILES={
    D52:'9b61f0b5c4aa066355400c3f9e9703fb99ce522806d38bb372c0fe584a3464cf',
    D55:'7fa6d69c0540e5be5bad2e9efc5a905a33d55a7819f64933bfda79ee70b5ba23',
    D56:'a7b15a33daee7f15f5b2817d71f4e6df69dd75318ef1fabfd62da69f8a5f3c28',
    D63:'2e69afd8e3ddb33db3174e232ebb19d255e23cbad3e716dcc5579b68273a7e8a',
    D66:'6935a668b88c90ce0305384f4613582ead886bc33e3547ad3e9477895c31b489',
    D67:'1d95439fd15be0005c92874fc79e3ff92b38a63865a24370e4920a6aab85c72e',
}
A45_SHA='e383da02b7d4f49a66aed6364599c37d21e7f09eb1f25a18407dcbb0defcae36'
V21_SHA='1005d543e92f3ff21a5a9858d61c33019a74689e9cb62d80df5bded4cbca1c57'


def require(ok,why):
    if not ok:
        raise ValueError(why)


def sha(b):return hashlib.sha256(b).hexdigest()


def st(path):
    x=path.stat()
    return [x.st_dev,x.st_ino,x.st_size,x.st_mtime_ns]


def stat_pin(path,pin):
    seen=st(path)
    require(seen[2]==pin['bytes'] and ('mtime_ns' not in pin or seen[3]==pin['mtime_ns']),
            f'physical state changed {path}')
    return seen


def get(path,expected=None):
    path=Path(path)
    require(str(path) not in CONTROL,'read registered metadata once')
    pin=expected if isinstance(expected,dict) else {}
    before=stat_pin(path,pin) if pin else st(path)
    require(sum(x['bytes'] for x in CONTROL.values())+before[2]<=64*MIB,'metadata cap')
    with path.open('rb') as f:
        raw=f.read(before[2]+1)
    h=sha(raw)
    require(len(raw)==before[2] and st(path)==before
            and (not expected or h==(pin.get('sha256') if pin else expected)),'metadata content or stat mismatch')
    CONTROL[str(path)]={'path':str(path),'bytes':len(raw),'sha256':h,'mtime_ns':before[3]}
    return raw


def load(path,expected=None):return json.loads(get(path,expected))


def entries(folder):
    d=load(folder/'delivery_manifest.json',FILES[folder])
    x=d.get('files',d.get('members'))
    return {str((folder/p['path']).resolve()):p for p in (x.values() if isinstance(x,dict) else x)}


def select_meta(ranges,cols,meta,body_end):
    names=meta.schema.to_arrow_schema().names
    require(set(cols)<=set(names),'planned field absent from stored schema')
    col_ids=[names.index(k) for k in cols]
    groups=[]
    for i in range(meta.num_row_groups):
        rg=meta.row_group(i)
        spans=[]
        for name,j in zip(cols,col_ids,strict=True):
            col=rg.column(j)
            pos=min(x for x in (col.dictionary_page_offset,col.data_page_offset) if x is not None and x>=4)
            size=col.total_compressed_size
            require(col.path_in_schema==name and pos+size<=body_end,'footer physical chunk')
            spans.append([pos,size,col.total_uncompressed_size])
        s=rg.column(names.index('parquet_physical_ordinal')).statistics
        require(s is not None and s.has_min_max and s.null_count==0 and s.max-s.min+1==rg.num_rows,
                'exact ordinal range witness')
        lo,hi=int(s.min),int(s.max)
        require(any(a<=lo<=hi<=b for a,b in ranges),'foreign ordinal range')
        pre={}
        if 'dimension' in names and str(meta.schema.to_arrow_schema().field('dimension').type)=='string':
            v=rg.column(names.index('dimension')).statistics
            if v and v.has_min_max:
                pre['dimension_stat']=[v.min,v.max,v.null_count]
        groups.append(dict(rg=i,rows=rg.num_rows,ordinal=[lo,hi],spans=spans,**pre))
    return groups


def same_committed(g5, part, role, pin, previous):
    expected=part[role]
    require(pin['path']==expected['path'] and pin['bytes']==expected['bytes']
            and pin['mtime_ns']==expected['mtime_ns'] and pin['sha256']==expected['sha256'],'G5 committed pin mismatch')
    if previous:
        require(Path(previous['path'])==g5/pin['path'] and previous['bytes']==pin['bytes']
             and previous['mtime_ns']==pin['mtime_ns'] and previous['accepted_sha256_NOT_REHASHED']==pin['sha256'],
             'old V21 source differs')


def role_footer(raw, entry, source_size):
    require(raw[:4]==b'PAR1' and len(raw)>12,'cached-footer format')
    n,magic=struct.unpack('<I4s',raw[-8:])
    require(magic==b'PAR1' and len(raw)==n+12 and n+8<source_size,'cached-footer exact extent')
    if 'sha256' in entry:
        require(len(raw)==entry.get('member_bytes',entry.get('bytes')) and sha(raw)==entry['sha256'],
                'cached-footer prior hash')
    return pq.read_metadata(pa.BufferReader(raw)),source_size-8-n


def make_nodes(plan, old_pool):
    history={n['key']:n for n in plan['nodes'] if n['key'].startswith('HISTORY:')}
    links=defaultdict(list)
    for e in plan['edges']:
        if e['source'] not in ('OSAP:2026.10:MeanRankRevGrowth','OSAP:2026.10:RDAbility'):
            continue
        if e['node'] not in history:
            continue
        links[e['node']].append(e)
    out=[]
    for key,n in history.items():
        uses=links[key]
        require(uses and n['actual_published_at'] is None and n['actual_available_at'] is None,'history node clock')
        month=key.split(':')[1]
        fields=['revenue','revenueusd','rnd'] if any(e['source'].endswith('RDAbility') for e in uses) else ['revenueusd']
        for e in uses:
            if e['use']=='HISTORICAL_RANK':
                require(datetime.fromisoformat(history[e['lag_node']]['asof_at'])<=datetime.fromisoformat(n['asof_at']),
                    'own lag asof exposes future filing')
        old=old_pool.get(month)
        out.append(dict(node=n,uses=uses,necessary_numeric_fields=fields,
            complete_candidate_domain='D66 full 21052 XNAS candidate census at n.date_key; use ELIGIBLE reference and retain excluded/conditional-unknown counts; do not substitute 14 targets',
            D22_1_count_candidate=old,
            D22_1_coverage_state='OVERLAP_REQUIRES_FULL_NATIVE_MEMBERSHIP_AND_OWN_ASOF_VINTAGE_COVERAGE' if old else 'NO_D22_CACHE_PROOF',
            source_actual_clock=None))
    require(len(out)==69 and sum(i['D22_1_count_candidate'] is not None for i in out)==18,'history graph counts')
    return out


def plan():
    d52,d55,d56,d63,d66,d67=(entries(p) for p in (D52,D55,D56,D63,D66,D67))
    v21=load(D21/'shared_cohort_projection_plan.json',V21_SHA)
    state=load(v21['state']['path'],v21['state'])
    spec=load(v21['spec']['path'],v21['spec'])
    g5=Path(v21['state']['path']).parent
    require(state['committed_rows']==3240442 and len(state['committed_parts'])==177,'G5 complete input')
    committed={r['part_id']:r for r in state['committed_parts']}
    key_plan=load(D52/'key_plan.json',d52[str(D52/'key_plan.json')])
    packed_keys=get(D52/'key_footers.bin',d52[str(D52/'key_footers.bin')])
    d56_plan=load(D56/'complete_numeric_readset.json',d56[str(D56/'complete_numeric_readset.json')])
    refs={(p['part_id'],p['kind']):p['footer_reference'] for p in d56_plan['files']}
    a45=load(A45/'delivery_manifest.json',A45_SHA)
    historical={Path(x['path']).stem:x for x in a45['footer_cache_files']}
    archives={p.name:zipfile.ZipFile(io.BytesIO(get(p,d56[str(p)])))
              for p in (D56/'footer_metadata_cache.zip',D56/'a45_four_footer_pinned_cache.zip')}
    plan60=load(D63/'scope/nodes.json',d63[str(D63/'scope/nodes.json')])
    d22=load(D22/'active_qualification_pool.json')
    graph=make_nodes(plan60,d22['months'])
    control_refs=[]
    for pin0 in key_plan['reference_inputs_for_next_release']:
        s=stat_pin(Path(pin0['path']),pin0);control_refs.append(dict(pin0,mtime_ns=s[3]))
    d67plan=load(D67/'readset.json',d67[str(D67/'readset.json')])
    roster=d67plan['roster']
    prior={p['part_id']:p for p in v21['files']}
    cols={'facts':v21['facts_columns'],'quality':v21['quality_columns'],'keys':key_plan['key_columns']}
    resolved=[]
    missing=[]
    metadata_census=Counter()
    for t in key_plan['parts']:
        pid=t['part_id'];part=committed[pid]
        low,high=part['ordinal_min'],part['ordinal_max']
        ranges=[(low,high)]
        block={'part_id':pid,'ordinal':[low,high],'rows':part['rows'],'roles':{}}
        for role in ('keys','facts','quality'):
            pin=t['key_pin'] if role=='keys' else t['fact_quality_candidates'][role]
            prev=prior[pid].get(role)
            same_committed(g5,part,role,pin,prev)
            path=g5/pin['path']
            identity=stat_pin(path,pin)
            pin=dict(pin,path=str(path),identity=identity)
            lookup=refs.get((pid,role),{})
            if role=='keys':
                offset,size,digest=t['key_footer_cache']
                cache=dict(mode='KEY_PACK',local=CONTROL[str(D52/'key_footers.bin')],offset=offset,bytes=size,sha256=digest)
                raw=packed_keys[offset:offset+size]
                require(len(raw)==size and sha(raw)==digest,'packed key footer binding')
            elif 'member' in lookup:
                archive=D56/lookup['file']
                cache=dict(mode='CACHED_ZIP_FOOTER',local=CONTROL[str(archive)],member=lookup['member'],
                           bytes=lookup['member_bytes'],sha256=lookup['sha256'])
                raw=archives[archive.name].read(lookup['member'])
                require(len(raw)==cache['bytes'] and sha(raw)==cache['sha256'],'zip footer binding')
            elif sha(str(path).encode()) in historical:
                local=historical[sha(str(path).encode())]
                f=Path(local['path'])
                raw=get(f)
                require(len(raw)==local['bytes'] and f.stat().st_mtime_ns==local['mtime_ns'],'A45 cache stat')
                cache=dict(mode='A45_CACHED_FOOTER',local=CONTROL[str(f)],bytes=len(raw),sha256=sha(raw))
            else:
                if lookup.get('origin')=='D55_SOURCE_FOOTER_READ_LEDGER_NO_CACHED_BODY':
                    off=lookup['offset_to_footer']; length=lookup['footer_body_bytes']+8
                    require(off+length==pin['bytes'],'residual exact footer location')
                    cache=dict(mode='PENDING_EXACT_RESIDUAL_FOOTER',length=length,offset=off,
                               expected_footer_body_bytes=lookup['footer_body_bytes'])
                else:
                    require(not lookup,'unrecognized residual source footer locator')
                    cache=dict(mode='PENDING_TRAILER_ONLY_THEN_EXACT_FOOTER',
                               offset=pin['bytes']-8,length=8,body_cap=128*1024)
                missing.append(dict(part_id=pid,role=role,source=pin,footer_range=cache))
                block['roles'][role]=dict(source=pin,metadata=cache,groups=None,
                    V21_projection_bound=sum(g['projected_compressed_bytes'] for g in prev['row_groups']))
                metadata_census[cache['mode']]+=1
                continue
            meta,stop=role_footer(raw,{},pin['bytes'])
            groups=select_meta(ranges,cols[role],meta,stop)
            require(sum(x['rows'] for x in groups)==part['rows'],'complete source part metadata')
            if role=='keys':
                require([(x['rg'],x['rows'],x['spans']) for x in groups]==
                        [(x['rg'],x['rows'],x['spans_by_column']) for x in t['row_groups']],'D52 key spans drift')
            else:
                require([sum(q[1] for q in x['spans']) for x in groups]==
                        [x['projected_compressed_bytes'] for x in prev['row_groups']],'old V21 projection mismatch')
            block['roles'][role]=dict(source=pin,metadata=cache,groups=groups)
            metadata_census[cache['mode']]+=1
        resolved.append(block)
    for z in archives.values():z.close()
    report=dict(status='EXACT_AVAILABLE_METADATA_AND_RESIDUAL_FOOTER_PLAN_NO_SOURCE_BODY',
        exact_G5_state=CONTROL[v21['state']['path']],exact_G5_spec=CONTROL[v21['spec']['path']],
        metadata_census=dict(metadata_census),columns=cols,source_parts=resolved,
        missing_footer_plan=missing,minimum_residual_footer_bytes=sum(x['footer_range']['length'] for x in missing),
        prospective_residual_footer_cap=sum(x['footer_range']['length']+x['footer_range'].get('body_cap',0) for x in missing),
        exact_known_bytes={r:sum(span[1] for p in resolved for group in (p['roles'][r]['groups'] or [])
                              for span in group['spans']) for r in cols},
        residual_V21_projection_byte_crosscheck={r:sum(p['roles'][r].get('V21_projection_bound',0) for p in resolved) for r in cols},
        original_union_compressed_ceiling={'facts':v21['footer_totals']['facts_compressed'],
             'quality':v21['footer_totals']['quality_compressed'],'keys':key_plan['key_projected_compressed_bytes']},
        rows_per_lane=3240442,source_reference_metadata_pins=control_refs,D66_roster=roster,
        D22_overlap_candidates_only=[x['node']['key'] for x in graph if x['D22_1_count_candidate'] is not None],
        D22_fields='Do not use old answers, current-only candidates, or apply asset-specific overlay to revenue/R&D.',
        fields_not_in_G5=['row-certified reporting currency','historical issuer-to-class permission',
                           'actual intraday release','notice affected-field scope'],
        absence_and_scope='Candidates from direct committed native and ticker/related label claims. Aliases diagnostic; require exact returned native for accepted value. No report/history lower date or output-bound clipping.',
        next_required='Read only declared residual footer ranges after release; merge physical plan. Facts/quality still require separate guarded one-pass release.',
        resource_caps=dict(control=64*MIB,rss=1024*MIB,output=32*MIB,threads=2))
    require(len(missing)==22 and len(resolved)==177,'residual coverage changed')
    require(all(report['exact_known_bytes'][r]+report['residual_V21_projection_byte_crosscheck'][r]==maximum
        for r,maximum in report['original_union_compressed_ceiling'].items()),'union footprint changed')
    return report,graph


def write(name,v):
    with (H/name).open('x') as f:
        json.dump(v,f,ensure_ascii=False,separators=(',',':'));f.write('\n')


def main():
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    report,graph=plan()
    write('projection_plan.json',report)
    write('node_contract.json',dict(nodes=graph,earliest_potential_MeanRank_lag_asof_month='200401',
        ARY_carrier='Most recent visible valid carrier in report_month+6..+17. RD uses selected report_month+6 own cohort, annual actual FY sequence, rolling 8 eligible report positions and separate source policy checks.',
        scope='Complete per-date reference D66 and candidate archive native lineage, no financial or price value reads.'))
    receipt=dict(pid=os.getpid(),status='METADATA_ONLY_COMPLETE',inputs=CONTROL,
        controlled_read_bytes=sum(x['bytes'] for x in CONTROL.values()),raw_source_footer_reads=0,raw_source_page_reads=0,
        old_factor_values_read=0,rss_peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    write('metadata_receipt.json',receipt)
    print(json.dumps(dict(pid=receipt['pid'],inputs=len(CONTROL),control=receipt['controlled_read_bytes'],
        exact=report['exact_known_bytes'],residual_count=len(report['missing_footer_plan']),
        residual_bytes=report['minimum_residual_footer_bytes'],rss=receipt['rss_peak']),ensure_ascii=False),flush=True)


if __name__=='__main__':main()
