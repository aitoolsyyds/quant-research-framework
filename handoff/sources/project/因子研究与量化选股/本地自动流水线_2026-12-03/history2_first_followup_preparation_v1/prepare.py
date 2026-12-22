"""History2 201002/03 preparation only. No indicator kernel is called."""
from collections import Counter, defaultdict
from datetime import datetime
import gc
import gzip
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import resource
import shutil
import subprocess
import sys
import time

import numpy as np

HERE=Path(__file__).resolve().parent
PIPE=HERE.parent
ROOT=PIPE.parent
NUM=ROOT/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
PLAN=PIPE/'history2_full_period_batch_v1'
V1=PIPE/'history2_checkpoint_runtime_v1/real_201001_v1'
SHARED=PIPE/'history2_shared_201001_v1/shared'
W=PIPE/'validation/history2_snapshot_witness_v1/witness.py'
D65=NUM/'D_资格节点边界与压缩预算修复_v65'
BETA=PIPE/'beta_representative_run_v1'
SNAPSHOT='fe4889672a47af700adcab107135d0059c1d7d637262e55dda48d7da551d159c'
MONTHS=('201002','201003')
PIN={
 'FULL_PERIOD_PLAN.json':'38b44e637abdef91fc3b37f9cf2acd8880b8784d3ef6e4eacbddba9a045736c5',
 'MONTH_NODE_PLAN.json':'50340d5142ae8b0ab7a9349442e87d27a1b741e94ebc155b90fa85fcbf25f833',
 'FIRST_WAVE_HANDOFF.json':'8765805a32391f9e7291444c3753a0afb5be2e96282bd0b265634a76870c8319',
 'materialize.py':'fadb652785925f8f035c2a142277d6bdbd2e7528b938272e326d761765e2c499',
 'qualification.py':'3b163d3da2ea8e1ceef7a6f8edf0af05a0f035fcfae78eb74e1faedb8479deda',
 'inflate_receipt.json':'9cc101504a7621dd4d62a7b77b81562b758fa3744694e020f00f40095914bb52',
 'INDEX.json':'15de68c5c766672466b7b830b6a303733558585c5c3905bb0a8d3448fcced3d9',
 'witness.py':'b617400074d7ed5d1f6aa02774ad207dc31b70e02e9df7cff0880a754003c984',
}
OWN_RSS=2<<30
OUT_CAP=128<<20
RESERVE=8<<30

sys.path.insert(0,str(PLAN))
from first_wave import new_materialization
from batch import needed
from plan import selected_ids


def require(ok,why):
    if not ok:
        raise ValueError(why)


def wire(x):
    return (json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)+'\n').encode()


def sha(x):
    return hashlib.sha256(x).hexdigest()


def control(p):
    data=p.read_bytes()
    require(sha(data)==PIN[p.name],f'CONTROL_DIGEST:{p}')
    return json.loads(data)


def load_module(name,path):
    data=path.read_bytes()
    require(sha(data)==PIN[path.name],f'PUBLIC_CODE_DIGEST:{path}')
    spec=importlib.util.spec_from_file_location(name,path)
    m=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def modules():
    # Frozen D65 materialize imports its peer by a generic name. Bind the
    # verified exact qualification module only for that import.
    q=load_module('qualification',D65/'qualification.py')
    previous=sys.modules.get('qualification')
    sys.modules['qualification']=q
    try:
        m=load_module('_history2_wave_frozen_materialize',D65/'materialize.py')
    finally:
        if previous is None:
            sys.modules.pop('qualification')
        else:
            sys.modules['qualification']=previous
    return q,m,load_module('_history2_wave_frozen_witness',W)


def ps_snapshot():
    records=[]
    for line in subprocess.check_output(['ps','-axo','pid=,ppid=,pgid=,stat=,command='],text=True).splitlines():
        x=line.strip().split(maxsplit=4)
        if len(x)==5:
            records.append((int(x[0]),int(x[1]),int(x[2]),x[3],x[4]))
    return records


def live_beta(wait,processes):
    scheduler=int(wait['scheduler']['pid'])
    supervisor=int(wait['supervisor_pid'])
    pgid=int(wait['scheduler']['pgid'])
    return [r for r in processes if r[0] in (scheduler,supervisor) or r[1] in (scheduler,supervisor)
            or r[2]==pgid or (r[4].split(' ',1)[0].endswith('/bin/python') and str(BETA)+'/' in r[4])]


def beta_gate(max_s=90):
    p=BETA/'launch_once/WAIT.json'
    deadline=time.monotonic()+max_s
    while True:
        if p.is_file():
            raw=p.read_bytes()
            wait=json.loads(raw)
            require(wait['native_exit']==0,'BETA_REPRESENTATIVE_NONZERO_NO_PREPARATION')
            if not live_beta(wait,ps_snapshot()):
                return dict(beta_wait_sha256=sha(raw),native_exit=0,scheduler_pid=wait['scheduler']['pid'],
                            supervisor_pid=wait['supervisor_pid'],matching_processes_alive=0)
        require(time.monotonic()<deadline,'BETA_GATE_TIMEOUT_NO_PREPARATION')
        time.sleep(3)


class Reader:
    def __init__(self,out):
        self.out=out
        self.log=out/'read_ledger.jsonl'
        self.seen=set()
        self.owned=control(V1/'input/INDEX.json')['objects']
        self.entries=[]

    def take(self,path,ref,group):
        require(path.resolve()==path and path not in self.seen,'EXACT_ONCE_READ_PATH')
        self.seen.add(path)
        self.record(dict(event='BEFORE_OPEN',path=str(path),group=group,expected_bytes=ref['bytes']))
        with path.open('rb') as f:
            before=os.fstat(f.fileno())
            data=f.read(ref['bytes']+1)
            after=os.fstat(f.fileno())
        require(before.st_size==after.st_size==len(data)==ref['bytes'] and before.st_mtime_ns==after.st_mtime_ns
                and sha(data)==ref['sha256'],'PREPARED_BOUND_CONTENT_CHANGED')
        self.record(dict(event='VERIFIED',path=str(path),group=group,bytes=len(data),sha256=sha(data)))
        return data

    def record(self,x):
        self.entries.append(x)
        with self.log.open('ab') as stream:
            stream.write(wire(x))
            stream.flush()

    def direct(self,ref,tag):
        return self.take(Path(ref['path']),ref,tag)

    def checkpoint(self,logical):
        item=self.owned[str(logical)]
        f=V1/'input'/item['copy']
        st=f.stat()
        require([st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns]==item['copy_stat'],'V1_OWNED_SNAPSHOT_DRIFT')
        return self.take(f,item['pin'],'owned_history2_checkpoint')


def limit(out):
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024)
    sizes=sum(f.stat().st_size for f in out.rglob('*') if f.is_file())
    disk=shutil.disk_usage(out).free
    require(rss<=OWN_RSS and sizes<=OUT_CAP and disk>=RESERVE,
            f'PREPARE_RESOURCE_CAP:rss={rss},out={sizes},free={disk}')
    return dict(rss_peak=rss,output_bytes=sizes,disk_free=disk)


def prepare_rosters(out,rd,full,details,h):
    q,m,w=modules()
    refs=h['d65_future_prepared_inputs']
    vals={k:rd.direct(v,'D65_prepared' if k in ('compressed_prepared_intervals','independent_monthly_anchor_bits') else 'D65_control')
          for k,v in refs.items()}
    axes_raw=vals['independent_monthly_anchor_bits']
    with np.load(io.BytesIO(axes_raw),allow_pickle=False) as a:
        axids=a['ids'].tolist()
        periods=list(a['periods'])
        pops={}
        for p in MONTHS:
            bit=np.unpackbits(a['next_session_eligible'][periods.index(p)],bitorder='little')[:len(axids)]
            pops[p]=[int(x) for x,b in zip(axids,bit,strict=True) if b]
    material=new_materialization(details,full['first_wave'],pops)
    inflate=control(D65/'inflate_receipt.json')
    require(inflate['source_pin']==refs['compressed_prepared_intervals']
            and inflate['crc_and_isize_verified_by_zlib'] and inflate['gzip_members_verified']==1,
            'PINNED_D65_DECODE_EVIDENCE')
    readset_path=Path(next(x['path'] for x in full['pins']['controls'] if x['path'].endswith('/scope/prepared_readset.json')))
    src=json.loads(readset_path.read_bytes())
    require(src['files_once']==refs and src['original_qualification_source_opens']==0,'EXISTING_D65_INPUT_READSET')
    pointers={Path(x['path']).name:x for x in src['engine_source_reference_only']}
    payload=m.inflate_prepared(vals['compressed_prepared_intervals'],inflate['inflated_exact_bytes'])
    backend=q.bind_engine(vals['engine'],vals['predicate'],refs['canonical_v2_1']['path'],
                          json.loads(vals['canonical_v2_1']),json.loads(payload),vals['calendar'],pointers)
    del payload
    qualify=q.Qualification(backend,origin='REAL',source_pins=pointers,trusted_nodes=material['nodes'])
    dst=out/'qualification_new'
    dst.mkdir()
    receipt=m.materialize(qualify,material,axes_raw,dst)
    require(receipt['dates']==14 and receipt['candidate_rows']==294728 and receipt['anchor_A66_matches']==4,
            'EXACT_WAVE_D65_AND_ANCHOR_CENSUS')
    del qualify,backend,vals,axes_raw
    reuse_idx=json.loads(rd.direct(h['reuse_d66_index'],'D66_reused'))
    reuse_npz=rd.direct(h['reuse_d66_roster'],'D66_reused')
    with np.load(io.BytesIO(reuse_npz),allow_pickle=False) as f, np.load(dst/'rosters.npz',allow_pickle=False) as n:
        stable={k:f[k] for k in ('native','master_line')}
        require(len(stable['native'])==21052 and all(np.array_equal(n[k],v) for k,v in stable.items()),'SAME_NATIVE_AND_MASTER_AXIS')
        indexes=[str(v) for v in f['date']]
        now=[str(v) for v in n['date']]
        ri=json.loads((dst/'index.json').read_bytes())
        roles={x['key']:x for x in [*[details['history_nodes'][key]['request'] for key in h['reuse_d66_reference_nodes']],
                                      *material['nodes']]}
        names=('state','reason','exchange_line','sic_line','life_line')
        reused_rows={key:indexes.index(node['date_key']) for key,node in roles.items()
                     if key in h['reuse_d66_reference_nodes']}
        ix=[reused_rows[k] for k in sorted(reused_rows)]
        # npz inflates each original lane once, then slices the 12 adopted rows.
        historical={name:f[name][ix] for name in names}
        fresh={name:n[name] for name in names}
        hist_index={key:i for i,key in enumerate(sorted(reused_rows))}
        indexes_read={v['date']:v for v in reuse_idx['dates']}
        idx_new={v['date']:v for v in ri['dates']}
        origin_codes=({int(v):k for k,v in reuse_idx['reason_codes'].items()},
                      {int(v):k for k,v in ri['reason_codes'].items()})
        target_codes={r:i for i,r in enumerate(sorted(set().union(*(set(q.values()) for q in origin_codes))))}
        allrows={k:[] for k in names}
        meta={}
        stable['keys']=np.asarray(sorted(roles))
        for key in stable['keys'].tolist():
            node=roles[key]
            day=node['date_key']
            old=key in hist_index
            source,j=(historical,hist_index[key]) if old else (fresh,now.index(day))
            srcidx=(indexes_read if old else idx_new)[day]
            bound=[x for x in srcidx['nodes'] if x['key']==key]
            require(len(bound)==1 and bound[0]['policy']==node['policy']
                    and bound[0]['known_at']==node['known_at_model'],'EXACT_D66_D65_NODE_PROVENANCE')
            for name in names:
                value=source[name][j]
                if name=='reason':
                    lookup=np.asarray([target_codes[origin_codes[0 if old else 1][i]] for i in range(len(origin_codes[0 if old else 1]))])
                    value=lookup[value].astype(np.uint8)
                allrows[name].append(value)
            states=allrows['state'][-1]
            census={k:int(np.count_nonzero(states==v)) for k,v in reuse_idx['state_codes'].items()}
            require({k:v for k,v in census.items() if v}=={k:v for k,v in srcidx['counts'].items() if v},
                    'D66_D65_TERNARY_CENSUS_REPRODUCTION')
            meta[key]=dict(node=node,census=census,roles=[],
                           source='D66_PINNED_OWN_DATE' if old else 'D65_NEW_QUALIFICATION')
        arrays={**stable,**{name:np.stack(value) for name,value in allrows.items()}}
    require(len(meta)==26 and len(now)==14 and len(reused_rows)==12,'WAVE_RASTER_BOUND')
    np.savez_compressed(out/'WAVE_RASTER.npz',**arrays)
    return receipt,material,pops,meta,arrays,target_codes,w


def role_months(node,role):
    p=node.split(':')[1]
    i=int(p[:4])*12+int(p[4:])-1
    offsets=(17,6) if role=='CARRIER' else (6,6)
    points=[divmod(i-n,12) for n in offsets]
    return [f'{y:04d}-{m+1:02d}' for y,m in points]


def histories(details,pops,meta,arrays):
    positions={k:i for i,k in enumerate(arrays['keys'].tolist())}
    native=np.asarray([f'SHARADAR:{int(v)}' for v in arrays['native']])
    def members(k):
        return set(native[arrays['state'][positions[k]]==1].tolist())
    want=defaultdict(set)
    dtos={}
    for period in MONTHS:
        job=details['months'][period]
        task=job['task']
        coords=selected_ids(task,pops[period])
        target=task['target_node']
        delayed='DELAYED:'+period
        require(set(coords['output_ids'])==members(delayed),'EXACT_A66_D65_DELAYED_SEAL')
        roles=needed(task)
        for k,value in roles.items():
            meta[k]['roles']=sorted(set(meta[k]['roles'])|set(value))
        want[(target,'CARRIER')].update(members(target)&set(coords['output_ids']))
        uses=defaultdict(list)
        for source in ('OSAP:2026.10:MeanRankRevGrowth','OSAP:2026.10:RDAbility'):
            uses[target].append(dict(anchor=period,source=source,use='C68_TARGET_ARY_CARRIER_MEMBERSHIP',node=target))
        for pair in task['ranks']:
            cur,lag=pair['rank'],pair['lag']
            pool=members(cur)
            want[(cur,'CARRIER')].update(pool)
            want[(lag,'CARRIER')].update(pool)
            uses[cur].append(dict(anchor=period,source='OSAP:2026.10:MeanRankRevGrowth',use='HISTORICAL_RANK',node=cur,lag_node=lag))
            uses[lag].append(dict(anchor=period,source='OSAP:2026.10:MeanRankRevGrowth',use='OWN_LAG_ARY_SNAPSHOT',node=lag,rank_node=cur))
        for k in task['candidate_rd_cohorts']:
            want[(k,'RD_COHORT')].update(members(k))
            uses[k].append(dict(anchor=period,source='OSAP:2026.10:RDAbility',use='POSSIBLE_RELEASE_PLUS6_COHORT',node=k))
        # Frozen v2 consumes 18 financial references, plus a distinct delayed raster row.
        nodes={k:dict(node=meta[k]['node'],census=meta[k]['census'],uses=uses[k],
                     necessary_numeric_fields=details['history_nodes'][k]['numeric_fields'])
               for k in job['history']}
        task=dict(task,output_ids=coords['output_ids'])
        dtos[period]=dict(task=task,references=nodes,rows=list(nodes)+[delayed],
                          delayed=meta[delayed],coordinates=coords)
    require(len(want)>24 and {key for key,_ in want}=={k for k in meta if k.startswith('HISTORY:')},
            'ALL_UNION_NODE_EVIDENCE_ROLES')
    return want,dtos


def build_witnesses(out,rd,w,wanted,meta):
    h=json.loads(rd.checkpoint(SHARED/'manifest.json'))
    parts=json.loads(rd.checkpoint(SHARED/'part_index.json'))['parts']
    targets=set().union(*wanted.values())
    table=defaultdict(list)
    ordinals=set()
    for part,info in sorted(parts.items()):
        ref=info['files']['binding']
        require(ref==h['members'][f'tapes/{part}/binding.json.gz'],'OLD_BOUND_SIDECAR_MEMBER')
        raw=rd.checkpoint(Path(ref['path']))
        found,axis=w.part_records(json.loads(gzip.decompress(raw)),part,targets,info)
        require(not any(int(v) in ordinals for v in axis),'NO_DUPLICATE_GLOBAL_SOURCE_ORDINAL')
        ordinals.update(map(int,axis))
        for sid,row in found:
            table[sid].append(row)
    require(len(parts)==177 and len(ordinals)==h['retained_rows']==180986,'COMPLETE_EXISTING_ARY_BOUNDARY')
    counts={}
    proofs=0
    with gzip.open(out/'WAVE_WITNESSES.jsonl.gz','wb',compresslevel=4) as f:
        for (key,role),peers in sorted(wanted.items()):
            cut=meta[key]['node']['asof_at']
            months=role_months(key,role)
            tally=Counter()
            for sid in sorted(peers):
                state,reason,groups=w.classify(table.get(sid,()),months,datetime.fromisoformat(cut))
                tally[state]+=1
                proofs+=(state==w.ABSENT)
                focus=[r for name,rows in groups.items() if name in (
                    'VISIBLE_WINDOW_CANDIDATE_REQUIRES_FIELD_SELECTION',
                    'POTENTIALLY_RELEVANT_UNRESOLVED_NATIVE_REPORT_OR_CLOCK') for r in rows]
                # Full selected/unresolved evidence keeps fields and actual vendor
                # status separate. Exclusions retain a bounded source example
                # plus the digest of the complete group.
                examples={k:v[:2] for k,v in groups.items() if k not in (
                    'VISIBLE_WINDOW_CANDIDATE_REQUIRES_FIELD_SELECTION',
                    'POTENTIALLY_RELEVANT_UNRESOLVED_NATIVE_REPORT_OR_CLOCK')}
                evidence=dict(native=sid,node=key,role=role,model_asof=cut,months=months,
                              snapshot_file_id=SNAPSHOT,scope='FIXED_PURCHASED_SNAPSHOT_ONLY',
                              actual_publication=None,status=state,reason=reason,
                              groups={k:len(v) for k,v in groups.items()},evidence_sha=sha(wire(groups)),
                              visible_or_unresolved=focus,exclusion_examples=examples)
                f.write(wire(evidence))
            require(sum(tally.values())==len(peers),'ALL_ELIGIBLE_PEER_ROWS_RETAINED')
            counts[key+'|'+role]=dict(tally)
            limit(out)
    return dict(ary_parts=177, physical_rows=180986, targets=len(targets), role_census=counts, absence_count=proofs,
                locations_present=sum(sum(x.values()) for x in counts.values()))


def main():
    out=HERE/'real_wave_input_v1'
    gate=beta_gate()
    out.mkdir()
    rd=Reader(out)
    full=control(PLAN/'FULL_PERIOD_PLAN.json')
    details=control(PLAN/'MONTH_NODE_PLAN.json')
    h=control(PLAN/'FIRST_WAVE_HANDOFF.json')
    require(list(h['months'])==list(MONTHS) and h['delta_new_native_positions']==294728,'EXACT_FIRST_FOLLOWUP_SCOPE')
    print(wire(dict(pid=os.getpid(),phase='PREPARE_INPUT_ONLY',gate=gate)).decode().strip(),flush=True)
    receipt,new,pops,meta,arrays,codes,w=prepare_rosters(out,rd,full,details,h)
    want,dtos=histories(details,pops,meta,arrays)
    del arrays
    gc.collect()
    print(wire(dict(pid=os.getpid(),phase='ROSTERS_READY',resources=limit(out),months=list(MONTHS))).decode().strip(),flush=True)
    proof=build_witnesses(out,rd,w,want,meta)
    for p,dto in dtos.items():
        (out/f'{p}.dto.json').write_bytes(wire(dto))
    (out/'WAVE_NODES.json').write_bytes(wire(dict(nodes=meta,reason_codes=codes,state_codes={'EXCLUDED':0,'ELIGIBLE':1,'UNKNOWN':2})))
    counts=Counter()
    for line in rd.entries:
        if line['event']=='VERIFIED':
            counts[line['group']]+=line['bytes']
    require(counts['D65_prepared']==1657022 and counts['D65_control']==132113 and counts['D66_reused']==9938139
            and counts['owned_history2_checkpoint']<=26242407,'PREPARATION_READ_DOMAIN_BUDGET')
    readers=dict(d65=receipt,proof=proof,input_bytes_by_domain=counts,
                 native_pid=os.getpid(),original_AR_source_opens=0,original_535_opens=0,field_amounts_decoded=0,
                 actual_preparation_only=True,formal_indicator_outputs=0,effects=False,beta_gate=gate,resources=limit(out))
    (out/'PREPARATION_RESULT.json').write_bytes(wire(readers))
    d={}
    for p in sorted(out.rglob('*')):
        if p.is_file():
            b=p.read_bytes()
            d[str(p.relative_to(out))]=dict(bytes=len(b),sha256=sha(b))
    limit(out)
    fh=out/'READY.pending'
    with fh.open('xb') as f:
        f.write(wire(dict(status='PREPARED_INPUT_ONLY_AWAITING_STAGE_ACCEPTANCE',months=MONTHS,keys_prespecified=10328,
                         samples_prespecified=96,native_pid=os.getpid(),members=d)))
        f.flush()
        os.fsync(f.fileno())
    os.replace(fh,out/'READY.json')
    print(wire(dict(phase='PREPARATION_READY',pid=os.getpid(),resources=limit(out),proof_rows=proof['locations_present'])).decode().strip(),flush=True)


if __name__=='__main__':
    main()
