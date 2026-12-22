"""Small batch adapter reusing the checked History2 wave and D65 qualification."""
from collections import Counter
from datetime import datetime
import gc
import gzip
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

import numpy as np

HERE=Path(__file__).resolve().parent
PIPE=HERE.parent
PREV=PIPE/'history2_first_followup_preparation_v1'
sys.path.insert(0,str(PREV))
import prepare as p
import wave as w
import month_dto
from runtime import atomic, pin

RUNS=HERE/'runs'
QUAL=HERE/'qualification_owned'
DETAIL=p.control(p.PLAN/'MONTH_NODE_PLAN.json')
HANDOFF=p.control(p.PLAN/'FIRST_WAVE_HANDOFF.json')
FULL=p.control(p.PLAN/'FULL_PERIOD_PLAN.json')
NEXT=[k for k in sorted(DETAIL['months']) if k>='201004']
p.require(len(NEXT)==189,'EXACT_PENDING_HISTORY2_MONTHS')
# Start with three months to calibrate real capacity under current reservations.
WAVES=[NEXT[:3],*[NEXT[i:i+4] for i in range(3,len(NEXT),4)]]
p.require(sum(DETAIL['months'][k]['task']['planned_keys'] for k in NEXT)==963836,
          'EXACT_PENDING_HISTORY2_KEYS')
LANES=('state','reason','exchange_line','sic_line','life_line')
RESERVE=8<<30


def readj(path):
    return json.loads(path.read_bytes())


def save(path,data):
    p.require(not path.exists(),'EXCLUSIVE_STAGE_COMMIT')
    atomic(path,p.wire(data))


def limits(root):
    p.require(shutil.disk_usage(root).free>=RESERVE,'HISTORY2_DISK_RESERVE')
    return p.limit(root)


def qualifications():
    """Prepare missing date rows using one owned D65 interval/readset."""
    QUAL.mkdir()
    rd=p.Reader(QUAL)
    q,m,_=p.modules()
    refs=HANDOFF['d65_future_prepared_inputs']
    x={k:rd.direct(v,'D65_prepared' if k in ('compressed_prepared_intervals','independent_monthly_anchor_bits') else 'D65_control')
       for k,v in refs.items()}
    oldidx=json.loads(rd.direct(HANDOFF['reuse_d66_index'],'D66_reused'))
    oldbytes=rd.direct(HANDOFF['reuse_d66_roster'],'D66_reused')
    o=PREV/'real_wave_input_v1'
    prev=readj(o/'READY.json')
    pn=o/'WAVE_NODES.json'; pr=o/'WAVE_RASTER.npz'
    oldwave_meta=rd.take(pn,prev['members'][pn.name],'201002_03_owned')
    oldwave_data=rd.take(pr,prev['members'][pr.name],'201002_03_owned')
    all_roles={k:d['request'] for k,d in DETAIL['history_nodes'].items()}
    all_roles.update({d['delayed_output']['key']:d['delayed_output'] for d in DETAIL['months'].values()})
    sources={}
    commits=[]
    def register(folder,meta,axis,codes):
        keys=list(meta)
        filename=folder/'raster.npz'
        folder.mkdir()
        np.savez_compressed(filename,**axis,keys=np.asarray(keys))
        for index,k in enumerate(keys):
            p.require(k not in sources,'REPEATED_QUAL_NODE')
            sources[k]=dict(part=folder.name,index=index,node=meta[k]['node'],census=meta[k]['census'])
        save(folder/'COMMIT.json',dict(raster=pin(filename),reason_codes=codes,keys=keys))
        commits.append(folder.name)
    with np.load(io.BytesIO(oldbytes),allow_pickle=False) as a:
        ref_native=a['native']; master=a['master_line']
        days=a['date'].tolist()
        bydate={r['date']:r for r in oldidx['dates']}
        valid={}
        for k,n in sorted(all_roles.items()):
            day=n['date_key']
            if day not in bydate:
                continue
            hits=[z for z in bydate[day]['nodes'] if z['key']==k and z['known_at']==n['known_at_model'] and z['policy']==n['policy']]
            if hits:
                census={c:bydate[day]['counts'].get(c,0) for c in ('ELIGIBLE','UNKNOWN','EXCLUDED')}
                valid[k]=dict(node=n,census=census)
        ids=[days.index(all_roles[k]['date_key']) for k in valid]
        register(QUAL/'D66',valid,{k:a[k][ids] for k in LANES},oldidx['reason_codes'])
    with np.load(io.BytesIO(oldwave_data),allow_pickle=False) as a:
        p.require(np.array_equal(a['native'],ref_native) and np.array_equal(a['master_line'],master),'PREVIOUS_WAVE_NATIVE_AXIS')
        keys=a['keys'].tolist(); all_w=json.loads(oldwave_meta)['nodes']
        add=[k for k in keys if k not in sources]
        take=[keys.index(k) for k in add]
        if add:
            register(QUAL/'prior_wave',{k:all_w[k] for k in add},{k:a[k][take] for k in LANES},json.loads(oldwave_meta)['reason_codes'])
    del oldbytes,oldwave_data
    np.savez_compressed(QUAL/'axis.npz',native=ref_native,master_line=master)
    # Need first follow-up wave first in the new materialization order.
    order=[]
    seen=set(sources)
    for wave in WAVES:
        names={*(k for n in wave for k in DETAIL['months'][n]['history']),*('DELAYED:'+n for n in wave)}
        order.extend(sorted(names-seen))
        seen|=names
    order.extend(sorted(set(all_roles)-seen))
    pre=p.control(p.D65/'inflate_receipt.json')
    raw=m.inflate_prepared(x['compressed_prepared_intervals'],pre['inflated_exact_bytes'])
    readset_path=Path(next(z['path'] for z in FULL['pins']['controls'] if z['path'].endswith('/scope/prepared_readset.json')))
    body=readset_path.read_bytes()
    p.require(p.sha(body)==next(z['sha256'] for z in FULL['pins']['controls'] if z['path']==str(readset_path)),'QUAL_CONTROL_PIN')
    readset=json.loads(body)
    pointers={Path(z['path']).name:z for z in readset['engine_source_reference_only']}
    backend=q.bind_engine(x['engine'],x['predicate'],refs['canonical_v2_1']['path'],json.loads(x['canonical_v2_1']),
                          json.loads(raw),x['calendar'],pointers)
    del raw
    qualifier=q.Qualification(backend,origin='REAL',source_pins=pointers,trusted_nodes=[all_roles[k] for k in order])
    with np.load(io.BytesIO(x['independent_monthly_anchor_bits']),allow_pickle=False) as a:
        list_ids=a['ids'].tolist()
        locate={int(x):i for i,x in enumerate(list_ids)}
        reorder=[locate[int(v)] for v in ref_native]
        mm={str(t):i for i,t in enumerate(a['periods'])}
        # Cache the reviewed packed eligibility once.
        checked={l+'_'+s:a[l+'_'+s] for l in ('month_end','next_session') for s in ('eligible','unknown')}
    for offset in range(0,len(order),24):
        keys=order[offset:offset+24]
        out=QUAL/f'new_{offset//24:02d}'
        # D65's existing pure materializer, split within its own write/raster limits.
        staging=QUAL/f'{out.name}_d65'
        staging.mkdir()
        nodes=[all_roles[k] for k in keys]
        m.materialize(qualifier,dict(nodes=nodes,edges=[],anchors={},unique_XNAS_state_dates=len(nodes)),
                      x['independent_monthly_anchor_bits'],staging)
        idx=readj(staging/'index.json')
        bydate={z['date']:z for z in idx['dates']}
        meta={}
        with np.load(staging/'rosters.npz',allow_pickle=False) as a:
            p.require(np.array_equal(a['native'],ref_native),'NEW_QUAL_NATIVE_AXIS_DRIFT')
            aa=a['date'].tolist()
            indices=[]
            for k,n in zip(keys,nodes,strict=True):
                day=n['date_key']
                ix=aa.index(day); indices.append(ix)
                census={c:bydate[day]['counts'].get(c,0) for c in ('ELIGIBLE','UNKNOWN','EXCLUDED')}
                if k[8:] in mm or k.startswith('DELAYED:'):
                    period=k.split(':')[1]
                    if period in mm:
                        lane='next_session' if k.startswith('DELAYED:') else 'month_end'
                        for state,value in [('eligible',1),('unknown',2)]:
                            flags=np.unpackbits(checked[lane+'_'+state][mm[period]],bitorder='little')[:len(reorder)][reorder]
                            p.require(np.array_equal(a['state'][ix]==value,flags),'A66_PER_NATIVE_CENSUS_DRIFT:'+k)
                meta[k]=dict(node=n,census=census)
            register(out,meta,{k:a[k][indices] for k in LANES},idx['reason_codes'])
    p.require(len(sources)==456 and set(sources)==set(all_roles),'FULL_QUALIFICATION_DATE_INDEX')
    save(QUAL/'READY.json',dict(nodes=sources,parts=commits,axis=pin(QUAL/'axis.npz'),pid=os.getpid(),
                              real_factors=0,source_reopens=0))
    print(p.wire(dict(phase='QUALIFICATION_READY',pid=os.getpid(),dates=456,added=len(order))).decode().strip(),flush=True)


def prepare_wave(months, root):
    root.mkdir(exist_ok=True)
    out=root/'prepared'
    out.mkdir()
    rd=p.Reader(out)
    registry=readj(QUAL/'READY.json')
    required=sorted({*(k for period in months for k in DETAIL['months'][period]['history']),
                     *('DELAYED:'+period for period in months)})
    entries=registry['nodes']
    parts=sorted({entries[key]['part'] for key in required})
    refs={part:readj(QUAL/part/'COMMIT.json') for part in parts}
    codes={name:i for i,name in enumerate(sorted(set().union(*(set(r['reason_codes']) for r in refs.values()))))}
    states={'EXCLUDED':0,'ELIGIBLE':1,'UNKNOWN':2}
    axes=rd.take(QUAL/'axis.npz',registry['axis'],'owned_qualification')
    with np.load(io.BytesIO(axes),allow_pickle=False) as a:
        arrays={k:a[k] for k in ('native','master_line')}
    arrays['keys']=np.asarray(required)
    rows={}
    for part,ref in refs.items():
        archive=rd.take(QUAL/part/'raster.npz',ref['raster'],'owned_qualification')
        mapping=np.empty(len(ref['reason_codes']),dtype=np.uint8)
        for label,i in ref['reason_codes'].items():
            mapping[i]=codes[label]
        with np.load(io.BytesIO(archive),allow_pickle=False) as data:
            p.require(data['keys'].tolist()==ref['keys'],'QUALIFICATION_ORDER_DRIFT')
            lanes={k:data[k] for k in LANES}
            for key in required:
                location=entries[key]
                if location['part']==part:
                    i=location['index']
                    p.require(ref['keys'][i]==key,'QUALIFICATION_NODE_INDEX_DRIFT')
                    rows[key]={k:(mapping[v[i]] if k=='reason' else v[i].copy()) for k,v in lanes.items()}
    meta={}
    for key in required:
        source=entries[key]
        census={k:int(np.count_nonzero(rows[key]['state']==v)) for k,v in states.items()}
        p.require(census==source['census'],'QUALIFICATION_CENSUS_DRIFT')
        meta[key]=dict(node=source['node'],census=census,roles=[],source=source['part'])
    arrays.update({lane:np.stack([rows[k][lane] for k in required]) for lane in LANES})
    counts={period:DETAIL['months'][period]['task']['planned_keys'] for period in months}
    pops={period:[int(n) for n in arrays['native'][rows['DELAYED:'+period]['state']==1]] for period in months}
    p.MONTHS=months
    want,dtos=p.histories(DETAIL,pops,meta,arrays)
    np.savez_compressed(out/'WAVE_RASTER.npz',**arrays)
    del rows, arrays
    gc.collect()
    _,_,witness=p.modules()
    proof=p.build_witnesses(out,rd,witness,want,meta)
    for period,dto in dtos.items():
        save(out/f'{period}.dto.json',dto)
    save(out/'WAVE_NODES.json',dict(nodes=meta,reason_codes=codes,state_codes=states))
    save(out/'PREPARATION_RESULT.json',dict(proof=proof,resources=limits(out),original_financial_source_reads=0,
                                           inputs=[e for e in rd.entries if e['event']=='VERIFIED']))
    members={f.name:pin(f) for f in out.iterdir() if f.is_file()}
    save(out/'READY.json',dict(status='PREPARED_INPUT_ONLY_AWAITING_STAGE_ACCEPTANCE',months=months,
                              keys_prespecified=sum(counts.values()),samples_prespecified=48*len(months),members=members))


def compressed_writer(name,obj):
    from typed import pack
    from runtime import fsync_dir
    base=w.OUT/name[0]
    base.mkdir(exist_ok=True)
    dst=base/(name[1]+'.gz')
    tmp=dst.with_suffix('.pending')
    p.require(not dst.exists(),'NO_COMMITTED_OVERRIDE')
    encoder=json.JSONEncoder(ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)
    with tmp.open('xb') as f:
        with gzip.GzipFile(fileobj=f,mode='wb',compresslevel=4,mtime=0) as gz:
            buffer=bytearray()
            for token in encoder.iterencode(pack(obj)):
                buffer.extend(token.encode())
                if len(buffer)>=256<<10:
                    limits(w.OUT)
                    gz.write(buffer)
                    buffer.clear()
            gz.write(buffer+b'\n')
        f.flush()
        os.fsync(f.fileno())
    limits(w.OUT)
    ref=pin(tmp)
    os.replace(tmp,dst)
    fsync_dir(base)
    return ref


def compressed_member(path,ref):
    b=path.with_suffix(path.suffix+'.gz').read_bytes()
    p.require(len(b)==ref['bytes'] and p.sha(b)==ref['sha256'],'COMPRESSED_MEMBER_DIGEST')
    return w.unpack(json.loads(gzip.decompress(b)))


def configure(months,root):
    import inspect
    w.MONTHS=months
    w.PREP=root/'prepared'
    w.OUT=root/'calculation'
    w.TOTAL={period:DETAIL['months'][period]['task']['planned_keys'] for period in months}
    w.out_write=compressed_writer
    w.member=compressed_member
    for name,needle,replacement in (
        ('ctx',"ready['keys_prespecified']==10328 and ready['samples_prespecified']==96",
               "ready['keys_prespecified']==sum(TOTAL.values()) and ready['samples_prespecified']==48*len(MONTHS)"),
        ('expected','rows=96,pid=','rows=48*len(MONTHS),pid='),
        ('compute','rows=10328,pid=','rows=sum(TOTAL.values()),pid=')):
        original=inspect.getsource(getattr(w,name))
        unchanged=original.count(needle)==1
        p.require(unchanged,'FROZEN_WAVE_PARAMETER_SITE_CHANGED:'+name)
        exec(compile(original.replace(needle,replacement),w.__file__,'exec'),vars(w))


def run():
    import fcntl
    RUNS.mkdir(exist_ok=True)
    with (HERE/'worker.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        def launch(args,done,log):
            if done.exists():
                return
            start=time.monotonic()
            with log.open('xb') as f:
                child=subprocess.Popen([sys.executable,'-B',__file__,*args],cwd=HERE,stdout=f,stderr=subprocess.STDOUT)
                note=dict(stage=args,pid=child.pid,log=str(log))
                print(json.dumps(note),flush=True)
                code=child.wait()
            note.update(exit=code,seconds=round(time.monotonic()-start,3),disk_free=shutil.disk_usage(HERE).free)
            with (HERE/'NATIVE.jsonl').open('ab') as ledger:
                ledger.write(p.wire(note)); ledger.flush(); os.fsync(ledger.fileno())
            print(json.dumps(note),flush=True)
            p.require(code==0 and done.is_file(),'NATIVE_PHASE_INCOMPLETE:'+str(args))
        launch(['qualify'],QUAL/'READY.json',HERE/'qualification.log')
        completed=0
        for wave in WAVES:
            months=tuple(wave)
            tag=months[0]+'_'+months[-1]
            root=RUNS/tag
            root.mkdir(exist_ok=True)
            p.require(shutil.disk_usage(root).free>=RESERVE+(256<<20),'DISK_LIMIT_BEFORE_WAVE:'+tag)
            launch(['prepare',*months],root/'prepared/READY.json',root/'prepare.log')
            for stage,marker in [('expected','EXPECTED_READY.json'),('compute','COMPUTE_COMMIT.json'),('check','COMPARISON_READY.json')]:
                launch([stage,*months],root/'calculation'/marker,root/(stage+'.log'))
            result=readj(root/'calculation/COMPARISON_READY.json')
            p.require(result['status']=='CHECKED' and not result['differences'] and set(result['report'])==set(months),
                      'COMPARISON_FAILED:'+tag)
            completed+=sum(d['rows'] for d in result['report'].values())
            print(json.dumps(dict(months=months,checked_keys=completed,states=result['report']),ensure_ascii=False),flush=True)
        p.require(completed==963836,'ALL_189_MONTHS_REQUIRED')
        save(HERE/'READY.json',dict(months=NEXT,keys_checked=completed,fixed_samples=48*len(NEXT),effects=False))


def main():
    stage=sys.argv[1]
    if stage=='run':
        run()
    elif stage=='qualify':
        qualifications()
    else:
        months=tuple(sys.argv[2:])
        p.require(list(months) in WAVES,'PREDECLARED_ROLLING_MONTHS_ONLY')
        root=RUNS/(months[0]+'_'+months[-1])
        if stage=='prepare':
            prepare_wave(months,root)
        else:
            configure(months,root)
            w.OUT.mkdir(exist_ok=True)
            {'expected':w.expected,'compute':w.compute,'check':w.check}[stage]()
            limits(root)


if __name__=='__main__':
    main()
