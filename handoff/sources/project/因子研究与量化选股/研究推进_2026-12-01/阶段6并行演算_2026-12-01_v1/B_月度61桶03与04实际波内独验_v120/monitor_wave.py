"""Watch the single adopted A106 wave and collect B118 receipts without opening data."""
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import time

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
CTL=NUM.parents[1]/'中控/新中控接手_2026-12-01'
A104=NUM/'A_MONTH61后续波次通用运行与03_04准备_v104'
B118=NUM/'B_MONTH61波内年度票据自动独验接入_v118'
INDEX=CTL/'A106月度61桶03与04全16年实际演算放行索引_v1.json'
HASH='04789395ecf3fb3d9f00c949b533f6aec1479b93b4a63de29a60cf425076cf77'
SLOTS=tuple(f'{b:02}_{y}' for y in range(2010,2026) for b in (3,4))
CAPS=dict(encoded=32*2**20,arrow=256*2**20,control=64*2**20,rss=2**30,output=64*2**20)

def require(ok,why):
    if not ok:
        raise ValueError(why)

def ref(path,data):
    return dict(path=str(path),bytes=len(data),sha256=sha256(data).hexdigest())

def read(path,cap=2**20):
    require(path==path.resolve() and path.stat().st_size<=cap,'MONITOR_CONTROL_PATH_AND_BYTES')
    with path.open('rb') as f:
        data=f.read(cap+1)
    require(0<len(data)<=cap,'MONITOR_CONTROL_BYTES')
    return json.loads(data),ref(path,data)

def save(name,value):
    path=HERE/name
    raw=(json.dumps(value,sort_keys=True,ensure_ascii=False,indent=2)+'\n').encode()
    with path.open('xb') as f:
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())
    return ref(path,raw)

def emit(**record):
    line=json.dumps(record,ensure_ascii=False,sort_keys=True)
    with (HERE/'wave_events.ndjson').open('a',encoding='utf-8') as f:
        f.write(line+'\n')
        f.flush()
        os.fsync(f.fileno())
    print(line,flush=True)

def comparison_summary(dest,slot,end):
    y=int(slot.split('_')[1])
    t,tref=read(end)
    if t['status']!='VERIFIED':
        return dict(slot=slot,terminal=tref,status=t['status'],native_exit=t.get('native_comparison_exit'),error=t.get('exception'))
    start,sref=read(dest/f'{slot}_start.json')
    require(t['start']==sref and t['ticket']==start['ticket'] and t['native_comparison_exit']==0
            and t['pid']==start['pid'] and start['entire_wave']['sha256']==HASH,'B118_EXACT_NATIVE_RECEIPT_CHAIN')
    rpath=Path(t['result']['path'])
    require(rpath.parent.parent==dest and rpath.name=='result.json','OWN_B118_RESULT')
    r,rref=read(rpath,CAPS['output'])
    require(rref==t['result'] and r['status']=='PASS_A97_SCOPED_ANNUAL_RESULT' and str(y) in r['years']
            and r['pid']==t['pid'] and r['readset_sha256']==t['ticket']['sha256']
            and r['raw_market_opens']==r['A73_quote_payload_opens']==r['not_released_results_opened']==r['labels_or_effects']==0,
            'B118_INDEPENDENT_NUMERIC_EXIT')
    answer=r['years'][str(y)]
    budget=r['real_output_and_oracle_budget']
    require(answer['differences']==dict(structure=0,sample=0) and answer['sample_keys']==1464
            and budget['current_payload']<=CAPS['encoded'] and budget['arrow']<=CAPS['arrow']
            and r['metered_control_bytes']<=CAPS['control'] and r['peak_rss_bytes']<=CAPS['rss'],
            'B118_DIFFERENCES_OR_RESOURCE')
    return dict(slot=slot,status='VERIFIED',start=sref,terminal=tref,result=rref,
                ticket=t['ticket'],native_exit=0,pid=t['pid'],full_keys=answer['full_keys'],
                sample_keys=answer['sample_keys'],diff=answer['differences'],max_abs_error=answer['max_abs_error'],
                budget=budget,control_bytes=r['metered_control_bytes'],peak_rss=r['peak_rss_bytes'])

def main():
    r,idx=read(INDEX)
    require((idx['bytes'],idx['sha256'])==(15536,HASH) and r['archive']=='a104_b03_b04_2010_2025'
            and len(r['releases'])==len(SLOTS) and r['comparison']['max_parallel']==1
            and r['comparison']['automatic_numeric_comparison_authorized'] is True
            and r['effect_authorized'] is r['comparison']['efficacy'] is False and r['keys']==886452
            and r['samples']==46848,'EXACT_APPROVED_A106_WAVE')
    work=A104/'runs'/r['archive']
    dest=B118/f"wave_{r['archive']}"
    require(work==work.resolve() and dest==dest.resolve(),'CANONICAL_WAVE_ROOTS')
    step=0
    seen=set()
    collected={}
    with (HERE/'wave_events.ndjson').open('x',encoding='utf-8'):
        pass
    emit(event='MONITOR_START',pid=os.getpid(),root_index=idx,scope=len(SLOTS),effects=False)
    while True:
        tickets={slot for slot in SLOTS if (work/f'job_{slot}'/'comparison_ticket.json').is_file()}
        new=sorted(tickets-seen)
        if new:
            step+=1
            log=HERE/f'drain_{step:02}.log'
            cmd=[sys.executable,'-B','-u',str(B118/'handoff.py'),'--drain',str(INDEX),HASH]
            with log.open('xb') as f:
                child=subprocess.Popen(cmd,stdout=f,stderr=subprocess.STDOUT)
                emit(event='DRAIN_START',sequence=step,pid=child.pid,initial_tickets=new,log=str(log))
                code=child.wait()
            seen.update(new)
            emit(event='DRAIN_EXIT',sequence=step,pid=child.pid,exit=code,log=str(log))
        for slot in SLOTS:
            p=dest/f'{slot}_end.json'
            if slot not in collected and p.is_file():
                try:
                    record=comparison_summary(dest,slot,p)
                except (KeyError,ValueError,OSError) as e:
                    record=dict(slot=slot,status='LOCAL_RECEIPT_CHECK_FAILED',error=repr(e))
                collected[slot]=record
                entry=save(f'{slot}_checked.json',record)
                emit(event='ANNUAL_RECEIPT',slot=slot,status=record['status'],
                     keys=record.get('full_keys'),samples=record.get('sample_keys'),result=entry)
        terminal=work/'production_summary.json'
        if terminal.is_file() and (work/'RESULT_READY.json').is_file():
            final_tickets={slot for slot in SLOTS if (work/f'job_{slot}'/'comparison_ticket.json').is_file()}
            if not final_tickets<=seen:
                continue
            product,product_ref=read(terminal)
            break
        time.sleep(5)
    ok=[r for r in collected.values() if r['status']=='VERIFIED']
    missing=[slot for slot in SLOTS if slot not in collected]
    failed=[r for r in collected.values() if r['status']!='VERIFIED']
    success=len(ok)==32 and sum(r['full_keys'] for r in ok)==886452 and sum(r['sample_keys'] for r in ok)==46848
    result=save('wave_comparison_summary.json',dict(status='B120_COMPLETE_PASS' if success else 'B120_PARTIAL_OR_FAILED_RETAINED',
         root_index=idx,production_terminal=product_ref,production_status=product['status'],results=ok,
         failed=failed,missing=missing,verified=len(ok),available_tickets=len(final_tickets),
         total_verified_keys=sum(r['full_keys'] for r in ok),total_verified_samples=sum(r['sample_keys'] for r in ok),
         monitor_payload_reads=0,effects=False))
    emit(event='MONITOR_EXIT',pid=os.getpid(),exit=int(not success),summary=result,verified=len(ok),missing=missing)
    return int(not success)

if __name__=='__main__':
    raise SystemExit(main())
