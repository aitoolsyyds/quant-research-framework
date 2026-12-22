"""Reverse replay from public files, preserving channels and the full frozen keyset."""
from collections import defaultdict, Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from decimal import Decimal
from center import check,read,write,M,guard,sha,external_output_lock
from trial_v32 import record,task_check
from verify_trial_v32 import rows
from history_tape_join_v321 import REPORT,OUT,H,FIN,CODE as PRODUCER
from event_tape import HEAD,URL
import csv,time
CODE=Path(__file__).resolve()
PROOF=OUT/('独立核对-'+sha(CODE)[:12]+'.json')

def run():
    task_check()
    check(sha(REPORT)=='cb0f0e45d8b71fbccb4aac30209fc8a3fdbcc3dbb11fd19e6fffd63943d85713','source')
    doc=read(REPORT)
    check(sha(PRODUCER)==doc['code'] and not doc['returns_read'],'producer')
    for k,v in doc['pins'].items():check(sha(Path(k))==v,'input')
    for n,v in doc['files'].items():check(sha(OUT/n)==v,'output')
    base=rows(H.parent/'同码报送逐日核对.csv')
    current=rows(OUT/'逐日分场所.csv')
    def key(r):return (r['日期'].replace('-',''),r['主档代码线索'])
    orig={key(r):r for r in base}
    check(len(orig)==len(base)==len(current)==26525 and set(orig)=={key(r) for r in current},'key loss')
    index=defaultdict(set)
    observed=defaultdict(set)
    source_lines=set()
    total=0
    for n,(digest,h,when,length) in doc['feeds'].items():
        p=FIN/n
        stamp=p.with_suffix('.json')
        meta=read(stamp)
        check(sha(p)==digest==meta['sha256'] and sha(stamp)==h and meta['url']==URL+n and meta['at']==when,'file')
        day=n[-12:-4]
        index[day].add(n[:4])
        targets=set()
        with p.open(encoding='ascii') as f:
            check(f.readline().rstrip().split('|')==HEAD,'header')
            for line_no in range(2,length+2):
                d,t,a,b,v,venue=f.readline().rstrip().split('|')
                check(d==day and t not in targets,'day or duplicate')
                targets.add(t)
                if (d,t) not in orig:continue
                if Decimal(v)>0:
                    observed[d,t].add(n[:4])
                    source_lines.add((d,t,n,str(line_no),v,venue,when,orig[d,t]['永久编号']))
            check(int(f.readline())==length and not f.read().strip(),'footer')
        total+=length
    links=rows(OUT/'逐行出处.csv')
    check(len(source_lines)==len(links) and source_lines=={(r['日期'].replace('-',''),r['代码'],r['原件'],r['原始行号'],r['同码报送量'],r['设施'],r['收件时间'],r['永久编号']) for r in links},'evidence')
    counter=Counter()
    status=Counter()
    missing=set()
    for x in current:
        d,t=key(x)
        before=orig[d,t]
        fields='永久编号 前20引用次数 Kibot状态'.split()
        check(all(x[k]==before[k] for k in fields) and x['原状态']==before['监管同码状态'] and x['原核查范围']==before['核查范围'],'immutable')
        prior=set(before['核查范围'].split(','))
        active=index[d]&{'FNSQ','CNMS','FNYX'}
        new=observed[d,t]&active
        seen_before=prior&active
        check(x['现有日表']==(','.join(sorted(index[d])) or '未取'),'inventory')
        check(x['新覆盖']==str(int(bool(active) and not seen_before)) and x['新增上市同码线索']==str(int(bool(new) and not (new&prior))),'delta')
        expected='未覆盖' if not active else '同码正量' if new else '未检出'
        otc='未覆盖' if 'FORF' not in index[d] else '同码正量' if 'FORF' in observed[d,t] else '未检出'
        check(x['上市证券报送']==expected and x['场外证券报送']==otc,'category')
        if not active:missing.add(d)
        for subset in ['all']+(['top'] if int(x['前20引用次数']) else []):
            status[subset+expected]+=1
            if otc=='同码正量':status[subset+'OTC']+=1
        if x['新覆盖']=='1':counter['coverage']+=1
        if x['新增上市同码线索']=='1':counter['added']+=1
    check(rows(OUT/'新增同码正量.csv')==[r for r in current if r['新增上市同码线索']=='1'],'delta csv')
    check(counter=={'coverage':3045,'added':89} and status['top同码正量']==22 and status['top未检出']==316
        and status['all同码正量']==274 and status['all未覆盖']==11300 and status['allOTC']==10,'counts')
    return dict(code=sha(CODE),source=sha(REPORT),delta=dict(counter),status=dict(status),remaining_days=len(missing),raw_lines=total,
        days=len(index),files=len(doc['feeds']),evidence=len(links),grade='C',formal=False,returns_read=False)
if __name__=='__main__':
    guard(PROOF)
    with external_output_lock(M/'V3.2.lock'):
        result=run()
        if not PROOF.exists():write(PROOF,result)
        check(read(PROOF)==result,'receipt')
        record('04',PROOF)
        print(PROOF,sha(PROOF),result)
