"""Fetch missing daily evidence for frozen primary top-20 dates. No private symbols in requests."""
from collections import defaultdict,Counter
from pathlib import Path
from tempfile import TemporaryDirectory
import argparse
from center import M,sha,read,write,guard,check,external_output_lock
from trial_v32 import task_check,csvfile,record
from event_history import tape
from event_tape import ROOT
from verify_trial_v32 import rows
from verify_volume_venue_v321 import REPORT as SOURCE,OUT as START,read_day

CODE=Path(__file__).resolve()
OUT=START/('补件-'+sha(CODE)[:12])
REPORT=OUT/'前20补件核对.json'
BINDING='005f62f8b2876871e9618ba741ee498304c4b0568816c4487dd7000b17e9c3df'


def requested():
    check(sha(SOURCE)==BINDING and not read(SOURCE)['returns_read'],'source')
    f=START/'前20报送核对.csv'
    check(sha(f)==read(SOURCE)['files'][f.name],'previous')
    queue=defaultdict(list)
    for r in rows(f):
        if r['核查范围']!='未取':continue
        day=r['日期']
        queue[day,'FNSQ' if day<'2018-08-01' else 'CNMS'].append(r)
    check(len(queue)==212 and sum(map(len,queue.values()))==237,'priority population')
    return sorted(queue.items(),key=lambda x:(-sum(int(r['前20引用次数']) for r in x[1]),x[0]))


def process(limit):
    guard(OUT,4<<30)
    guard(ROOT,4<<30)
    task_check()
    todo=requested()
    budget=[limit]
    labels={}
    details=[]
    for (day,feed),targets in todo:
        data=tape(day,feed,budget)
        if data is None:continue
        receipt,values=data
        path=Path(receipt['source']['path'])
        ref,hits=read_day(path,[r['主档代码线索'] for r in targets])
        labels[path.name]=ref
        for r in targets:
            t=r['主档代码线索']
            item=values.get(t)
            verify=[item['line'],item['raw'][4],item['raw'][5]] if item else None
            check(hits.get(t)==verify,'primary row')
            status='同码正量' if item and item['positive'] else '同码零量' if item else '所查报送未见同码'
            details.append([r['永久编号'],t,day,r['前20引用次数'],r['Kibot状态'],status,feed,
                            path.name,*(verify or ['','','']),receipt['source']['url'],receipt['source']['at']])
        if len(labels)%20==0:print(len(labels),len(details),flush=True)
    print('verified dates',len(labels),'of',len(todo),'attempted',limit-budget[0],flush=True)
    if len(labels)!=len(todo):return
    check(len(details)==len({(r[0],r[2]) for r in details})==237,'keys')
    with TemporaryDirectory(dir=START) as td:
        tmp=Path(td)/'out'
        tmp.mkdir()
        f=tmp/'新增逐行依据.csv'
        csvfile(f,['永久编号 主档代码线索 日期 前20引用次数 Kibot状态 监管同码状态 范围 文件 行号 报送量 设施 来源 收件UTC'.split()]+details)
        proof=dict(code=sha(CODE),source=BINDING,sources=labels,files={f.name:sha(f)},total=dict(Counter(r[5] for r in details)),
                    grade='C',returns_read=False,formal=False,
                    scope='仅 FNSQ 或 CNMS 同码线索，不代替历史身份或全市场成交量。保留无报送、未核及过期记录。')
        write(tmp/REPORT.name,proof)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==proof and sha(OUT/f.name)==proof['files'][f.name],'readback')
        with external_output_lock(M/'V3.2.lock'):record('04',REPORT)
        print(REPORT,sha(REPORT),proof['total'])


if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--fetch-limit',type=int,default=0,choices=range(213))
    with external_output_lock(M/'V3.2监管成交量.lock'):
        process(parser.parse_args().fetch_limit)
