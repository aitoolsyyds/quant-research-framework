"""Replay FINRA from pinned physical lines, including new-listing dates not in the transfer cohort."""
import argparse,csv
from collections import Counter,defaultdict
from decimal import Decimal
from contextlib import nullcontext
from pathlib import Path
from center import M,V,read,guard,check,sha,external_output_lock
from governance import WORK,RULE,PLAN
from evidence import save_new
from transfer_tape import OUT as FETCH
from transfer_tape_check import parse
from event_tape import ROOT
from event_history import tape
from listing_opening import OUT as PRICE
from listing_opening_check import OUT as PRODUCT
from listing_impact import OUT as PRIOR,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'新增证券成交再核'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='按前序已经冻结的发行及报价线索逐项核对报送。包含实际新增之后、首次报价之前的内部日期。',
    范围='trial 为 2015 至 2025 年试算涉及的 14 个日键。全部采用 all 覆盖 38 个日键。独立于供应商转场事件分组。',
    输入='上市原日、Kibot 原始日线、旧试算及报送原始记录。缺原件时保存已验日期，不能签发该组回执。',
    判断规则='精确日期与当日代码，保留成交数量、通道及原行。总量大于行情源数量时记口径冲突。无报送不据此推断无交易。',
    失败恢复='默认只读既有完整日文件。原队列中的日期只由原入口获取。全段结束后方可在同一锁内另取不在队列的日期。',
    独立验收='分别用严格 CSV 解析与独立字节定位，核对选定代码、空记录、总行数及原文件摘要。')
def verify(scope,limit):
    guard(OUT,2<<30)
    origin=PRIOR/'用途复核.json'
    data=read(origin)
    check(sha(origin)=='b1164016f1e610ee92cd68ace8296d36e5c2ffb48d5edc318306d04b5b652922' and
        read(PRIOR/'范围.json')['program']==sha(SCRIPT.with_name('listing_impact.py')) and
        sha(PRIOR/'逐日线索.json')==data['source'] and sha(PRIOR/'范围.json')==data['binding'],'前序复核')
    check(sha(PRICE/'全量核对.json')==read(PRODUCT/'范围.json')['source'] and sha(PRODUCT/'独立复核.json')==read(PRIOR/'范围.json')['inputs']['product']
        and sha(PRODUCT/'范围.json')==read(PRODUCT/'独立复核.json')['binding'] and
        sha(PRICE/'外部行情.json')==read(PRICE/'全量核对.json')['files']['外部行情.json'],'行情版本')
    raw=read(PRICE/'外部行情.json')['raw']
    wanted=defaultdict(dict)
    for v in read(PRIOR/'逐日线索.json'):
        if scope=='trial' and v['result']=='OUTSIDE_TRIAL':continue
        d,t=v['day'],v['ticker']
        check(t not in wanted[d],'目标重复')
        wanted[d][t]=v
    cfg=FETCH/'任务.json'
    check(sha(cfg)=='bfd93f8f02f6c0fd060b087ff5261449e9c2b35aa4b986b76a26fc7ae6622b5c','队列')
    queue=read(cfg)['queue']
    if limit:check(all((FETCH/('分段'+str(i)+'.json')).exists() for i in range(1,5)),'先由原队列完成各段')
    layer=OUT/scope
    layer.mkdir(parents=True,exist_ok=True)
    manifest=dict(snapshot=V,version=RULE,plan=sha(PLAN),program=sha(SCRIPT),policy=POLICY,source=sha(origin),queue=sha(cfg),
           targets={k:sorted(v) for k,v in wanted.items()},extra=sorted(d for d in wanted if d+'CNMS' not in queue))
    binding=save_new(layer/'范围.json',manifest)
    left=[limit];items={};pending=[];stats=Counter()
    for d,events in sorted(wanted.items()):
        key=d+'CNMS'
        source=ROOT/('CNMSshvol'+d.replace('-','')+'.txt')
        if key in queue:
            file=FETCH/'逐日'/(key+'.json')
            if not file.exists():pending.append(d);continue
            check(read(file)['binding']==manifest['queue'] and read(file)['meta']['source']['sha256']==sha(source),'已取原件')
        if not source.exists() and not limit:pending.append(d);continue
        checked=tape(d,'CNMS',left if key not in queue else [0])
        if checked is None:pending.append(d);continue
        meta,observations=checked
        records=parse(key,dict(symbols=sorted(events)),meta)
        check(records=={t:observations.get(t) for t in events},'独立报送结果')
        result={}
        for t,v in sorted(events.items()):
            reference=raw[t]
            bar=reference['values'][d]
            check(sha(Path(reference['path']))==reference['digest'],'原始行情')
            with Path(reference['path']).open(newline='') as f:
                line=next(row for i,row in enumerate(csv.reader(f),1) if i==bar[0])
            check(line[1:]==bar[1] and line[0]==d[5:7]+'/'+d[-2:]+'/'+d[:4],'行位置')
            hit=records[t]
            volume=Decimal(hit['raw'][4]) if hit else None
            code='NO_REPORT' if not hit else 'ZERO' if not hit['positive'] else 'VOLUME_REVIEW' if volume>Decimal(line[-1]) else 'OBSERVED'
            stats[code]+=1
            result[t]=dict(source=v['event'],candidate=v['candidate'],location=bar[0],quantity=line[-1],receipt=hit,state=code,
                historical_window=v['result'],previous=v['prior_scope'],eligible=False)
        items[d]=save_new(layer/(d+'.json'),dict(binding=binding,origin=meta,checks=result,eligible=False))
    if pending:
        print('待取文件',len(pending),'已核日期',len(items),'首项',pending[0],flush=True)
        return
    check(sum(stats.values())==(14 if scope=='trial' else 38),'分母')
    file=layer/'成交复核.json'
    print(file,save_new(file,dict(binding=binding,days=items,stats=dict(stats),eligible=False)),stats)
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('scope',choices=['trial','all'])
    p.add_argument('--fetch-limit',type=int,default=0)
    args=p.parse_args()
    check(args.fetch_limit>=0,'补取数量')
    with external_output_lock(M/'新增报送复核.lock'):
        with external_output_lock(M/'公开成交参照.lock') if args.fetch_limit else nullcontext():
            verify(args.scope,args.fetch_limit)
