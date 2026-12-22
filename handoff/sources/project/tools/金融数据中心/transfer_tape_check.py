"""Verify NMS/ORF records straight from raw bytes, independent of the CSV report extractor."""
import argparse
from pathlib import Path
from decimal import Decimal
from collections import Counter,defaultdict
from center import M,V,check,guard,sha,read,external_output_lock
from governance import WORK,RULE,PLAN
from evidence import save_new
from event_tape import ROOT
from transfer_tape import OUT as COLLECT,POLICY as BASE
from transfer_opening import OUT as SRC
from transfer_opening_check import OUT as REPLAY
from session_replay import CAL
from event_history_check import load_index
SCRIPT=Path(__file__)
OUT=WORK/'转板报送独立复核'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='逐段从源文件独立解析交易报送的准确日期、符号、原行和数值，为转板判断及新增记录追溯提供独立凭据。',
    判断规则='CNMS 只作合并场外报送中的挂牌证券证据，FORF 单列。不得忽略小数，不将交易通道当上市交易所，成交额外推及无交易推论均禁止。',
    核验依据='交易所实际新增行及原始转场线索生成独立队列。原始日报字节、目标签名及原始物理行、头尾。')
def rebuild():
    f=REPLAY/'独立核验.json'
    check(sha(f)=='2d0e666512b2580abbd2f92c91263721200994faccfe80fa14eb8c52bb4f0d26' and
        sha(REPLAY/'范围.json')==read(f)['binding'] and read(REPLAY/'范围.json')['program']==sha(SCRIPT.with_name('transfer_opening_check.py'))
        and sha(SRC/'转板核验.json')==read(REPLAY/'范围.json')['source'],'转板复核')
    for k,h in read(f)['refs'].items():check(sha(REPLAY/k)==h,'原始定位')
    for k,h in read(SRC/'转板核验.json')['refs'].items():check(sha(SRC/(k+'.json'))==h,'转板来源')
    _,days,_=load_index()
    q=defaultdict(set);batch={}
    def schedule(d,venue,group,codes):
        key=d+venue
        batch[key]=min(batch.get(key,5),group)
        q[key].update(codes)
    tags={(v['ticker'],v['date']):v for v in read(SRC/'转板领先.json')}
    for r in read(REPLAY/'首日边界.json'):
        if r['destination'][1]=='OTC':continue
        t,d=r['ticker'],r['date']
        first=r['versions']['snapshot']['identity']['first']
        for day in days[days.index(d):days.index(first)]:
            if day<'2018-08-01':continue
            aliases=tags[t,d]['aliases']
            if d[:4]>='2024':schedule(day,'FORF',1,aliases)
            schedule(day,'CNMS',1 if d[:4]>='2024' else 2 if d==day else 4,aliases)
    for v in read(SRC/'实际新增.json'):
        if set(v['observed'])&{'stocks','funds'} and v['candidates']:continue
        schedule(v['date'],'CNMS',3,{v['ticker'],*v['alternatives']})
    return {k:dict(day=k[:10],feed=k[10:],batch=batch[k],symbols=sorted(v)) for k,v in q.items()}
def parse(key,v,meta):
    ymd=key[:10].replace('-','')
    market=key[10:]
    path=ROOT/(market+'shvol'+ymd+'.txt')
    inf=path.with_suffix('.json')
    src=meta['source']
    check(sha(path)==src['sha256'] and str(path)==src['path'] and sha(inf)==meta['meta'] and src==read(inf)
        and src['url']=='https://cdn.finra.org/equity/regsho/daily/'+path.name,'原始监管文件')
    lines=path.read_bytes().splitlines()
    check(lines[0]==b'Date|Symbol|ShortVolume|ShortExemptVolume|TotalVolume|Market' and int(lines[-1])==len(lines)-2==meta['lines'],'格式')
    wanted={s.encode('ascii') for s in v['symbols']}
    sample={s:None for s in v['symbols']}
    prefix=ymd.encode('ascii')
    seen=set()
    for i,raw in enumerate(lines[1:-1],2):
        dt,s,short,exempt,total,m=raw.split(b'|')
        check(dt==prefix and s not in seen and s and bool(m) and (m==b'O')==(market=='FORF'),'市场和日行 '+key)
        seen.add(s)
        if s in wanted:
            fields=raw.decode('ascii').split('|')
            a,b,c=map(Decimal,fields[2:5])
            check(min(a,b,c)>=0 and all(x.is_finite() for x in (a,b,c)),'数值')
            sample[s.decode('ascii')]=dict(line=i,raw=fields,positive=c>0)
    return sample
def run(batch):
    guard(OUT,2<<30)
    tasks=read(COLLECT/'任务.json')
    check(tasks['program']==sha(SCRIPT.with_name('transfer_tape.py')) and tasks['source']==sha(SRC/'转板核验.json')
         and tasks['version']==RULE and tasks['snapshot']==V and tasks['plan']==sha(PLAN) and tasks['queue']==rebuild(),'取证分母')
    index=COLLECT/('分段'+str(batch)+'.json')
    report=read(index)
    check(report['binding']==sha(COLLECT/'任务.json') and set(report['items'])=={k for k,v in tasks['queue'].items() if v['batch']==batch},'分段范围')
    samples=[];counts=Counter()
    for key,h in report['items'].items():
        f=COLLECT/'逐日'/(key+'.json')
        entry=read(f)
        check(sha(f)==h and entry['binding']==report['binding'],'逐日')
        data=parse(key,tasks['queue'][key],entry['meta'])
        check(data==entry['hits'],'目标差异')
        counts['files']+=1
        counts['lines']+=entry['meta']['lines']
        for s,a in data.items():
            counts['targets']+=1
            code='NONE' if not a else 'POSITIVE' if a['positive'] else 'ZERO'
            counts[code]+=1
            samples.append([key,s,code,a['line'] if a else None,a['raw'][4] if a else None])
    folder=OUT/str(batch)
    folder.mkdir(parents=True,exist_ok=True)
    result=dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,batch=batch,binding=report['binding'],
        source=sha(index),population=sha(REPLAY/'独立核验.json'),stats=dict(counts),records=save_new(folder/'独立报送.json',samples),eligible=False)
    path=folder/'回查.json'
    print(path,save_new(path,result),counts)
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('batch',type=int,choices=range(1,5))
    with external_output_lock(M/'转板报送复核.lock'):run(p.parse_args().batch)
