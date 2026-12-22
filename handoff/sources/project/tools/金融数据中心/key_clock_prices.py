"""Observe presence of original prices in each vintage for all historical decision and observation sessions."""
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile
import csv,gzip,io,sys
from center import M,check,read,guard,sha,external_output_lock
from evidence import save_new
from governance import WORK,SNAP
from normalize import connect
from symbol_sources import archives
from session_replay import CAL
from key_clock_alignment import REPORT as CLOCK,POLICY as BASE,inputs

SCRIPT=Path(__file__)
OUT=WORK/'观察与判定日原始报价'/sha(SCRIPT)[:16]/CLOCK.parents[2].name
POLICY=dict(BASE,目标='用旧、新两份原始行情分别查观察日是否有数据，以及次一交易日变化。以实际原始快照为准，不补价。',
 输入='冻结两份 stocks、同版 tickers，交易日历与原始键、已核对的首批日期和资格。只查 stocks，不以其他市场或证券替代。',
 判断规则='按各版本自身永久号和唯一代码关联，0 未见，1 有行且成交量非零，2 有行但成交量零，3 有行且成交量空。无证券主档另列。非零不说明可交易。',
 输出='各证券观测行和成交量状态向量、两版本文件绑定、同版证券主档、下一交易日另列。',
 独立验收='以标准分区与旧版行情逐一回查问题记录和所有月末切换。观察日和判定日分别对齐，不得把下一日数据算入当日。',
 完成条件='行情原件全部读取，日历内每个代码和日期唯一。只作缺口调查，不认定历史可见或投资资格。')
def setup():
    cfg,_,bound=inputs()
    check(sha(CLOCK)=='5ed34e8b29a163b0b4289a82ba16ce0d0233725020d09a965754bd3df4efe7cb'
         and read(CLOCK)['binding']==sha(CLOCK.parents[1]/'依据.json') and read(CLOCK.parents[1]/'依据.json')==bound
         and all(sha(CLOCK.parent/n)==h for n,h in read(CLOCK)['files'].items()),'交易时点')
    pairs={v:{t:archives(t)[v] for t in ('stocks','tickers')} for v in ('base','snapshot')}
    with gzip.open(CAL,'rt') as f:
        days=[r['session_date'] for r in csv.DictReader(f) if r['session_date']>='2015-01-01']
    days=days[:2767]
    check(len(days)==2767 and days[-1]=='2026-01-02' and days==sorted(set(days)),'日历范围')
    return cfg,dict(program=sha(SCRIPT),rule=POLICY,clock=sha(CLOCK),calendar=sha(CAL),days=days,pairs=pairs,
                    version=cfg['version'],plan=cfg['plan'],eligible=False)

def unpack(ref,t):
    p=Path(ref['path'])
    check(sha(p)==ref['digest'],'来源 '+t)
    with ZipFile(p) as z:
        member,=z.namelist()
        with z.open(member) as f:
            rows=csv.reader(io.TextIOWrapper(f,newline='',encoding='utf-8-sig'),strict=True)
            check(next(rows)==read(SNAP)[t]['fields'],'列 '+t)
            yield from rows
    check(sha(p)==ref['digest'],'文件变化 '+t)

def read_origins(ref,days,folder):
    master={};names=set()
    for role,n,t,*_ in unpack(ref['tickers'],'tickers'):
        if role=='stocks':
            check(t not in master and n not in names and t and n,'主档唯一性')
            master[t]=n
            names.add(n)
    index={d:i for i,d in enumerate(days)}
    data={t:bytearray(len(days)) for t in master}
    missing=Counter()
    count=0
    for total,r in enumerate(unpack(ref['stocks'],'stocks'),1):
        t,d,_,_,_,_,v,_,_,_=r
        if t not in data:
            missing[t]+=1
            continue
        j=index.get(d)
        if j is None:continue
        if data[t][j]:raise ValueError('重复行情')
        data[t][j]=3 if not v else 2 if float(v)==0 else 1
        count+=1
    check(sum(len(days)-arr.count(0) for arr in data.values())==count,'行情位数')
    path=folder/'原始日历.bin'
    mapping=folder/'原始代码.csv'
    with path.open('xb') as f,mapping.open('x',newline='') as m:
        w=csv.writer(m)
        w.writerow(['permaticker','ticker','offset'])
        for k,n in sorted(master.items(),key=lambda x:int(x[1])):
            w.writerow([n,k,f.tell()])
            f.write(data[k])
    return dict(rows=total,tickers=len(master),sessions=len(days),matched=count,unmapped=dict(missing),
                files={p.name:sha(p) for p in (path,mapping)})

def run(keys):
    guard(OUT,4<<30)
    _,cfg=setup()
    OUT.mkdir(exist_ok=True,parents=True)
    mark=save_new(OUT/'范围.json',cfg)
    for k in keys:
        check(k in cfg['pairs'],'版本')
        folder=OUT/k
        if not folder.exists():
            with TemporaryDirectory(dir=OUT) as tmp:
                p=Path(tmp)
                stats=read_origins(cfg['pairs'][k],cfg['days'],p)
                save_new(p/'回执.json',dict(binding=mark,stats=stats,eligible=False))
                p.rename(folder)
        receipt=read(folder/'回执.json')
        check(receipt['binding']==mark and all(sha(folder/n)==v for n,v in receipt['stats']['files'].items()),'回读')
        print(k,sha(folder/'回执.json'),str(receipt['stats'])[:220],flush=True)

if __name__=='__main__':
    with external_output_lock(M/'观察与判定日原包.lock'):
        run(sys.argv[1:] or ['base','snapshot'])
