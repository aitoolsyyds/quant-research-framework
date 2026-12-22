"""FINRA, by public file. Positive reports are observations, not a complete market volume."""
import argparse
from collections import defaultdict,Counter
from pathlib import Path
from center import guard,sha,read,check,external_output_lock,M,V
from governance import WORK,PLAN,RULE
from evidence import save_new
from event_history import tape
from event_tape import ROOT,URL
from transfer_opening import OUT as SOURCE,FIRST,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'转板成交报送'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='按交易所新增及转入后至首条报价前的日期取报送原文，识别成交与场所线索。',
    范围='全部转板领先且转入非场外市场、在 2018-08-01 起的观察日期，以及所有 Nasdaq 新增中无同键区间或同键行情的日期。近年八例及相邻交易日优先。',
    业务边界='按报送文件精确名称匹配。仅查 CNMS 合并口径，八例及最近转场另核 ORF。FINRA 文件不是全市场总量。未报送不能证明停牌。',
    输入='转板及实际新增两个分母、监管合并日报及纳入范围的场外报送日报。',
    判断规则='按文件头尾、物理行、代码、市场和当日成交量复核，原件仅取一次。未取得与报送中不存在分列。',
    失败恢复='按紧急、历史转入日、未匹配新增日、完整区间顺序。遇访问异常留痕并停止该路，原件保留。可离线复查任一已完成段。',
    核验依据='https://www.finra.org/finra-data/browse-catalog/short-sale-volume-data/daily-short-sale-volume-files',
    独立验收='对逐份原文独立核字段、时间、位置及空集，必要时对照场外同日记录与当日交易所状态。')
def inputs():
    p=SOURCE/'转板核验.json'
    cfg=read(SOURCE/'范围.json')
    check(sha(p)=='42d9a0324cf4bc484783376be0eda180dc4f5405d4c1a6cd3c98aac69238dac9'
        and sha(SOURCE/'范围.json')==read(p)['binding'] and cfg['program']==sha(SCRIPT.with_name('transfer_opening.py'))
        and cfg['snapshot']==V and cfg['version']==RULE and cfg['plan']==sha(PLAN),'转场范围')
    for name,h in read(p)['refs'].items():check(sha(SOURCE/(name+'.json'))==h,'来源')
    scope=defaultdict(set)
    for d,ts in read(SOURCE/'报送查找.json').items():scope[d,'CNMS'].update(ts)
    order=[set() for _ in range(4)]
    for row in read(SOURCE/'转板领先.json'):
        if row['destination']=='OTC':continue
        for d in row['sessions']:
            if d<FIRST:continue
            check(set(row['aliases'])<=scope[d,'CNMS'],'代码范围')
            if row['date']>='2024':
                scope[d,'FORF'].update(row['aliases'])
                order[0].update({(d,'FORF'),(d,'CNMS')})
            elif d==row['date']:order[1].add((d,'CNMS'))
    for z in read(SOURCE/'实际新增.json'):
        if z['status']=='SAME_KEY_WITH_HINT':continue
        key=z['date'],'CNMS'
        scope[key].update([z['ticker'],*z['alternatives']])
        order[2].add(key)
    order[3].update(scope)
    seen=set();tasks={}
    for i,part in enumerate(order,1):
        for d,k in sorted(part-seen,reverse=True):
            tasks[d+k]=dict(day=d,feed=k,symbols=sorted(scope[d,k]),batch=i)
        seen.update(part)
    check(len(tasks)==len(scope) and all(z['symbols'] for z in tasks.values()),'队列分母')
    return tasks,sha(p)
def run(limit,batches):
    guard(OUT,4<<30)
    tasks,source=inputs()
    (OUT/'逐日').mkdir(parents=True,exist_ok=True)
    cfg=dict(source=source,queue=tasks,snapshot=V,version=RULE,plan=sha(PLAN),program=sha(SCRIPT),policy=POLICY,
        modules={n:sha(SCRIPT.with_name(n+'.py')) for n in ['event_tape','event_history','issuer_basis']})
    binding=save_new(OUT/'任务.json',cfg)
    print('全队列',len(tasks),Counter(v['batch'] for v in tasks.values()),flush=True)
    left=[limit]
    for batch in range(1,batches+1):
        refs={}
        for key,v in tasks.items():
            if v['batch']!=batch:continue
            d=v['day'];k=v['feed'];file=OUT/'逐日'/(key+'.json')
            name=k+'shvol'+d.replace('-','')+'.txt'
            src=ROOT/name
            if not file.exists():
                info=tape(d,k,left)
                if info is None:
                    print('下一项',key,'已完成本段',len(refs),'新增',limit-left[0],flush=True)
                    return
                meta,rows=info
                save_new(file,dict(binding=binding,meta=meta,hits={s:rows.get(s) for s in v['symbols']},eligible=False))
            data=read(file)
            meta=data['meta']
            check(data['binding']==binding and set(data['hits'])==set(v['symbols']) and meta['source']['path']==str(src) and
                meta['source']['url']==URL+name and sha(src)==meta['source']['sha256'] and sha(src.with_suffix('.json'))==meta['meta'],'原始文件')
            refs[key]=sha(file)
            if len(refs)%50==0:print('段',batch,len(refs),'新增',limit-left[0],flush=True)
        check(sha(SCRIPT)==cfg['program'],'程序变化')
        path=OUT/('分段'+str(batch)+'.json')
        print(path,save_new(path,dict(binding=binding,items=refs,eligible=False)),len(refs),flush=True)
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--batches',type=int,choices=range(1,5),default=4)
    p.add_argument('--fetch-limit',type=int,default=0)
    a=p.parse_args()
    check(a.fetch_limit>=0,'数量')
    with external_output_lock(M/'公开成交参照.lock'):run(a.fetch_limit,a.batches)
