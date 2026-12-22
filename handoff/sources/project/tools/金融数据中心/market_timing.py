"""Map timestamps and upstream changes across the frozen master, action and market tables."""
from collections import Counter
import argparse
import csv
from datetime import datetime
from pathlib import Path
import tempfile

from center import O,M,V,read,sha,check,guard,external_output_lock
from governance import SNAP,FIELDS,PLAN,WORK,QUEUE,RULE
from evidence import acquisition,save_new
from quote_check import checked_manifest
from version_delta import OUT as DELTA
from normalize import connect,quote

SCRIPT=Path(__file__)
OUT=WORK/'市场时间版本影响'/sha(SCRIPT)[:16]
TABLES=['actions','tickers','stocks','funds','metrics']
POLICY={
'目标':'按实际时间字段及历史快照逐行区分更新、首次观察和业务日期，识别版本变更对依赖范围的影响。',
'范围':'D002、D003、D004、D007 和 D014 的全部新行与旧版独有行。快照时间逐表保留。',
'业务边界':'快照内能看到不等于在历史观察日可见。首次收录不等于上市日，公司行动日不等于公告时间。旧独有行不补入新表。',
'输入':'两版原始归档、历史来源清单和哈希、冻结清单、规范分区、Q20 完整双向版本比对、原始字段和依赖。',
'输出':'逐行原键、日期、更新日关系、两版状态、变动字段位图、潜在影响方向、可追溯分区及观察边界。未证明时间单列。',
'判断规则':'按主键与版本差分精确对齐。不存在更新字段的保留缺证。区分活动日、首录日与原始更新日、取得快照。变动按原字段和表确定影响。',
'核验依据':'两版 ZIP 记录、逐表完成时间、原始字段定义、完整差异清单。精确接收历史仍需当时留存的独立材料。',
'容差':'原始字符串、完整字段位与行数零容差。UTC 仅用于区分快照与日期，原始日期无时区，不代填秒。',
'异常分类':'无更新、更新早于记录、日期超快照、仅元数据变化、业务字段变化、增行、旧版独有、未核实发布。',
'修复方法':'对照历史公告、市场日历和原发行人记录，按字段追踪应重验的证券、复权、财报依赖与下游窗口。',
'修复边界':'不视更新日为首次可用时间，不因观察到异常更正原值。不使用所有变动对早期样本作无依据回填。',
'关联影响':'Q14 与 Q21。股票、基金、最新统计、关联主体、公司行动回溯与有效日影响分开保留。仅追查旧产物，不执行因子。',
'独立验收':'从原分区独立重建日期分组和多重集，逐行核对主键、变动字段与修订类别，测试只改更新时间、跨年、空日期和未来日。',
'失败恢复':'每分区临时写出并双向复查，原子落盘。按哈希复用，同版重跑不得改写证据。',
'完成条件':'所有分区和原始主键均对账。未核实真实可用时点和全部下游影响前保持部分验收。',
'持续维护':'任何输入、规则、代码或版本变化重新绑定并复核受影响的日期范围，正式入口保持关闭。'}
IMPACT={'NO_DELTA':'两版同值，首次可用时间未知',
    'STAMP_ONLY':'仅更新字段变化，复核历史版本时点，不推定数据正确',
    'QUOTE':'行情值变动，复核当日、相邻收益、回看期、当日基本面及统计',
    'ADJUSTED':'复权收盘价变动，复核公司行动、相邻收益和历史回看期',
    'MEMBERSHIP':'复核主体、历史可交易区间、分类及全部跨表映射',
    'EFFECTIVE':'复核公司行动、双方证券、对价与时点及复权历史',
    'METRIC':'复核基础行情、回看长度、交易日历、币种及统计定义'}

def config():
    proof=acquisition()['tables']
    plan=read(PLAN)
    meta=read(SNAP)
    binding=DELTA/'规则与范围.json'
    check(sha(QUEUE)==plan['artifacts'][QUEUE.name] and sha(FIELDS)==plan['artifacts'][FIELDS.name]
          and read(binding)['plan']==sha(PLAN) and len(POLICY)==16,'registry')
    with QUEUE.open(encoding='utf-8-sig') as f:
        units=[u for u in csv.DictReader(f) if u['parent'] in ('Q14','Q21') and u['dataset'] in TABLES]
    tables={}
    for t in TABLES:
        guard(OUT,6<<30)
        latest=checked_manifest(t,proof)
        cert=DELTA/t/'历史对账.json'
        summary=read(cert)
        check(summary['policy']==sha(binding) and summary['plan']==sha(PLAN) and
              read(binding)['archives'][t]==proof[t],'delta basis '+t)
        raw,=[Path(s) for s in summary['pairs'] if Path(s).parent.name=='raw']
        comparison,=[f for f in cert.parent.glob('*/版本差异.json') if sha(f)==summary['pairs'][str(raw)]]
        settings=comparison.parent/'版本对.json'
        cfg=read(settings)
        evidence=read(comparison)
        check(cfg['config']==sha(binding) and cfg['path']==str(raw) and sha(settings)==evidence['policy']
              and evidence['first']['initial_only']==evidence['first']['fresh_only']==0,'version drift')
        old_receipt=raw.parent.parent/'download_manifest.json'
        old,=[r for r in read(old_receipt)['tables'] if r['table']==t]
        current=O/'02_标准化数据'/t/V/'manifest.json'
        check(raw.stat().st_dev==O.stat().st_dev and sha(raw)==old['sha256']==cfg['reference']['sha256']
              and sha(Path(meta[t]['path']))==proof[t]['sha256']==read(current)['sha256'],'archives')
        first=old['completed_at']
        last=read(current)['fetched']
        earlier,later=map(datetime.fromisoformat,(first,last))
        check(earlier.tzinfo and later.tzinfo and earlier<later and cfg['pk']==meta[t]['pk'] and
            cfg['field_order']==[c for c in meta[t]['fields'] if c not in cfg['pk']],'field map')
        parts={}
        for loc,h in sorted(latest.items()):
            k='all' if len(latest)==1 else Path(loc).parent.name
            part=comparison.parent/k/'回读.json'
            delta=part.parent/'键.parquet'
            r=read(part)
            check(sha(part)==evidence['parts'][k] and r['part']==k and r['policy']==sha(settings)
                  and r['digest']==sha(delta) and k not in parts,'delta part')
            jobs=[u for u in units if u['input']==loc]
            check(len(jobs)==2 and {u['parent'] for u in jobs}=={'Q14','Q21'} and
                  all((u['dataset'],u['version'],u['snapshot'],u['expected_sha256'])==(t,RULE,V,h) for u in jobs),'queue')
            parts[k]=dict(path=loc,sha256=h,delta=str(delta),receipt=str(part),binding=sha(part),units=[u['id'] for u in jobs])
        check(set(parts)==set(evidence['parts']) and sum(read(Path(v['receipt']))['new'] for v in parts.values())==
              evidence['current']==proof[t]['rows'],'current scope')
        tables[t]=dict(old_file=str(raw),new_file=meta[t]['path'],old_sha256=old['sha256'],new_sha256=proof[t]['sha256'],
            first=first,last=last,old=evidence['old'],current=evidence['current'],changes=evidence['delta'],pk=cfg['pk'],
            fields=cfg['field_order'],parts=parts,refs={str(p):sha(p) for p in (binding,comparison,cert,settings,current,old_receipt)})
    check(sum(len(t['parts'])*2 for t in tables.values())==len(units),'task scope')
    return dict(plan=sha(PLAN),queue=sha(QUEUE),version=RULE,snapshot=V,program=sha(SCRIPT),tables=tables,impact=IMPACT,
        fields=sha(FIELDS),policy=POLICY,usage='EVIDENCE_ONLY',first_known=None,eligible=False)

def materialize(d,t,cfg,part,folder):
    data=cfg['parts'][part]
    loc=Path(data['path'])
    delta=Path(data['delta'])
    d.read_parquet(str(loc),hive_partitioning=False).create_view('src',replace=True)
    d.read_parquet(str(delta),hive_partitioning=False).create_view('rev',replace=True)
    key=','.join(map(quote,cfg['pk']))
    clock='s.firstadded' if t=='tickers' else 'date'
    update='null::varchar' if t=='actions' else 's.lastupdated'
    asof=datetime.fromisoformat(cfg['last']).date().isoformat()
    pos=cfg['fields']
    def bit(c):
        return f"substr(field_mask,{pos.index(c)+1},1)='1'" if c in pos else 'false'
    one="(length(replace(field_mask,'0',''))=1)"
    direction=dict(actions='EFFECTIVE',tickers='MEMBERSHIP',stocks='QUOTE',funds='QUOTE',metrics='METRIC')[t]
    first=quote(cfg['pk'][0])
    sql=f"""with z as (
       select {key},{clock} as anchor_day,{update} as marked,
              coalesce(r.state,'UNCHANGED') as revision,field_mask,
              s.{first} is null as absent
       from src s full outer join rev r using({key}))
       select * exclude(absent),
          case when absent then 'PRIOR_ONLY'
             when try_cast(anchor_day as date) is null then 'MISSING_ANCHOR'
             when anchor_day>'{asof}' then 'FUTURE_ANCHOR'
             when try_cast(marked as date) is null then 'NO_UPDATE_DAY'
             when marked>'{asof}' then 'FUTURE_MARK'
             when marked<anchor_day then 'MARK_BEFORE'
             when marked=anchor_day then 'MARK_SAME'
             else 'MARK_LATER' end as timing,
          case when revision='UNCHANGED' then 'NO_DELTA'
             when revision='CHANGED' and {one} and {bit('lastupdated')} then 'STAMP_ONLY'
             when revision='CHANGED' and {one} and {bit('closeadj')} then 'ADJUSTED'
             else '{direction}' end as exposure,
          null::timestamptz as vendor_first_available, false as eligible
       from z"""
    f=folder/'版本影响.parquet'
    d.execute('copy ('+sql+') to ? (format parquet,compression zstd)',[str(f)])
    d.read_parquet(str(f),hive_partitioning=False).create_view('out_rows',replace=True)
    row=read(Path(data['receipt']))
    for src,cols,condition in [('src',key,"revision<>'OLD_ONLY'"),('rev',key+',state,field_mask',"revision<>'UNCHANGED'")]:
        a='select '+cols+' from '+src
        b='select '+(cols.replace(',state,',',revision,'))+' from out_rows where '+condition
        for x,y in ((a,b),(b,a)):
            check(not d.sql(x+' except all '+y+' limit 1').fetchall(),'key reversal')
    cross=[list(r) for r in d.sql('select timing,revision,exposure,count(*) from out_rows group by all order by 1,2,3').fetchall()]
    states=Counter()
    for timing,change,impact,n in cross:
        check(impact in IMPACT and ((change=='OLD_ONLY')==(timing=='PRIOR_ONLY')),'cross')
        states[change]+=n
    both=states.pop('UNCHANGED',0)
    check(states==Counter(row['delta']) and both+states['CHANGED']+states['NEW_ONLY']==row['new'] and
          both+states['CHANGED']+states['OLD_ONLY']==row['old'],'denominator')
    check(sha(loc)==data['sha256'] and sha(delta)==row['digest'] and sha(Path(data['receipt']))==data['binding'],'input drift')
    return dict(cross=cross,rows=sum(states.values())+both,digest=sha(f),units=data['units'])

def run(pilot):
    guard(OUT,6<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    cfg=config()
    tag=save_new(OUT/'范围.json',cfg)
    parts={}
    stats={}
    with connect() as d:
        for t,info in cfg['tables'].items():
            counts=Counter()
            (OUT/t).mkdir(exist_ok=True)
            for k in sorted(info['parts']):
                if pilot and k not in ('all','year=1997','year=2026'):
                    continue
                guard(OUT,6<<30)
                folder=OUT/t/k
                ref=folder/'回读.json'
                if not folder.exists():
                    with tempfile.TemporaryDirectory(dir=OUT/t) as temp:
                        root=Path(temp)
                        result=materialize(d,t,info,k,root)
                        check(sha(SCRIPT)==cfg['program'],'program drift')
                        save_new(root/'回读.json',dict(binding=tag,table=t,part=k,eligible=False,**result))
                        root.rename(folder)
                record=read(ref)
                check(record['binding']==tag and record['table']==t and record['part']==k and
                      sha(folder/'版本影响.parquet')==record['digest'],'readback')
                parts[str(ref)]=sha(ref)
                for timing,rev,impact,n in record['cross']:
                    counts['positions']+=n
                    counts['current']+=n if rev!='OLD_ONLY' else 0
                    counts['old']+=n if rev!='NEW_ONLY' else 0
                    counts[impact]+=n
                    counts[timing]+=n
            stats[t]=dict(counts)
            if not pilot:
                check(counts['old']==info['old'] and counts['current']==info['current'],'table totals')
    out=OUT/('先导.json' if pilot else '全表时点.json')
    print(save_new(out,dict(binding=tag,parts=parts,stats=stats,eligible=False)),len(parts),
          {k:[v.get(n,0) for n in ('current','old','MARK_BEFORE','FUTURE_ANCHOR','FUTURE_MARK','STAMP_ONLY','ADJUSTED')] for k,v in stats.items()})

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--pilot',action='store_true')
    with external_output_lock(M/'市场时间与影响.lock'):
        run(parser.parse_args().pilot)
