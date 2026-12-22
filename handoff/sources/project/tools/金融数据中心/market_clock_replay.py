"""Verify every market-time key against the offline rebuild, and replay date order and changed fields."""
import argparse
from collections import Counter
from datetime import datetime
import json
from pathlib import Path
import sqlite3

from center import M,V,read,guard,check,sha,external_output_lock
from governance import DB,PLAN,RULE,WORK,QDIR
from evidence import save_new,commit
from market_timing import OUT as SOURCE,config,POLICY as PRIOR
from normalize import connect,quote

SCRIPT=Path(__file__)
OUT=WORK/'市场时间独立核验'/sha(SCRIPT)[:16]
POLICY=dict(PRIOR,目标='以断网重建的原始记录独立核对有效日期和更新关系，按另一份历史差异清单复核变动主键与每类依赖。',
  输入='两次对照的主键状态、断网恢复时逐一校验的同版全字段、逐分区差异位图与原始版本凭据。',
  判断规则='按日期差而非原始排序判断早晚。目录与行情不套用同一生效时间定义。仅当修订只涉及唯一指定字段时归入该类。',
  独立验收='逐键双向重建、按另一套差分清单复核变动，以及直接按字段集合复核数值和时间戳变化分组。未知首次到达与未授权查询单独校验。')

def settings():
    cfg=config()
    ref=SOURCE/'范围.json'
    full=SOURCE/'全表时点.json'
    report=read(full)
    check(read(ref)==cfg and sha(ref)==report['binding'] and not report['eligible'],'inputs')
    files=read(WORK/'覆盖边界/Q01下载完整性.json')['inputs']
    cert,=[Path(f) for f in files if f.endswith('/离线数据比对.json')]
    build=cert.parent.parent/'重建清单.json'
    r=read(cert)
    check(sha(cert)==files[str(cert)] and sha(build)==r['build'] and r['network']=='DENIED' and
          r['plan']==sha(PLAN) and not r['source_only'] and not r['recovered_only'],'offline receipt')
    restore={}
    initial={}
    bound={}
    for t,c in cfg['tables'].items():
        source=build.parent/t/'rebuild.json'
        check(sha(source)==read(build)['tables'][t],'offline')
        delta=QDIR/(t+'_changes.parquet')
        check(sha(delta)==read(QDIR/(t+'.json'))['outputs'][str(delta)]['sha256'],'comparison keys')
        initial[str(delta)]=sha(delta)
        restore[t]={}
        for k,part in read(source)['parts'].items():
            block=k if k!='ALL' else 'all'
            original=c['parts'][block]
            p=source.parent/part['file']
            test=cert.parent/(t+'-'+k+'.json')
            log=read(test)
            check(sha(test)==r['files'][test.name] and log['binding']['build']==sha(build) and
               log['binding']['original']==original['sha256'] and log['binding']['recovered']==part['sha256']==sha(p)
               and log['metrics']['rows']==part['rows'] and not log['metrics']['reference_only'] and not log['metrics']['recovered_only'],'offline key')
            evidence=SOURCE/t/block/'回读.json'
            data=read(evidence)
            check(data['binding']==report['binding'] and sha(evidence)==report['parts'][str(evidence)] and
                data['units']==original['units'] and data['digest']==sha(evidence.parent/'版本影响.parquet'),'time proof')
            restore[t][block]=dict(file=str(p),reference=str(test),rows=part['rows'],sha256=part['sha256'])
            bound[str(evidence)]=sha(evidence)
        check(set(restore[t])==set(c['parts']),'partition coverage')
    check(bound==report['parts'],'both directions')
    return cfg,dict(snapshot=V,version=RULE,plan=sha(PLAN),program=sha(SCRIPT),policy=POLICY,
        report=sha(full),inputs=sha(ref),offline=sha(cert),manifest=str(cert),restored=restore,earlier=initial)

def compare(d,a,b,what):
    for l,r in ((a,b),(b,a)):
        check(not d.sql('('+l+') except all ('+r+') limit 1').fetchall(),what)

def impact(table,fields,state,mask):
    if state=='UNCHANGED':
        check(mask is None,'unmodified mask')
        return 'NO_DELTA'
    if state=='CHANGED':
        check(mask and len(mask)==len(fields) and not set(mask)-set('01') and '1' in mask,'mask')
        touched=[k for k,b in zip(fields,mask) if b=='1']
        if touched==['lastupdated']:
            return 'STAMP_ONLY'
        if touched==['closeadj']:
            return 'ADJUSTED'
    else:
        check(mask is None and state in ('NEW_ONLY','OLD_ONLY'),'added/removed')
    return {'tickers':'MEMBERSHIP','stocks':'QUOTE','funds':'QUOTE','actions':'EFFECTIVE','metrics':'METRIC'}[table]

def validate(d,t,k,shape,restored):
    entry=shape['parts'][k]
    original=read(SOURCE/t/k/'回读.json')
    path=SOURCE/t/k/'版本影响.parquet'
    for table,f in [('rec',restored['file']),('out_rows',path),('mask',entry['delta'])]:
        d.read_parquet(str(f),hive_partitioning=False).create_view(table,replace=True)
    key=','.join(map(quote,shape['pk']))
    anchor='firstadded' if t=='tickers' else 'date'
    mark='lastupdated' if t!='actions' else 'NULL::varchar'
    compare(d,'select '+key+','+anchor+','+mark+' from rec',
            'select '+key+",anchor_day,marked from out_rows where revision!='OLD_ONLY'",'restored dates')
    compare(d,'select '+key+',state,field_mask from mask',
            'select '+key+",revision,field_mask from out_rows where revision!='UNCHANGED'",'masks')
    yr='' if k=='all' else " where substr(date,1,4)='"+k[-4:]+"'"
    compare(d,'select '+key+',state from earlier'+yr,
            'select '+key+",revision from out_rows where revision!='UNCHANGED'",'initial keys')
    cutoff=datetime.fromisoformat(shape['last']).date().isoformat()
    grouped=d.sql(f"""with parsed as (select *, try_cast(anchor_day as date) as xday, try_cast(marked as date) as uday
         from out_rows), audit as (select *,case when revision='OLD_ONLY' then 'PRIOR_ONLY'
         when xday is null then 'MISSING_ANCHOR'
         when date_diff('day',date '{cutoff}',xday)>0 then 'FUTURE_ANCHOR'
         when uday is null then 'NO_UPDATE_DAY'
         when date_diff('day',date '{cutoff}',uday)>0 then 'FUTURE_MARK'
         when date_diff('day',xday,uday)<0 then 'MARK_BEFORE'
         when date_diff('day',xday,uday)>0 then 'MARK_LATER'
         else 'MARK_SAME' end as day_check from parsed)
         select day_check,timing,revision,field_mask,exposure,count(*) as n,
                countif(vendor_first_available is not null or eligible is distinct from false) as leaks
           from audit group by all""").fetchall()
    census=Counter()
    for alt,reported,state,mask,effect,n,leak in grouped:
        check(leak==0 and reported==alt and impact(t,shape['fields'],state,mask)==effect,'state or usage')
        census[alt,state,effect]+=n
    check(sorted([*key,n] for key,n in census.items())==original['cross'] and
        sum(n for (a,b,c),n in census.items() if b!='OLD_ONLY')==restored['rows'],'cross')
    return dict(checked=sum(census.values()),current=restored['rows'],output=sha(path),difference=0,eligible=False)

def run(register):
    guard(OUT,5<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    a=['open','closeadj','lastupdated']
    check([impact('stocks',a,'CHANGED',s) for s in ['001','010','011','100']]==
        ['STAMP_ONLY','ADJUSTED','QUOTE','QUOTE'] and impact('stocks',a,'OLD_ONLY',None)=='QUOTE','negative controls')
    cfg,context=settings()
    binding=save_new(OUT/'范围.json',context)
    states={}
    stats=Counter()
    shards={}
    with connect() as d:
        for t,c in cfg['tables'].items():
            delta=QDIR/(t+'_changes.parquet')
            d.read_parquet(str(delta),hive_partitioning=False).create_view('earlier',replace=True)
            check(d.sql('select count(*) from earlier').fetchall()==[(sum(c['changes'].values()),)],'initial row count')
            for k,part in sorted(c['parts'].items()):
                guard(OUT,5<<30)
                f=OUT/(t+'-'+k+'.json')
                if not f.exists():
                    v=validate(d,t,k,c,context['restored'][t][k])
                    check(sha(SCRIPT)==context['program'],'program')
                    save_new(f,dict(binding=binding,table=t,part=k,**v))
                r=read(f)
                check(r['binding']==binding and r['table']==t and r['part']==k and not r['difference'] and
                      r['output']==read(SOURCE/t/k/'回读.json')['digest'],'part')
                shards[f.name]=sha(f)
                stats.update(checked=r['checked'],current=r['current'],parts=1)
                for u in part['units']:
                    check(u not in states,'duplicate')
                    states[u]='PARTIAL'
    check(len(states)==2*stats['parts'] and stats['current']==sum(c['current'] for c in cfg['tables'].values()),'totals')
    f=OUT/'市场复核.json'
    record=dict(binding=binding,parts=shards,counts=dict(stats),states=states,plan=sha(PLAN),version=RULE,snapshot=V,
        published=False,eligible=False,first_known=None,limits=['只对账快照日期及字段变更，不代替供应商首次可见证据。潜在受影响范围不等于下游逐项重验。'])
    digest=save_new(f,record)
    if register:
        commit({k:(v,f) for k,v in states.items()})
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:
        found={k:(s,json.loads(v)) for k,s,v in db.execute('select id,state,evidence from work_units where version=?',(RULE,)) if k in states and v}
    if register or found:
        check(found=={k:(s,dict(path=str(f),sha256=digest)) for k,s in states.items()},'registry')
    print(digest,len(states),len(found),dict(stats))

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--register',action='store_true')
    with external_output_lock(M/'市场时间独立回读.lock'):
        run(p.parse_args().register)
