"""Trace additional historical conflicts in the independent Nasdaq action joins."""
import argparse,csv,time
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from urllib.error import URLError,HTTPError
from collections import Counter
from center import M,V,guard,sha,check,read,external_output_lock,now
from governance import WORK,PLAN,RULE
from evidence import save_new
from event_tape import ROOT,HEAD,URL
from event_tape_check import POLICY as BASE
from nasdaq_cross_check import OUT as X
from nasdaq_status import OUT as NS
from nasdaq_cross import OUT as RAWX
from nasdaq_status_check import OUT as NSCHK
from issuer_basis import public
from kibot_reference import BRANCH,inventory,LEDGER
from security_timeline import FILES
from normalize import connect
from field_lookup import Review
SCRIPT=Path(__file__)
OUT=WORK/'历史交易所区间缺口'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='追查已公开窗口中所有同日同代码同事件但无法匹配历史区间的记录，追索首日行情和市场迁移。',
    范围='2024、2025 两年分别处理。所有疑点保留，2026 年采用单独的场所核验回执。监管报送两类均查询事件日。',
    业务边界='报送存在仅证明该市场类别有报送。上市首日行情须具备额外标识、读取时点、复权与交易证据，不能按相同代码补齐。',
    输出='按事件日完整列出当前代码与历史提示、双方报送、首次及最后一次报价、外部行情原件行、主档类别、回查键及未决结论。',
    判断规则='先验证事件和主体候选，再按原始代码与日期核查监管及行情原件。新增证券且出现交易报送但当日无行情时保留应有键缺口候选，不能将候选值作为正式补齐。',
    异常分类='日表与区间冲突、可疑漏行、异地交易、仅有报送、代码或身份未定。未取件独立登记。',
    失败恢复='按年份和原件固定保存，默认离线。单次限制新增文件数，失败保留说明，不因其他日期可得判断该日期通过。',
    完成条件='所有区间例外、原件和空集都可定位。补入数据必须另经确认，绝不隐去缺失。')
def tape(day,kind,limit):
    name=kind+'shvol'+day.replace('-','')+'.txt'
    path=ROOT/name;meta=path.with_suffix('.json')
    url=URL+name
    if not path.exists():
        if not limit[0]:return None
        check(not meta.exists() and not path.with_suffix('.part').exists() and not list(ROOT.glob(path.stem+'-failed-*.json')),'核查取证失败 '+name)
        time.sleep(1.25)
        try:public(name,url)
        except (URLError,ValueError,TimeoutError,ConnectionError) as e:
            save_new(ROOT/(path.stem+'-failed-'+str(time.time_ns())+'.json'),dict(at=now(),name=name,status=getattr(e,'code',None),error=type(e).__name__,
                         wait=e.headers.get('Retry-After') if isinstance(e,HTTPError) else None))
            raise
        limit[0]-=1
    data=read(meta)
    check(sha(path)==data['sha256'] and data['url']==url and data['path']==str(path),'监管原件')
    with path.open(encoding='ascii',newline='') as f:
        rows=list(csv.reader(f,delimiter='|',strict=True))
    check(rows[0]==HEAD and int(rows[-1][0])==len(rows)-2,'表头')
    values={}
    for i,row in enumerate(rows[1:-1],2):
        dt,t,short,exempt,total,fac=row
        check(dt==day.replace('-','') and t and t not in values and (fac=='O')==(kind=='FORF') and
             all(Decimal(k).is_finite() and Decimal(k)>=0 for k in (short,exempt,total)),'明细')
        values[t]=dict(line=i,raw=row,positive=Decimal(total)>0)
    return dict(meta=sha(meta),source=data,lines=len(values)),values
def run(year,limit):
    guard(OUT,3<<30)
    lo=str(year)+'-01-01'
    receipt=X/(lo+'.json')
    anchor=read(receipt)
    sources={}
    for path in [receipt,NS/(lo+'.json'),NSCHK/(lo+'.json'),RAWX/lo/'窗口.json',FILES/'区间.json',LEDGER]:
        sources[str(path)]=sha(path)
    check(anchor['script']==sha(SCRIPT.with_name('nasdaq_cross_check.py')) and anchor['snapshot']==V and anchor['version']==RULE
        and sha(RAWX/lo/'窗口.json')==anchor['window'] and read(NSCHK/(lo+'.json'))['window']==sha(NS/(lo+'.json')),'交易所范围')
    rows=read(NS/(lo+'.json'))['records']
    for n in ['periods','edges','roles']:
        path=FILES/(n+'.parquet')
        sources[str(path)]=sha(path)
        check(sources[str(path)]==read(FILES/'区间.json')['files'][path.name],'历史输入')
    suspect=anchor['conflicts']
    check(len(suspect)==anchor['stats']['conflicts'],'分母')
    files={};reports={}
    remaining=[limit]
    for day in sorted({t['date'] for t in suspect}):
        for market in ('CNMS','FORF'):
            v=tape(day,market,remaining)
            if v is None:
                print('等待原件',day,market,len(files),flush=True);return
            files[day+market]=v[0]
            reports[day,market]=v[1]
    print('已核',len(files),flush=True)
    quotes=inventory()['raw']
    review=Review()
    findings=[]
    with connect() as db:
        for table in ('daily','stocks','funds'):
            candidates=[]
            for k,z in review.cfg['parts'].items():
                if z['table']==table and any(k.endswith('='+str(y)) for y in [year-1,year,year+1]):
                    check(sha(Path(z['path']))==z['sha256'],'标准表')
                    sources[z['path']]=z['sha256']
                    candidates.append(z['path'])
            check(len(candidates)==3,'范围 '+table)
            db.read_parquet(candidates,hive_partitioning=False).create_view(table)
        for n in ('roles','periods','edges'):db.read_parquet(str(FILES/(n+'.parquet'))).create_view(n)
        check(db.execute("""select count(*) filter(where v=1) from (values (1)) t(v) where false""").fetchall()==[(0,)],'空集合回归')
        for case in suspect:
            t=case['symbol'];day=case['date']
            q=db.execute
            row,=[z for z in rows if z[:2]==case['row']]
            check(row[2]==day and row[3]==t and row[5]==case['event'],'日表')
            info={}
            for table in ('daily','stocks','funds'):
                (a,b,c),=q('select max(date) filter(where date<?),count(*) filter(where date=?),min(date) filter(where date>?) from '+table+' where ticker=?',[day,day,day,t]).fetchall()
                info[table]=dict(previous=a,next_day=c,has_key=b)
                check(b in (0,1),'同键多行 '+table+' '+day+' '+t)
            master=q("""select security_id,"table",name,exchange,category,cusips,firstpricedate,lastpricedate,cik from roles where ticker=? order by 1,2""",[t]).fetchall()
            actions=q("""select date,action,contraticker,contraname,phase,security_id from edges where ticker=? and
                abs(date_diff('day',cast(date as date),cast(? as date)))<=7 order by all""",[t,day]).fetchall()
            signals={k:reports[day,k].get(t) for k in ('CNMS','FORF')}
            other=None
            if t in quotes:
                file=BRANCH/'raw/kibot/raw'/(t+'.csv')
                sources[str(file)]=sha(file)
                check(sources[str(file)]==quotes[t]['sha256'],'独立行情')
                with file.open(newline='') as f:
                    data=[dict(row=i,values=r) for i,r in enumerate(csv.reader(f),1) if r[0]==datetime.fromisoformat(day).strftime('%m/%d/%Y')]
                other=dict(file=str(file),values=data)
            a=(signals['CNMS'] or {}).get('positive',False)
            b=(signals['FORF'] or {}).get('positive',False)
            strong=bool(other and len(other['values'])==1 and Decimal(other['values'][0]['values'][-1])>0)
            label='OPEN'
            if case['event']=='Security Additions' and a and not info['stocks']['has_key'] and not info['funds']['has_key']:
                label='QUOTED_ELSEWHERE' if strong else 'VOLUME_ONLY'
            elif case['event']=='Issue Deletions' and b and not a:label='OTC_AFTER_DELETION'
            elif case['event']=='Name/Symbol Changes' and a:label='TRADED_SYMBOL'
            findings.append(dict(case=case,exchange=row,tape=signals,coverage=info,kibot=other,master=[list(v) for v in master],
                actions=[list(v) for v in actions],observed=label,eligible=False))
    target=OUT/str(year)
    target.mkdir(parents=True,exist_ok=True)
    cfg=dict(snapshot=V,version=RULE,script=sha(SCRIPT),year=year,plan=sha(PLAN),review=review.digest,sources=sources,policy=POLICY)
    refs={n:save_new(target/n,v) for n,v in [('范围.json',cfg),('监管文件.json',files),('例外取证.json',findings)]}
    tag=target/'回查.json'
    stats=Counter(v['observed'] for v in findings)
    print(tag,save_new(tag,dict(refs=refs,stats=stats,eligible=False)),stats)
if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('year',type=int,choices=[2024,2025])
    ap.add_argument('--fetch-limit',type=int,default=0)
    args=ap.parse_args()
    check(args.fetch_limit>=0,'数量')
    with external_output_lock(M/'公开成交参照.lock'):run(args.year,args.fetch_limit)
