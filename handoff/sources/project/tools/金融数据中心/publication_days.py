"""Prioritise archived EDGAR daily lists by distinct, directly referenced filing days."""
import argparse,hashlib,json,time
from collections import Counter
from datetime import date
from urllib.error import URLError
from daily_indexes import path,receipt,check_file,quarter,download,POLICY as OLD
from sec_rss_archive import GP,SCOPE,PINS,MANUAL,connect,Path,WORK,M,PLAN,RULE,V,save_new,check,guard,now,read,sha,external_output_lock
SCRIPT=Path(__file__)
OUT=WORK/'V2.2历史披露日证据'/sha(SCRIPT)[:16]
BIND=OUT/'范围.json'
POLICY=dict(OLD,目标='把历史逐股观察引用的 SEC 原始申报号匹配到官方每日披露清单，验证历史可见范围。',
 范围='有值月度观察全部引用。按完整财报键、登记日和申报号登记，保留没有唯一映射者。',
 输入='冻结的财报来源、观察及季包，SEC 历史每日索引原件和季度目录。按已有摘要复用，按每年和覆盖增益排序。',
 判断规则='SEC 受理、正式登记、每日索引记录、HTTP 版本、供应商交付分别保存。按申报号、主体、表单、日期和文件定位核对。只在同一版本日期与截止时间相容时保留截止前的索引线索。',
 输出='日期下载清单、逐条命中与缺口、逐月全部依赖是否齐备、可查证据和原文行号。不得替代真实交付或修订史。',
 业务边界='同源核对只证明索引收录情况。文件修改时间不是首次公开时间。无行、晚修、异主体、联合申报不补时点，不外推至同代码。',
 独立验收='独立双向核对原始主索引行、同一代码多条记录、直接财报引用与真实截止界限。未核日期仍入总分母。',
 完成条件='所有引用、观察均记真实状态。仅适用于判别已归档日清单，完整用途须另核交付、主体和版本。')
def inputs(db):
    pins={str(SCRIPT):sha(SCRIPT),str(MANUAL):PINS[MANUAL]}
    for t,p,n in [('a',GP,'输入与季包'),('b',GP,'申报定位'),('j',SCOPE,'逐行作用'),('o',SCOPE,'全观察限制')]:
        pins[str(p)]=PINS[p]
        check(sha(p)==PINS[p] and read(p)['snapshot']==V and read(p)['plan']==sha(PLAN),'来源')
        f=p.parent/(n+'.parquet');pins[str(f)]=read(p)['files'][f.name]
        db.read_parquet(str(f)).create_view(t)
    check(all(sha(Path(k))==h for k,h in pins.items()),'输入变化')
    q=db.execute
    q("""create temp table req as select j.security_id,j.d,j.idx,j.adsh,j.cik,j.ticker,a.filed,
        j.reportperiod,b.via,b.issuer,b.form,b.accepted,b.sub_day,b.nciks,b.same_cik,b.same_day,
        b.asset_check,b.gp_check,o.phase,o.amount_state,o.form_review,o.cutoff,
        (j.adsh is not null and coalesce(b.via='SEC_ID' and b.same_cik and b.same_day and b.nciks='1'
            and b.issuer=j.cik and b.sub_day=replace(a.filed,'-',''),false)) strict_key
        from j join o using(security_id,d) join a using(idx,security_id)
        left join b using(idx,adsh)""")
    check(q("""select count(*),count(distinct(security_id,d,idx)),count(distinct(security_id,d)),countif(phase!='FINITE'),
       countif(adsh is null) from req""").fetchall()==[(660964,660964,210700,0,84411)],'使用集合')
    return pins
def scope(db):
    pins=inputs(db)
    stats=db.execute("""select filed,count(*),count(distinct adsh),countif(strict_key),
       countif(strict_key and amount_state='DIRECT_AMOUNTS' and form_review=0),
       countif(strict_key and amount_state='BRIDGE_AMOUNTS') from req where adsh is not null
       group by 1 order by 5 desc,4 desc,1""").fetchall()
    ranked={}
    for d,n,a,s,v,b in stats:
        date.fromisoformat(d)
        ranked[d]=[n,a,s,v,b]
    control=[d for d in ranked if d in ['2013-03-18','2022-03-31','2025-12-30']]
    per_year=list({d[:4]:d for d in reversed(ranked)}.values())
    queue=list(dict.fromkeys(control+sorted(per_year)+list(ranked)))
    check(len(queue)==len(ranked) and sum(r[0] for r in ranked.values())==576553,'日期')
    return dict(source=pins,policy=POLICY,queue=queue,stats=ranked,version=RULE,snapshot=V,manual=sha(MANUAL),plan=sha(PLAN),eligible=False,applied=False)
def scan(cfg,binding,limit):
    sources={};errors={};days={};attempts=0
    def get(name):
        nonlocal attempts
        if name in errors:return False
        if name in sources:return True
        if not path(name).exists():
            if attempts>=limit:return False
            attempts+=1
            try:download(name)
            except (URLError,ConnectionError,TimeoutError) as ex:
                code=getattr(ex,'code',None)
                wait=getattr(ex,'headers',{}).get('Retry-After')
                f=OUT/('失败-'+str(time.time_ns())+'.json')
                errors[name]=save_new(f,dict(at=now(),binding=binding,name=name,code=code,retry=wait,error=type(ex).__name__))
                print('未取得',name,code,wait,flush=True)
                if wait or code in (401,403,429) or len(errors)>=3:raise
                return False
        sources[name]=check_file(name)
        if len(sources)%50==0:print('已核文件',len(sources),flush=True)
        return True
    directory={}
    for d in cfg['queue']:
        folder=quarter(d)
        cat=folder+'/index.json'
        if cat not in directory and get(cat):
            items=read(path(cat))['directory']['item']
            lookup={r['name']:r for r in items}
            check(len(lookup)==len(items),'目录')
            directory[cat]=lookup
        if cat not in directory:
            days[d]=['NO_DIRECTORY',cat];continue
        name='master.'+d.replace('-','')+'.idx'
        options=[s for s in [name,name+'.gz'] if s in directory[cat]]
        if not options:
            days[d]=['NOT_LISTED',cat];continue
        fn=next((s for s in options if path(folder+'/'+s).exists()),options[-1])
        check(directory[cat][fn]['href']==fn,'地址')
        f=folder+'/'+fn
        days[d]=['ARCHIVED' if get(f) else 'NOT_ARCHIVED',f]
    stats=dict(dates=dict(Counter(x[0] for x in days.values())),indexed_usages=sum(cfg['stats'][d][0] for d,r in days.items() if r[0]=='ARCHIVED'))
    doc=dict(version=RULE,plan=sha(PLAN),snapshot=V,manual=sha(MANUAL),binding=binding,files=sources,days=days,
        stats=stats,eligible=False,applied=False)
    key=hashlib.sha256(json.dumps(doc,sort_keys=True).encode()).hexdigest()[:16]
    p=OUT/('覆盖-'+key+'.json')
    print(p,save_new(p,doc),stats,attempts,len(errors),flush=True)
def run(limit):
    guard(OUT,4<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db:cfg=scope(db)
    binding=save_new(BIND,cfg)
    print('日期',len(cfg['queue']),cfg['queue'][:17],flush=True)
    scan(cfg,binding,limit)
if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--fetch-limit',type=int,default=0)
    with external_output_lock(M/'历史每日索引.lock'):run(parser.parse_args().fetch_limit)
