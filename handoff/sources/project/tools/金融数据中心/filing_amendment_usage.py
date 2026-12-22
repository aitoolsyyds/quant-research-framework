"""Freeze exposure to later filings. Retrieve only missing public originals, with no backdating."""
import argparse,time
from collections import Counter,defaultdict
from pathlib import Path
from center import M,V,check,read,guard,sha,now,external_output_lock
from governance import RULE,WORK,PLAN
from normalize import connect
from evidence import save_new
from filing_amendment_replay import PROOF
from filing_amendment_panel import OUT as PANEL,REPORT,USES,GRID,CLOCK,FREEZE
from filing_statement_siblings import PACKAGE,locate,path,retrieve,accepted,structure,fetch,RAW,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'历史引用及修订风险'/sha(SCRIPT)[:16]
SCOPE=OUT/'冻结.json'
REPORT_OUT=OUT/'原件清单.json'
POLICY=dict(BASE,范围='原始季度、年度三项差异所涉历史引用，限有后续修订的完整集合。并行保留无历史引用的全量版本面板。',
 输入='前步经复验的面板、供应商三项、旧引用、SEC 申报索引及原件。日期按申报日比较，不将当日或此前申报当作供应商已提供。',
 判断规则='按完整历史键、证券、主体和金额关联。每个申报号逐份枚举严格晚于锚点的同报告期同表单族修订，再与引用日比较。绝不直接写回。',
 输出='逐笔旧引用、各申报号位置及先后关系、全部原件和目录回执。按修订在引用前且原始与最新金额不同、其他修订、原件、目录顺序补取。',
 失败恢复='已完成原件逐项复验，限速或传输失败即停取。记录失败和重试提示，未解决前不自动重试。每步仅复用完整原件或原目录，不覆盖。')
def freeze():
    guard(OUT,10<<30)
    a=read(PROOF);data=read(REPORT);binding=read(FREEZE);tg=a['targets']
    check(sha(PROOF)=='fa71d54053a2ad44e292f301d69acf2766b5acddf9194fd39add6797b9512a03' and
          a['plan']==sha(PLAN) and a['version']==RULE and a['snapshot']==V and a['source']==sha(REPORT) and
          data['binding']==sha(FREEZE) and binding['grid']==sha(GRID) and binding['usage']==sha(USES)
          and sha(PACKAGE)==a['sec'] and sha(CLOCK)==binding['clock'],'前件')
    parts={str(PANEL/(y+'.parquet')):v['file'] for y,v in data['parts'].items()}
    grid=read(GRID)['files']
    check(all(sha(Path(p))==h for p,h in (parts|grid).items()),'范围漂移')
    anchors={k.split('|')[1]:k.split('|')[0] for k in tg}
    later={i:k.split('|')[0] for k,v in tg.items() for i in v}
    tasks,missing=locate([dict(possible_id=k,cik=c) for k,c in (anchors|later).items()])
    check(not missing and len(tasks)==515 and len(anchors)==249 and len(later)==266,'原始分母')
    with connect() as db:
        db.read_parquet(list(parts)).create_view('p')
        db.read_parquet(str(USES)).create_view('u')
        db.read_parquet(list(grid),hive_partitioning=False).create_view('g')
        cur=db.execute("""select u.*,p.base_form,p.raw_time,p.later::int as n_later,p.clock_risk,g.currency,g.mr,g.tag,g.ns,
              g.begin_day,g.pos,g.raw_value,g.status from u join p using(ticker,dimension,date,reportperiod,cik,acc,security_id)
              join g using(ticker,dimension,date,reportperiod,cik,acc,security_id,item,ar)
              where p.later>0 order by u.ordinal,u.item,u.observation_date""")
        keys=[d[0] for d in cur.description];rows=[dict(zip(keys,r)) for r in cur.fetchall()]
    check(len(rows)==len({(r['ordinal'],r['item'],r['observation_date']) for r in rows})==1265 and
      len({(r['ordinal'],r['item']) for r in rows})==267 and len({r['ordinal'] for r in rows})==254,'引用')
    counts=Counter();weights=Counter();gaps=Counter()
    for r in rows:
        k=r['acc'];t=tasks[k];c=r['cik'];day=r['observation_date']
        check(r['prior_id']==r['security_id'] and r['prior_cik']==c and r['prior_acc']==k and r['prior_value']==r['ar'] and
          t['cik']==c and t['filingDate']==r['date'] and t['reportDate']==r['reportperiod'] and t['acceptanceDateTime']==r['raw_time'],'定位')
        chain=sorted(tg[c+'|'+k],key=lambda i:(tasks[i]['acceptanceDateTime'],i))
        check(len(chain)==r['n_later'] and all(tasks[i]['cik']==c and tasks[i]['reportDate']==r['reportperiod']
          and tasks[i]['form']==r['base_form']+'/A' and tasks[i]['acceptanceDateTime']>r['raw_time'] for i in chain),'先后')
        d=tasks[chain[0]]['filingDate']
        r['first']='EARLIER' if d<day else 'SAME_DAY' if d==day else 'FUTURE'
        r['chain']=chain
        counts[r['first']]+=1
        if r['mr']!=r['ar']:gaps[r['first']]+=1
        for i in chain:
            if tasks[i]['filingDate']<day:
                weights[i]+=1
                if r['mr']!=r['ar']:weights[i]+=2000
    check(set(anchors)=={r['acc'] for r in rows} and sum(gaps.values())==488,'旧件完整')
    order=sorted(tasks,key=lambda k:(k not in later,-weights[k],tasks[k]['size'],k))
    return dict(policy=POLICY,program=sha(SCRIPT),version=RULE,plan=sha(PLAN),snapshot=V,source=sha(PROOF),
        tasks=tasks,order=order,anchors=sorted(anchors),rows=rows,first=dict(counts),different=dict(gaps),eligible=False)
def run(limit,kind):
    cfg=freeze();OUT.mkdir(exist_ok=True,parents=True);key=save_new(SCOPE,cfg)
    check(read(SCOPE)==cfg,'回读');print(key,cfg['first'],cfg['different'],flush=True)
    if limit:check(not list(OUT.glob('停止-*.json')),'先核上轮停止事件')
    files={};count=0
    for k in cfg['order']:
        t=cfg['tasks'][k];f=path(t);page=f.with_name(k+'-index.htm')
        dst=f if kind=='filing' else page
        if count<limit and not dst.exists():
            check(not dst.with_suffix(dst.suffix+'.json').exists() and not dst.with_suffix('.part').exists(),'中断件')
            try:
                if dst==f:retrieve(t,key)
                else:
                    time.sleep(.65)
                    fetch(str(page.relative_to(RAW)))
                count+=1
                if count%10==0:print(count,k,flush=True)
            except Exception as e:
                save_new(OUT/('停止-'+k+'.json'),dict(at=now(),path=str(dst),scope=key,kind=type(e).__name__,
                     code=getattr(e,'code',None),retry=getattr(e,'headers',{}).get('Retry-After')))
                raise
        a={}
        if f.exists():
            ref=accepted(t)
            check(ref['same_length'] and structure(f.read_bytes(),k),'原件 '+k)
            a['ref']=ref
        if page.exists():
            m=page.with_suffix('.htm.json');v=read(m)
            check(sha(page)==v['sha256'] and page.stat().st_size==v['bytes'] and f.name.encode() in page.read_bytes()
              and v['url']=='https://www.sec.gov/Archives/edgar/data/'+str(page.relative_to(RAW)),'目录 '+k)
            a.update(page=str(page),digest=v['sha256'],receipt=sha(m))
        files[k]=a
    n=sum('ref' in a for a in files.values());m=sum('page' in a for a in files.values())
    dest=REPORT_OUT if n==m==515 else OUT/f'清单-{n}-{m}.json'
    print(save_new(dest,dict(scope=key,files=files,eligible=False)),n,m,count)
    check(read(dest)['files']==files,'原件回读')
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--fetch-limit',type=int,default=0);p.add_argument('--kind',choices=['filing','page'],default='filing')
    args=p.parse_args();check(0<=args.fetch_limit<=515,'请求')
    with external_output_lock(M/'机构持仓取证.lock'):run(args.fetch_limit,args.kind)
