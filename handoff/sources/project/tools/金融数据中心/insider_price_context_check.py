"""Second implementation of transaction groups and a direct input dependency check. No signals."""
from collections import Counter
from decimal import Decimal
from pathlib import Path
import csv,io,zipfile
from insider_price_context import OUT,verify,TASKS,RULES,SOURCE
from insider_sources import ROOT as Z
from insider_exercise_prices import REPORT,PK
from center import M,check,guard,external_output_lock,read,sha,V
from evidence import save_new
from governance import PLAN,RULE
from normalize import connect
from requirement_check import CURRENT,OUT as CK
SCRIPT=Path(__file__)
PROOF=OUT/('独立分组与影响-'+sha(SCRIPT)[:16]+'.json')
def dependencies(db):
    p=CURRENT/'依赖对照.json';r=CK/'独立复核.json'
    check(sha(p)=='1b5cf3c745e62768be75daf8c10a0390366e0151038326428067f42c65ebdae7' and
        sha(r)=='1450e222242ab1ee6d41609bcd126922d4e9d57037d20155e297cb57922a1f4a','依赖版本')
    check(all(sha(CURRENT/name)==h for name,h in read(p)['outputs'].items()) and
        all(sha(CK/name)==h for name,h in read(r)['refs'].items()),'依赖校验')
    components=read(CURRENT/'组件关联.json')
    fields={k for c in components for k in c['direct']}
    ids={(c['source_id'],c['component'],c['formula_version']) for c in components}
    refs=[(c['source_id'],c['component']) for c in components if any(k.startswith('insiders.') for k in c['direct'])]
    check(len(ids)==len(components)==578 and len({k[0] for k in ids})==527 and len(fields)==read(p)['fields'],'组件范围')
    db.read_parquet(str(CURRENT/'批次关联.parquet')).create_view('edges')
    check(set(db.sql('select distinct source_id,component,formula_version from edges').fetchall())==ids,'组件键')
    rows=db.sql("""select kind,count(*),count(distinct batch_id),countif(eligible),countif(contains(lower(inputs),'insider'))
      from edges group by kind order by kind""").fetchall()
    check(rows==[('main',76296,1716,0,0),('mvp',528,528,0,0)],'批次')
    return dict(manifest=sha(p),check=sha(r),factors=527,components=578,fields=sorted(fields),
        matched=[list(x) for x in refs],batches=[list(x) for x in rows],missing=sum(bool(c['missing']) for c in components),
        mvp={c['source_id']:c['direct'] for c in components if c['source_id'] in ['TALIB::ROC','TALIB::NATR','JKP153:ret_12_1','JKP153:gp_at']},
        limits='仅检查冻结的组件直接字段和批次登记，不替代所有间接依赖排查、用途或因子验收。')
def group(form,code,reason,price,notes,aligned,flags,located):
    cat='OTHER';purpose='CHECK_TERMS'
    if code in {'S','P'}:cat='TRADE';purpose='CHECK_COLUMN_8'
    elif code in {'C','M','X','O'}:cat='EXERCISE';purpose='CHECK_COLUMN_2'
    elif code=='A':cat='AWARD_OR_OTHER'
    if not located:purpose='HOLD_LINK'
    if flags:purpose='HOLD_VERSION'
    if not located:state='UNLINKED'
    elif price=='':state='EMPTY'
    else:
        x=Decimal(price);state='ZERO' if not x else 'POSITIVE' if x>0 else 'REVIEW'
    return (form,code,cat,reason,state,notes,aligned,purpose)
def notes(q,archives):
    p=Z/(q+'.zip');check(sha(p)==archives[q],'原季')
    lookup={}
    with zipfile.ZipFile(p) as z:
        n,=[n for n in z.namelist() if Path(n).name.upper()=='DERIV_TRANS.TSV']
        with z.open(n) as f:
            it=csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),delimiter='\t',strict=True)
            names=next(it);keys=[names.index(x) for x in ('ACCESSION_NUMBER','DERIV_TRANS_SK','TRANS_PRICEPERSHARE_FN','CONV_EXERCISE_PRICE_FN')]
            for row in it:
                if not row:continue
                acc,sk,pr,ex=[row[i] for i in keys]
                lookup[acc,sk]=('BOTH' if ex else 'TRADE') if pr else ('EXERCISE' if ex else 'NONE')
    return lookup
def run():
    source=verify();a=read(TASKS);guard(OUT,4<<30)
    check(sha(TASKS)=='7ed79fa5354ef2089bc43bd13056c24b6ad32d10370af75c9e4de538e88bffb3','冻结')
    check(a['binding']==sha(RULES),'政策')
    archives=read(REPORT)['archives'];sums=Counter();risks=Counter();documents=set()
    with connect() as db:
        deps=dependencies(db)
        for yr,h in sorted(a['parts'].items()):
            guard(OUT,4<<30)
            m=OUT/yr/'回执.json';g=OUT/yr/'情形.parquet'
            p=SOURCE/yr/'价格分层.parquet';meta=SOURCE/yr/'分区.json'
            check(sha(m)==h and sha(g)==read(m)['sha256'] and sha(meta)==source['parts'][yr] and sha(p)==read(meta)['sha256'],'年分区')
            db.read_parquet(str(p)).create_view('raw_keys',replace=True)
            db.read_parquet(str(g)).create_view('fresh_keys',replace=True)
            cols=','.join(db.sql('select * from raw_keys limit 0').columns)
            for x,y in [('raw_keys','fresh_keys'),('fresh_keys','raw_keys')]:
                check(not db.sql(f'select {cols} from {x} except all select {cols} from {y} limit 1').fetchall(),'原始值与重复数')
            rows=db.sql("""select formtype,tcode,reason,price,raw_name_equal,raw_ticker_equal,date_check,flags,located,q,acc,sk,
                 category,price_state,notes,raw_alignment,purpose from fresh_keys order by q""").fetchall()
            old=None;counts=Counter()
            for form,code,reason,price,name,ticker,date,flags,loc,q,acc,sk,cat,state,note,aligned,purpose in rows:
                if loc and q!=old:lookup=notes(q,archives);old=q
                key=group(form,code,reason,price,lookup[acc,sk] if loc else 'UNLINKED',bool(name and ticker and date=='EXACT'),flags,loc)
                if key!=(form,code,cat,reason,state,note,aligned,purpose):raise ValueError((yr,acc,sk))
                counts[key]+=1;sums[reason]+=1
                if cat=='TRADE' and reason=='EXERCISE_EXACT':
                    risks[state]+=1;documents.add(acc)
                    if note!='NONE':risks['noted']+=1
                    if note=='NONE' and state=='POSITIVE' and aligned:risks['screen_priority']+=1
            check(counts==Counter({tuple(v[:-1]):v[-1] for v in read(m)['groups']}),'按年分组')
            if int(yr)%5==0:print(yr,sum(sums.values()),flush=True)
    check(dict(sums)==source['counts'] and risks['POSITIVE']==7285 and risks['ZERO']==1841,'年度总计')
    print(save_new(PROOF,dict(source=sha(TASKS),program=sha(SCRIPT),snapshot=V,plan=sha(PLAN),version=RULE,
        counts=dict(sums),trade=dict(risks),trade_accessions=len(documents),dependencies=deps,eligible=False,applied=0)),
        dict(risks),len(documents),deps['matched'])
if __name__=='__main__':
    with external_output_lock(M/'申报情形复核.lock'):run()
