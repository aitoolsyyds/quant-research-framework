"""Versioned diagnostic rankings. Reads only as-of input snapshots. Never writes to Portal."""
from collections import Counter,defaultdict
from contextlib import closing
from datetime import datetime,timezone
from fractions import Fraction as F
from pathlib import Path
from tempfile import TemporaryDirectory
import csv,json,sys,sqlite3,hashlib,os
from center import ROOT,M,guard,external_output_lock,sha,read,write,check
from normalize import connect
from research_v3 import PLAN,percentiles,clock
from check_watch_inputs_dec16 import SRC,PINS,DAYS

HERE=Path(__file__).resolve()
TASK=M/'V3.2任务.json'
DB=M/'V3.2任务.sqlite3'
TARGET=ROOT/'因子历史库/研究与榜单/V3.2试排'
PRIOR=M/'V3.1研究输入'
FISCAL=PRIOR/'c3a599327938c995/十一月末原报金额直核.json'
EVENT=PRIOR/'ceac57c6e120ad59/当期证券待核分流.json'
LABELS={'momentum_12_1':'长线动量','gross_profit_assets':'长线毛利资产比（年报直核）','equal_weight':'长线等权',
        'roc10_trend':'短线追涨','roc10_reversal':'短线反转'}
NOTES=['12 个连续月末复权收盘价的首尾涨幅较高','年报直接核实的毛利占总资产比重较高','交集内两项百分位各占一半',
       '10 个交易日涨幅排名靠前','10 个交易日涨幅排名靠后，按反向百分位展示']
TRIAL='research_trial_v32'
def task_check():
    guard(TARGET,1<<30)
    check(sha(TASK)=='57867fd052d0e348c84fa9dcdb01b3d893933188118a094ade4828ab0dbafb24','plan')
    plan=read(TASK)
    check(plan['variants']==list(LABELS) and plan['trial']==TRIAL and str(TARGET)==plan['output']
          and not plan['trial_to_current'] and not plan['production'],'trial isolation')
    for path,folder,key in [(HERE.with_name('V3.2执行手册.md'),M,'manual'),
       (HERE.parents[1]/'历史因子批次/V3.2批次执行手册.md',PLAN,'batch')]:
        check(sha(path)==sha(folder/path.name)==plan[key],key)
    with closing(sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True)) as con:
        check(dict(con.execute('select * from tasks'))==dict.fromkeys(plan['tasks'],sha(TASK)),'task binding')
        for p,h in con.execute('select receipt,digest from evidence'):
            check(sha(Path(p))==h,'prior evidence')
    return plan


def bind(p,h,trace):
    check(p.resolve().is_relative_to(ROOT) and sha(p)==h,p.name)
    trace[str(p)]=h
    return str(p)


def data(line,db,trace):
    snap=SRC/(line+'.json')
    bind(snap,PINS[line],trace)
    doc=read(snap)
    meta=doc['meta']
    days=meta['signal_days']
    cut=clock(meta['clock'])
    check(days==DAYS[line] and not meta['outcomes_read'] and
          max(map(clock,meta['received'].values()))<=min(cut,datetime.now(timezone.utc)),'clock')
    files={Path(p).name:Path(bind(Path(p),v,trace)) for p,v in doc['sources'].items()}
    rows=doc['rows']
    pool={r['symbol']:r for r in rows if r['decision']=='ELIGIBLE_OBSERVED'}
    check(len(rows)==len({x['symbol'] for x in rows})==meta['universe_union'] and
          len(pool)==meta['decision_counts']['ELIGIBLE_OBSERVED']==len({x['security_id'] for x in pool.values()}),'scope')
    q=db.execute
    quotes=defaultdict(dict)
    actions=defaultdict(set)
    reports={}
    def linked(report,digest,name):
        bind(report,digest,trace)
        return bind(report.parent/name,read(report)['files'][name],trace)
    if line=='short':
        events=linked(EVENT,'4a88ed596b1c16f1f156605e03fe8d3a844279ced648eb12ef705e558be73bc9','截止前已收事件.parquet')
        for t,kind,stamp in q("""select symbol,event,received from read_parquet(?) where slot='pending'
               and effective_day between ? and ? and event in ('Issue Suspensions','Name/Symbol Changes','Security Additions')""",
               [events,days[0],days[-1]]).fetchall():
            check(clock(stamp)<=cut,'event clock')
            actions[t].add(kind)
        for t,r in pool.items():
            actions[t].update(set(r['actions'])-{'relation','dividend','sicchangeto','sicchangefrom'})
        paths=[str(files[d+'.csv']) for d in days]
        bars=q("""select ticker,date,close,volume,lastupdated,low,high,close from read_csv(?,all_varchar=true)""",[paths]).fetchall()
    else:
        paths=linked(FISCAL,'a2f19f27549b89a747106aaf8e1649544b4619686aca2a2905eb5b3e8adb2565','十一月末SEC金额对照.parquet')
        for sid,t,period,gp,asset,acc,filed,stamp,g,a in q("""select sid,ticker,reportperiod,gp,assets,accession,file_day,
              facts_received,gp_status,asset_status from read_parquet(?) where dimension='ARY' and currency='USD'
              and id_state='CIK_MATCH' and expected='10-K' and slot=1""",[paths]).fetchall():
            check(t in pool and pool[t]['security_id']==sid and stamp<=cut and t not in reports,'filing')
            reports[t]=(period,gp,asset,acc,filed,g,a)
        for t,other,kind,d in q("""select ticker,contraticker,action,date from read_parquet(?)
            where date between ? and ? and action not in ('dividend','relation','sicchangefrom','sicchangeto',
            'acquisitionof','spacunitseparation','listed')""",[str(files['actions.parquet']),days[0],meta['clock'][:10]]).fetchall():
            actions[t].add(kind)
            if kind in ('tickerchangeto','tickerchangefrom','mergerto','mergerfrom','spacmerger'):
                actions[other].add(kind)
        bars=q("""select ticker,date,closeadj,volume,lastupdated,low,high,close from read_parquet(?)
                where date in (select unnest(?))""",[str(files['stocks.parquet']),days]).fetchall()
    for t,d,price,volume,updated,lo,hi,close in bars:
        if t not in pool:continue
        check(d in days and d not in quotes[t],'quote key')
        quotes[t][d]=(price,volume,updated,lo,hi,close)
    return meta,rows,pool,quotes,actions,reports


def evaluate(line,meta,pool,quotes,actions,reports):
    days=meta['signal_days']
    long=line=='long'
    output={}
    for t,r in pool.items():
        sid=r['security_id']
        prices=quotes[t]
        issues=sorted(actions[t])
        general=[]
        if r['vendor_exchange']!='NASDAQ' or r['vendor_delisted']!='N' or not sid:general.append('证券资格冲突')
        if t=='GM':general.append('市场沿革另核，本次保守隔离')
        if set(issues)-{'split'}:general.append('身份或公司行动待核')
        if r['vendor_first_price_date'] and r['vendor_first_price_date']>days[-1]:general.append('上市时间待核')
        price_issues=general.copy()
        if 'split' in issues:price_issues.append('拆股调整待核')
        seq=[]
        for d in (days if long else [days[0],days[-1]]):
            if d not in prices:
                price_issues.append('缺行情 '+d)
                continue
            p,vol,updated,low,high,close=prices[d]
            if not updated or updated>meta['clock'][:10] or not all((p,vol,low,high,close)) or not (
              F(p)>0 and 0<F(low)<=F(close)<=F(high)):price_issues.append('价格或时间异常 '+d)
            elif F(vol)<=0:price_issues.append('无成交 '+d)
            else:seq.append(F(p))
        value=None if price_issues else (seq[-1]/seq[0]-1)*(1 if long else 100)
        gp=None
        fiscal_issues=general.copy()
        report=reports.get(t)
        if long:
            if not report:fiscal_issues.append('缺可核实的原始年报路径')
            elif report[-2:]!=('EQUAL','EQUAL'):fiscal_issues.append('年报直接金额未对齐')
            elif F(report[2])<=0:fiscal_issues.append('总资产非正')
            elif r['vendor_first_price_date'] and r['vendor_first_price_date']>report[0]:fiscal_issues.append('报告期早于证券行情起点')
            if not fiscal_issues:gp=F(report[1])/F(report[2])
        risks=['NATR14 未核实']
        if r['financial_status']!='N':risks.append('交易所状态 '+r['financial_status'])
        if r['missing'] or r['flagged']:risks.append('窗口有缺口或零量')
        if 'dividend' in r['actions']:risks.append('现金分配')
        if 'split' in issues:risks.append('拆股')
        output[sid]=dict(t=t,price=value,gp=gp,pwhy=price_issues,gwhy=fiscal_issues,events=issues,
                  risk='，'.join(risks),report=report,prices=[prices.get(d,[None])[0] for d in days])
    return output


def rank(values,i):
    fields=[['price'],['gp'],['price','gp'],['price'],['price']][i]
    eligible={sid:r for sid,r in values.items() if all(r[k] is not None for k in fields)}
    parts=[percentiles({sid:(-r[f] if i==4 else r[f]) for sid,r in eligible.items()}) for f in fields]
    scores={sid:sum(part[sid] for part in parts)/len(parts) for sid in eligible}
    order=sorted(scores,key=lambda sid:(-scores[sid],sid))
    return order,scores,parts


def csvfile(p,rows):
    with p.open('w',encoding='utf-8-sig',newline='') as f:
        w=csv.writer(f)
        for row in rows:
            w.writerow(["'"+x if isinstance(x,str) and x.startswith(('=','+','-','@')) else x for x in row])


def display(x):
    return '' if x is None else round(float(x),8)


def produce(line,tmp):
    trace={}
    with connect() as db:
        db.execute("set timezone='UTC'")
        meta,all_rows,pool,quotes,actions,reports=data(line,db,trace)
    values=evaluate(line,meta,pool,quotes,actions,reports)
    long=line=='long'
    signal=meta['clock'][:10] if long else meta['signal_days'][-1]
    stage='月末快照回放，目录截至11月27日' if long else '截止前快照试排，不代表收盘后名单'
    info=dict(schema=TRIAL,version='V3.2',formal=False,grade='C',line=line,signal=signal,stage=stage,
       cutoff=meta['clock'],days=meta['signal_days'],directory=meta['directory'],received=meta['received'],
       pins=trace,pool=len(pool),union=len(all_rows),breakdown=meta['decision_counts'],boards={},
       code=sha(HERE),plan=sha(TASK),risk='NATR14 未核实，不计入评分')
    csvfile(tmp/'联合清单.csv',[['代码','名称','永久ID','初筛状态','交易所状态']]+[
       [r['symbol'],r['directory_name'] or r['vendor_name'],r['security_id'],r['decision'],r['financial_status']] for r in all_rows])
    raw=[]
    for sid,r in sorted(values.items()):
        raw.append([sid,r['t'],*r['prices'],*(r['report'] or ['']*7),' '.join(r['events']),r['risk']])
    csvfile(tmp/'输入明细.csv',[['永久ID','代码',*meta['signal_days'],'报告期','毛利USD','总资产USD','SEC申报编号','申报日期','毛利核对','资产核对','待核事项','风险']]+raw)
    for i in ([0,1,2] if long else [3,4]):
        key=list(LABELS)[i]
        order,scores,parts=rank(values,i)
        hdr=['名次','代码','证券名称','百分位得分','动量%' if long else 'ROC10%','毛利资产比%','第一项百分位','第二项百分位','风险','入榜依据或未评分原因','永久ID','信号日','状态']
        board=[]
        for j,sid in enumerate(order+sorted(values.keys()-scores.keys()),1):
            r=values[sid]; t=r['t'];ok=sid in scores
            why=[] if ok else (r['pwhy'] if i!=1 else [])+(r['gwhy'] if i in (1,2) else [])
            board.append([j if ok else '',t,pool[t]['directory_name'],display(scores.get(sid)),
              display(r['price']*100 if long and r['price'] is not None else r['price']),
              display(r['gp']*100 if r['gp'] is not None else None),display(parts[0].get(sid)),
              display(parts[1].get(sid)) if len(parts)>1 else '',r['risk'],
              (NOTES[i] if j<=20 else '得分未进入前20') if ok else '，'.join(dict.fromkeys(why)),sid,signal,stage])
        top=board[:min(20,len(order))]
        csvfile(tmp/(key+'.csv'),[hdr]+board)
        csvfile(tmp/(key+'-Top20.csv'),[hdr]+top)
        info['boards'][key]=dict(name=LABELS[key],scored=len(scores),missing=len(values)-len(scores),
             top=[r[1] for r in top],status='trial' if top else 'insufficient')
    info['files']={p.name:sha(p) for p in sorted(tmp.iterdir())}
    write(tmp/'manifest.json',info)
    return info


def record(step,p):
    guard(DB)
    with closing(sqlite3.connect(DB.as_uri()+'?mode=rw',uri=True)) as con,con:
        con.execute('pragma foreign_keys=on')
        con.execute('insert or ignore into evidence values (?,?,?)',(step,str(p),sha(p)))
        check(con.execute('select digest from evidence where step=? and receipt=?',(step,str(p))).fetchone()==(sha(p),),'record')


def run(line):
    with external_output_lock(M/'V3.2.lock'):
        plan=task_check()
        if line=='status':
            print(plan['version'],plan['tasks'],plan['output'])
            return
        if line=='verify':
            from verify_trial_v32 import verify
            verify()
            return
        check(line in ('long','short'),'line')
        TARGET.mkdir(parents=True,exist_ok=True)
        with TemporaryDirectory(dir=TARGET) as temp:
            work=Path(temp)/'trial'
            work.mkdir()
            result=produce(line,work)
            dest=TARGET/(result['signal']+'-'+line+'-'+sha(work/'manifest.json')[:12])
            guard(dest)
            if not dest.exists():
                write(work/'生成时间.json',{'generated_utc':datetime.now(timezone.utc).isoformat()})
                work.rename(dest)
            p=dest/'manifest.json'
            check(read(p)==result and all(sha(dest/n)==h for n,h in result['files'].items()),'saved')
            record('07T.'+line,p)
            print(dest,sha(p),{k:(d['scored'],d['top'][:5]) for k,d in result['boards'].items()})


if __name__=='__main__':
    run(sys.argv[1])
