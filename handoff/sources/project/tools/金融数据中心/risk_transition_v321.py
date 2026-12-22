"""Risk-only evidence at the frozen seed. No estimates or implied prices used as input."""
from pathlib import Path
from datetime import datetime
from fractions import Fraction as F
from tempfile import TemporaryDirectory
from collections import defaultdict,Counter
import csv
from center import guard,check,sha,M,read,write,external_output_lock
from trial_v32 import bind,TARGET,task_check,csvfile,record,clock
from trial_risk_v32 import parts,SEED,frame
from verify_trial_v32 import rows
from security_transition_v321 import alert,REPORT as SOURCE,RISK,R2,SRC
from compare_volume_v321 import a
from normalize import connect
from watch_actions_dec16 import records
from terminal_docs_v32 import verify_doc,RAW
from filing_history import clean
from exchange_status_v32 import history

CODE=Path(__file__).resolve()
OUT=TARGET/('风险复查-'+sha(CODE)[:12])
REPORT=OUT/'时点与精度.json'
SEC='1692415/000149315226014158/form10-k.htm'


def codx(pins,events):
    sec=verify_doc(SEC)
    bind(RAW/SEC,'d270c0a055a7abfce7f4515f79e0652153a001cc2a2faab75a5875136c2b1e16',pins)
    text=clean((RAW/SEC).read_text(errors='replace'))
    for line in ['suspended from trading on The Nasdaq Capital Market effective at the open of trading on January 14, 2026',
                 'resumed trading on Nasdaq effective with the open of the market on March 11, 2026']:
        check(line in text,'market timeline')
    for day,kind in [('2026-01-14','Issue Suspensions'),('2026-03-11','Security Additions')]:
        check(any(x[:2]==(day,kind) for x in events['CODX']),'Nasdaq')
    for k,h,factor,stamp,cusip in [
        ('2025-719','de0f4ecf5a9c7a1bb211bdb6033208512c738ae8599c1351a2259c8932bfb8b5',30,'January 2, 2026','189763204'),
        ('2026-850','78d4cddb9368cdbaa81ef2253e9d77f7d4cb6d1d62d822bf903096d8870e4d60',25,'November 24, 2026','189763303')]:
        t,_=alert(k,h,pins)
        check(all(x in t for x in ['(CODX)','(1-'+str(factor)+')',stamp,cusip]),'split')
    return sec


def prices(db,pins,flags,actions):
    old=parts('stocks',clock(read(R2)['cutoff']),pins)
    db.read_parquet(old,hive_partitioning=False).create_view('prices')
    query=db.execute
    table=['代码 事件日 类别 供应商比例 前交易日 前日未复权 前日已调整 当日未复权 当日已调整 隐含比例 相对偏差% 假设千分位舍入可解释 Kibot前收 Kibot当日收盘 仅替换前收后的相对偏差%'.split()]
    raw=query("""select ticker,date,close,closeunadj,lag(close) over w,lag(closeunadj) over w,lag(date) over w
        from prices where ticker in (select unnest(?)) and date>='2018-01-02'
        window w as(partition by ticker order by date) order by ticker,date""",[sorted(flags)]).fetchall()
    ks=a.K/'核对索引.json'
    a.pin(pins,ks,'7e402f1fe03de2d477cbd451b3e9c8c147964997a64a9256c83fb5c38368d1b7')
    reg=a.K/'规则与范围.json'
    a.pin(pins,reg,read(ks)['binding'])
    info=read(reg)['sources']['raw']
    # Joint feasibility over all four independently rounded closes, without changing 0.2% gate.
    eps=F(1,2000)
    for t,d,c,u,pc,pu,prev in raw:
        if flags[t]!=d and (t,d)!=('CODX','2026-11-24'):continue
        kind,scale=actions[t,d]
        s=F(scale)
        x,y,z,w=map(F,(c,u,pc,pu))
        check(min(x,y,z,w)>eps,'price domain')
        mid=x*w/(y*z)
        lo=(x-eps)*(w-eps)/((y+eps)*(z+eps))
        hi=(x+eps)*(w+eps)/((y-eps)*(z-eps))
        check((abs(mid/s-1)>F(1,500))==(d==flags[t]),'frozen diagnostic')
        other={}
        if t in info:
            f=(a.RAW.parent/'raw'/(t+'.csv')).resolve()
            bind(f,info[t]['sha256'],pins)
            with f.open(encoding='utf-8-sig') as stream:
                for row in csv.reader(stream):
                    day=datetime.strptime(row[0],'%m/%d/%Y').date().isoformat()
                    if day in (prev,d):
                        check(day not in other,'secondary duplicate')
                        other[day]=row[4]
        test=float(100*abs((x*F(other[prev])/(y*z))/s-1)) if prev in other else None
        if t=='CODX' and d=='2026-01-02':
            check(pu=='0.169' and other[prev]=='0.1686' and x*F(other[prev])*30==y*z and other[d]=='5.63' and u=='5.56','decimal evidence')
        table.append([t,d,kind,scale,prev,pu,pc,u,c,float(mid),float(abs(mid/s-1)*100),lo<=s<=hi,other.get(prev),other.get(d),test])
    check(len(table)==len(flags)+2,'events')
    gap=query("""select date,volume from prices where ticker='CODX' and date>='2026-01-14' and date<'2026-03-11' order by date""").fetchall()
    check(len(gap)==len({d for d,v in gap})==38 and all(F(v)>0 for _,v in gap),'suspension prices')
    return table,[['日期','供应商成交量','场所证据'],*[[d,v,'Nasdaq 暂停，其他交易场所的具体成交另核'] for d,v in gap]]


def run():
    task_check()
    pins={}
    guard(OUT,3<<30)
    bind(SOURCE,'a81b9dcdd53e5bce1bf23c364ab4b4b4f339dd889b1b7b5c48e79e7fee8dd083',pins)
    bind(R2,'3ba29298d3ef4866cdcc3b3a806ad56a146611782da9f305e6420e4dcc5a928d',pins)
    bind(SRC/'收件.json','d755fc85cf382b0c029d526382335aa362f1bed3f854ed24c5e4ac8d07f2de27',pins)
    pages,events,_=history()
    check(pages==read(SOURCE)['pages'],'source')
    sec=codx(pins,events)
    r=read(SRC/'收件.json')['pages']['actions']
    path=Path(r['path'])
    bind(path,r['sha256'],pins)
    actions={}
    for r in records(path):
        if r['date']>=SEED and r['action'] in ('split','adrratiosplit'):
            actions[r['ticker'],r['date']]=(r['action'],r['value'])
    flags={}
    scope=['频率 永久编号 代码 观察日 首个行情日 原状态 复查结果 复查NATR14% 观察日前暂停或删除日 之后提示日 新增日'.split()]
    held=Counter()
    for line in ('long','short'):
        folder,doc,_,pool=frame(line,pins)
        f=RISK/(line+'.csv')
        bind(f,'5d11a05e9d1863197e068ce836c2622d4c3fb26768d812ed1fe7f356c4329485' if line=='long' else 'e0842fb00d9e05ff439528b9937f6ce2412ebf3c2f2b18a98097eac197ce4917',pins)
        if line=='short':
            risk=R2.parent/'波动变化.csv'
            bind(risk,read(R2)['files'][risk.name],pins)
            current={x['永久ID']:x['新NATR14%'] for x in rows(risk)}
        for x in rows(f):
            t,s,d=x['代码'],x['永久ID'],x['风险观察日']
            check(pool[t]['security_id']==s and d<=doc['signal'],'scope')
            if x['状态或缺口']=='拆股调整比例待核':
                check(flags.setdefault(t,x['核对日或首个异常日'])==x['核对日或首个异常日'],'date')
            val=x['快照NATR14%'] if line=='long' else current[s]
            z=sorted(day for day,k,*_ in events[t] if k in ('Issue Suspensions','Issue Deletions'))
            prior=[day for day in z if day<=d]
            later=[day for day in z if day>d]
            adds=[day for day,k,*_ in events[t] if k=='Security Additions' and day<=d]
            status='仅快照诊断' if val else x['状态或缺口']
            if val and prior:
                status='跨同码换券隔离' if t=='TTGT' else '跨暂停期场所待核'
                held[t]+=1
                val=None
            if val and adds:status='跨新增日，原市场连续性待核'
            scope.append([line,s,t,d,x['供应商首个价格日'],x['状态或缺口'],status,val,','.join(prior),','.join(later),','.join(adds)])
    check(len(scope)==5284 and held=={'TTGT':2,'GURE':2,'BKYI':2} and len(flags)==19,'scope')
    with connect() as db:cases,other=prices(db,pins,flags,actions)
    with TemporaryDirectory(dir=TARGET) as td:
        tmp=Path(td)/'out'
        tmp.mkdir()
        for name,table in [('逐股风险.csv',scope),('拆并股复核.csv',cases),('CODX场所缺口.csv',other)]:csvfile(tmp/name,table)
        proof=dict(code=sha(CODE),pins=pins,sec=sec,held=dict(held),rounding=sum(x[11] for x in cases[1:] if x[1]==flags[x[0]]),
               grade='C',formal=False,returns_read=False,files={p.name:sha(p) for p in sorted(tmp.iterdir())},
               scope='历史风险输入复核。跨券隔离，跨停牌不推断持续交易。保留初筛原行，新增日仅作场所线索。千分位舍入为诊断假设，Kibot 为同码线索，未替换或重定容差。')
        write(tmp/REPORT.name,proof)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==proof and all(sha(OUT/k)==h for k,h in proof['files'].items()),'readback')
        record('03',REPORT)
        print(REPORT,sha(REPORT),proof['rounding'],held)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):run()
