from issuer_spells import (M,O,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,VERSION,
    TemporaryDirectory,persist,prepare,INDEX,FILES,REPORT as FIRST,POLICY as BASE)
from insider_index import ROOT
from zipfile import ZipFile
import csv,io,json
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
from issuer_spells_clock import REPORT as TIME,REPLAY,GP
from research_gp_packages import REPORT as NUM
from datetime import datetime
from collections import defaultdict,Counter
from decimal import Decimal
DEST=OUT/'交叉身份时钟独立验收'
REPORT=DEST/'申报时点与第四季反查.json'
POLICY=dict(BASE,目标='独立从申报位置复验时刻和截止，核对跨主体毛利差异的年度与季度关系。',
 范围='全部选定 87507 个申报键、旧观察双方时点、2161条主体任务及期间线索下的毛利不等项。',
 输入='两版 SEC 原索引、季度金额证据、跨主体对照和冻结财报年度及季度行。',
 判断规则='原位置查主体、申报号、表单与时刻。按 UTC 分别核对。年报减前三季和收入减成本都按原始十进制比较。不得据此改值。',
 业务边界='同一主体的多份 SEC 材料不独立证明会计连续性。年度差分只用于解释供应商第四季取值，不推断差异成因已证实。',
 输出='每条争议的五个财务输入、季报与供应商差额、双版本时刻归类和原观察计数。',
 独立验收='独立使用 Python 解析日期与金额，逐条核验索引、受理时刻、原观察和季包回读。')
def init(db):
    pins={}
    def pin(p,h):
        check(sha(p)==h,'证据 '+p.name);pins[str(p)]=h;return read(p)
    t=pin(TIME,'cde5a1ed9bf97cc2de1d7519987c1ab33cb97706d9731ebe34ddc99c66341f71')
    check(all(sha(Path(k))==h for k,h in t['source'].items()),'时钟输入')
    for z,views in [(TIME,{'r0':'两版原索引','tm':'时钟','ct':'原观察对照','sig':'时点分类','ev':'期间线索','rx':'原行归类','gp':'原报对照'}),
        (REPLAY,{'issues':'观察位置','hot':'历史主体原行'}),(GP,{'g':'身份核查'}),(NUM,{'amount':'金额定位'})]:
        if z==NUM:pin(z,'0511fc47d2fb33314992583ce0da64831b0928583d8996fb5ea6c986fcb91d6b')
        for view,f in views.items():
            p=z.parent/(f+'.parquet');h=read(z)['files'][p.name]
            check(sha(p)==h,'输入 '+f);pins[str(p)]=h;db.read_parquet(str(p)).create_view(view)
    manifest=O/'02_标准化数据/fundamentals'/V/'manifest.json'
    originals=pin(manifest,'c224e0d0465d9043c92a4d50a85ec922296b37838259e9a911a47ae208e1639c')
    tk=O/'02_标准化数据/tickers'/V/'data.parquet'
    check(sha(tk)=='951602af0f8b358005817a7f562b057c489ee9c13f0910fae9c3ded897938063','币种来源')
    pins[str(tk)]=sha(tk);db.read_parquet(str(tk)).create_view('tickers')
    paths=[p for p in originals['files'] if '2013'<=Path(p).parent.name[-4:]<='2018']
    check(len(paths)==6 and all(sha(Path(p))==originals['files'][p] for p in paths),'财务来源')
    for p in paths:pins[p]=originals['files'][p]
    db.read_parquet(paths,hive_partitioning=False).create_view('fin')
    db.execute("set timezone='UTC'")
    return pins

def clocks(db):
    q=db.execute;refs={};states=Counter()
    for batch,flag in [('earlier',False),('later',True)]:
        p,=[Path(k) for k in read(TIME)['source'] if k.endswith('/submissions.zip') and ('submissions-20261212' in k)==flag]
        with ZipFile(p) as z:
            prev=None
            for issuer,acc,name,j,form,day,stamp,period in q("""select issuer,acc,member_name,ordinal0,form0,filed,stamp,period0
                    from r0 where batch=? order by member_name,ordinal0""",[batch]).fetchall():
                if name!=prev:
                    entry=json.loads(z.read(name));obj=entry['filings']['recent'] if 'filings' in entry else entry;prev=name
                check(name.startswith('CIK'+issuer) and
                   [obj[k][j] or None for k in ('accessionNumber','form','filingDate','acceptanceDateTime','reportDate')]
                   ==[acc,form,day,stamp,period] and (batch,acc) not in refs,'原件行')
                at=datetime.fromisoformat(stamp)
                check(at.utcoffset() is not None,'时区')
                refs[batch,acc]=(issuer,form,day,at)
    for issuer,acc,kind,dt,family,clock in q('select issuer,acc,kind,dt,family,clock_state from tm').fetchall():
        x,y=[refs.get((b,acc)) for b in ['earlier','later']]
        state='MISSING' if not x or not y else 'HEADER' if x[:3]!=y[:3] or x[:3]!=(issuer,kind,dt) else 'SHIFT' if x[3]!=y[3] else 'AGREE'
        check(clock==state,'表单状态');states[state]+=1
    labels={}
    for id,d,month,phase,acc,issuer,cur,orig,cut,position in q("""select id,d,monthly,phase,acc,issuer,master_cik,orig,cutoff_utc,position0 from ct""").fetchall():
        if not orig or issuer==cur:continue
        at=datetime.fromisoformat(cut)
        a,b=[refs[z,acc][-1] for z in ('earlier','later')]
        check(a==b and position==('BOTH_BEFORE' if a<=at else 'BOTH_AFTER'),'截止')
        key=(id,d,month,phase)
        labels[key]=labels.get(key,0)+int(a<=at)
    check(labels=={(i,d,m,k):n for i,d,m,k,n in q('select id,d,monthly,phase,prior_agree from sig').fetchall()},'逐点')
    check(not q("""select 1 from issues i where finding in ('DIFFERENT','MIXED') and
        not exists(select 1 from sig s where s.id=i.id and s.d=i.d and s.monthly=i.monthly and s.phase=i.phase)""").fetchall(),'观察缺口')
    supported=set()
    for idx,acc,adsh,dt,lo,earlier,issuer in q('select idx,acc,adsh,dt,lo,earlier,issuer from ev').fetchall():
        first=[refs[z,acc] for z in ('earlier','later')];last=[refs[z,adsh] for z in ('earlier','later')]
        expected=max(x[3] for x in first)<min(x[3] for x in last)
        check(expected==earlier and all(x[0]==issuer for x in first+last),'先后')
        if earlier:supported.add((idx,adsh))
    check(supported==set(q('select idx,adsh from gp where fiscal_before').fetchall()) & set(q('select idx,adsh from ev where earlier').fetchall())
        and {x[0] for x in supported}=={r[0] for r in q('select idx from rx where matched>0').fetchall()},'期间')
    return dict(records=len(refs),states=dict(states),observations=len(labels),both_before=len({k[:3] for k,v in labels.items() if v}),gp=len(supported))

def assess(db):
    stats=clocks(db);q=db.execute
    q("""create temp table six as select rx.idx,rx.ticker,g.fiscalperiod,g.reportperiod,gp.issuer,gp.adsh,rx.uses,g.gp,g.currency,
        a.package,a.num_line,a.version,a.value,a.qtrs,a.uom,a.ddate from rx join gp using(idx) join g using(idx)
        join amount a using(idx,adsh) where rx.stable>0 and gp.gp_check='DIFFERENT' and a.tag='GrossProfit' and a.same_unit""")
    q("""create temp table entries as select s.idx,s.ticker,f.fiscalperiod,f.dimension,f.date,f.reportperiod,t.currency as master_currency,f.revenue,f.cor,f.gp,
         f.assets,f.fxusd,f.revenueusd from six s join fin f on f.ticker=s.ticker and left(s.fiscalperiod,4)=left(f.fiscalperiod,4)
         and f.dimension in ('ARQ','ARY') join tickers t on t.ticker=f.ticker and t."table"='fundamentals'""")
    check(q("""select count(*),countif(master_currency='USD' and fxusd::decimal(38,8)=1
        and revenueusd::bigint=revenue::bigint) from entries""").fetchall()==[(30,30)],'主档币种和逐期汇兑对照')
    test=[];uses=0
    for idx,ticker,period,end,issuer,adsh,n,amount,ccy,package,line,version,value,nq,unit,dt in q("select * from six order by idx").fetchall():
        parts=q('select fiscalperiod,dimension,date,reportperiod,master_currency,revenue,cor,gp from entries where idx=? order by 1',[idx]).fetchall()
        check(len(parts)==5 and {r[0][-2:] for r in parts}=={'FY','Q1','Q2','Q3','Q4'} and unit==ccy and nq=='1'
            and period.endswith('-Q4') and dt==end.replace('-',''),'期间')
        amounts={}
        for tag,dim,day,rp,currency,rev,cost,gross in parts:
            check(currency==unit and dim==('ARY' if tag.endswith('FY') else 'ARQ') and
              Decimal(rev)-Decimal(cost)==Decimal(gross) and rp<=day,'财务输入')
            if tag.endswith(('FY','Q4')):check(rp==end,'年末')
            amounts[tag[-2:]]=Decimal(gross)
        derived=amounts['FY']-sum(amounts['Q'+str(i)] for i in range(1,4))
        check(Decimal(amount)==amounts['Q4']!=Decimal(value),'第四季')
        test.append([idx,ticker,amount,str(derived),value,str(Decimal(value)-Decimal(amount)),derived==Decimal(amount)])
        uses+=n
    check(len(test)==6,'分母')
    stats.update(q4=test,uses=uses)
    return stats
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('第四季对照','six','idx'),('原年度及各季','entries','idx,fiscalperiod')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
