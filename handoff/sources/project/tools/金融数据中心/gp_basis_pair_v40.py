"""Independent two-clock comparison for all long methods, split-aware and weight-preserving."""
from pathlib import Path
from tempfile import TemporaryDirectory
from decimal import Decimal as D
from statistics import fmean
from collections import defaultdict
from math import fsum,isclose
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha,inputs
from gp_open_pair_v40 import OUT as FIRST
from gp_months_v40 import X,Y,bind,rows,save
from gp_key_rights_v40 import OUT as K
from fee_match_v40 import OUT as FEE
from venue_dates_v40 import RAW,verify_doc,compact,clean
from kibot_reference import inventory,BRANCH,LEDGER
CODE=Path(__file__).resolve()
OUT=X/('长线双时点单位复核-'+sha(CODE)[:12])
NOTE='原价格不改。只比较冻结名单两端同码可比价格，用申报证据处理 LIVE 的异源原股口径。其他差异分列，不据此修订原件或推定全样本覆盖。'
def run(db,td):
    pins=inputs(db)
    db.fetchall()
    bind(pins,Y,'825b3fdb27ff71bb15ec3ce0d64e7d463c46cf775eb45600f1b47818be31e784','一日延迟逐股.parquet')
    bind(pins,K,'f177b0f2346a77a262e35bb4d906fd8588c0b3dd39891b6d0148be461d1321f0','逐月权益试算.csv')
    bind(pins,FIRST,'45ea0ee3d1a2bbf4f7eab32f854b0ac3d76d655c1ff1c52fdacc2aa7472ade62','长线对照汇总.csv','逐股开盘复算.csv')
    bind(pins,FEE,'bd919be267dd9b274533db5ce8f6714d139421810fdc641e7227e0afb8845419','同窗费用复算.csv')
    for rel,key,term in [('1045742/000168316816000786/live_8k.htm','d23df1b186212a6c3da186ea6f64ae5f967824199068b86d85558fbb9697243d','market opening on december 8, 2016'),
                         ('1045742/000168316816000786/live_8k-ex0315.htm','4ec8e95724f57e58521cc6126ecce4b1fe08a11feab951501ce74958ca3df0f7','for every six (6) shares')]:
        doc=verify_doc(rel)
        p=RAW/rel
        check(doc['sha256']==key and term in compact(clean(p.read_text(errors='replace'))),'LIVE terms')
        pins[str(p)]=key
        pins[str(p.with_suffix('.htm.json'))]=doc['receipt']
    db.read_parquet(str(Y/'一日延迟逐股.parquet')).create_view('panel')
    q=db.execute
    check(q("""select count(*) from tickers where permaticker='196755' and ticker='LIVE' and "table"='stocks'
        and ends_with(secfilings,'0001045742')""").fetchone()==(1,),'LIVE identity')
    cur=q("""with data as (
       select d,sid,ticker,cm,cg,eq,scored_n n,0 t,en dt1,ex dt2,op1 x,op2 y,ret r,extra cash from panel where lane='long'
       union all
       select d,sid,ticker,cm,cg,eq,scored_n,1,start2,end2,a,b,new_price,new_extra from panel where lane='long')
       select z.*,act.date::date split_day,act.value::double factor from data z left join actions act on z.ticker=act.ticker
         and act.action='split' and act.date::date>dt1 and act.date::date<=dt2 order by z.ticker,z.d,z.t""")
    names=[f[0] for f in cur.description]
    work=[dict(zip(names,r)) for r in cur.fetchall()]
    check(len(work)==55396 and len(set((r['d'],r['sid'],r['t']) for r in work))==55396,'unique')
    dates=defaultdict(set)
    for z in work:
        check(2015<=z['d'].year and z['d']<z['dt1']<z['dt2'] and z['dt2'].year<=2020,'clock')
        dates[z['ticker']].update([z['dt1'],z['dt2']])
    reg=inventory()['split']
    pins[str(LEDGER)]=sha(LEDGER)
    bars={}
    for sym,days in dates.items():
        if sym not in reg:continue
        p=BRANCH/'raw/kibot/split'/(sym+'.csv')
        check(p.resolve().is_relative_to(M.parents[1].resolve()) and sha(p)==reg[sym]['sha256'],'quote source')
        pins[str(p.resolve())]=reg[sym]['sha256']
        tokens={dt.strftime('%m/%d/%Y'):dt for dt in days}
        with p.open() as stream:
            for line,raw in enumerate(stream,1):
                token=raw.partition(',')[0]
                if token not in tokens:continue
                dt=tokens[token]
                op,hi,lo,close,vol=map(D,raw.split(',')[1:])
                check((sym,dt) not in bars,'duplicate')
                bars[sym,dt]=(op,line) if 0<lo<=op<=hi and vol>0 else None
    by=defaultdict(list)
    for z in work:
        sym=z['ticker']
        left=bars.get((sym,z['dt1']))
        right=bars.get((sym,z['dt2']))
        z.update(first=left[0] if left else None,last=right[0] if right else None,first_row=left[1] if left else None,
                 last_row=right[1] if right else None,basis=None,other=None,diff=None,ratio_gap=None)
        if left and right and z['r'] is not None:
            scale=D(1)
            if sym=='LIVE' and z['split_day']:
                check(str(z['split_day'])=='2016-12-08' and abs(z['factor']-1/6)<1e-8 and
                      z['sid']=='SHARADAR:196755' and left[0]*6==D(str(z['x'])) and right[0]==D(str(z['y'])),'price units')
                scale=D(6)
            r2=right[0]/(left[0]*scale)-1
            gross=D(str(z['y']))/D(str(z['x']))
            check(abs(float(gross-1)-z['r'])<1e-9,'recompute')
            z.update(basis=int(scale),other=float(r2),diff=float(r2+1-gross),ratio_gap=float((1+r2)/gross-1))
        by[z['t'],str(z['d'])].append(z)
    check(sum(r['basis']==6 for r in work)==2,'both LIVE dates')
    save(td/'双时点跨拆股.csv',[z for z in work if z['split_day']])
    save(td/'双时点逐股.csv',work)
    fee={(r['method'],r['scope'],int(r['shift']),r['segment']):r for r in rows(FEE/'同窗费用复算.csv')
        if r['cap']=='stress' and r['baseline']=='both'}
    months=rows(K/'逐月权益试算.csv')
    orig={z['sig'] for z in months if int(z['both_lo_rank'])<=3}
    prior={(r['method'],r['scope']):r for r in rows(FIRST/'长线对照汇总.csv') if r['segment']=='all'}
    output=[]
    for t in (0,1):
        stats=[]
        for item in months:
            a=by[t,item['sig']]
            n=len(a)
            check(n==int(item['n']),'universe')
            for m in ['cg','cm','eq']:
                for s,k in [('top20',20),('fifth',(n+4)//5)]:
                    wt=lambda z:100*(1./k if z[m]<=k else 0.)-100/n
                    check(sum(r[m]<=k for r in a)==k and abs(fsum(wt(z) for z in a))<1e-9,'balance')
                    comp=[r for r in a if r['diff'] is not None]
                    gross=fsum(wt(z)*z[f] for f in ('r','cash') for z in a if z[f] is not None)
                    diff=fsum(wt(z)*z['diff'] for z in comp)
                    stats.append(dict(t=t,method=m,scope=s,sig=item['sig'],n=n,k=k,common=len(comp),
                       chosen=sum(z[m]<=k for z in comp),gross=gross,change=diff,
                       gap1=sum(abs(z['ratio_gap'])>.01 for z in comp),gap10=sum(abs(z['ratio_gap'])>.1 for z in comp),
                       split=sum(z['split_day'] is not None for z in comp),
                       diff_no_split=fsum(wt(z)*z['diff'] for z in comp if not z['split_day']),
                       live_error=fsum(wt(z)*float(z['last']/z['first']*5/6) for z in comp if z['basis']==6)))
        save(td/f'方法逐期-{t}.csv',stats)
        for m in ['cm','cg','eq']:
            for scope in ['top20','fifth']:
                a=[r for r in stats if r['method']==m and r['scope']==scope]
                for tag,part in [('all',a),('first',a[:35]),('last',a[35:]),('rest',[z for z in a if z['sig'] not in orig])]:
                    z=dict(shift=t,method=m,scope=scope,segment=tag,periods=len(part))
                    for k in ('n','k','common','chosen','gap1','gap10','split'):z[k]=sum(v[k] for v in part)
                    for k in ('gross','change','diff_no_split','live_error'):z[k]=fmean(v[k] for v in part)
                    if t==1 and tag=='all':
                        check(abs(z['change']+z['live_error']-float(prior[m,scope]['delta_pp']))<1e-10,'old ratio audit')
                    if tag=='rest' and not (m=='cg' and scope=='fifth' and t==1):continue
                    if tag!='rest':
                        f=fee[m,scope,t,tag]
                        check(abs(z['gross']-float(f['known_pp']))<1e-10,'gross')
                    for b in ['lo','hi']:
                        z[b]=float(f['other25_pp_'+b]) if tag!='rest' else fmean(float(r['both_'+b]) for r in months if r['sig'] not in orig)
                        z['with_other_'+b]=z[b]+z['change']
                    output.append(z)
    save(td/'单位一致后贡献变化.csv',output)
    return pins,dict(windows=len(work),months=len(by),live_fixes=2,summaries=len(output),accounted=False)
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                pins,stats=run(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,stats=stats,grade='C',formal=False,
                   note=NOTE,files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(all(sha(OUT/k)==h for k,h in doc['files'].items()) and all(sha(Path(k))==h for k,h in doc['pins'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'),doc['stats'])

