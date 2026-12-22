"""Conservative filing findings. Explicit intervals only, no ticker substitution or derived publication."""
from pathlib import Path
from datetime import date,timedelta
from decimal import Decimal
from collections import Counter
import hashlib
from center import M,V,check,guard,read,sha,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from field_lookup import Review
from security_timeline import FILES
from normalize import connect,quote
from symbol_documents import OUT as DOC,SOURCES,parse,POLICY as BASE
from symbol_prices import OUT as PRICE
SCRIPT=Path(__file__)
OUT=WORK/'交易代码与披露时点'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='逐项判别已发生、计划、附条件、只见新代码、临时代码和未举证。保留日期差异与受影响的真实原始键。',
    业务边界='以发行人过去式或明确当日表述作为披露依据，不独自认定历史股票池。申报接收、法律日期、交易日和供应商登记分别存放。',
    输入='完整已绑定的 SEC 申报、提取文本、行动、价格与角色对照。交易日认定另需交易所证据。',
    判断规则='仅正文明确发生且属于同一类股的日期才对照交易代码切换窗口。拟议与预计日期不作已实施声明。日期差按半开区间取出候选影响。',
    容差='原值精确比较。另试验新旧均按 0.001 最近舍入的数学相容性，最大差为 (合股数+1) × 0.0005，不用于确认真实精度或改值。',
    输出='每项结论附正文字符位置、附件编号与原始摘要。差异日关联到现有各表全部键和原行号。拆股仅验证量级和未复权价。',
    独立验收='与独立人工选取的事实和反例对照。按十进制区间和整数放大双算，通过完整键回读日期差涉及的行。日期落在研究范围外也要保存。',
    完成条件='全部事件有界定。只有已发生日期可用于差异追溯，所有来源冲突、资格与实际使用决定仍需复核。')
# Each citation is restricted to a selected span of one original attachment.
# Event key, accession suffix, sequence, span, type, first day when explicitly stated, search constraints.
DECISIONS={
'SLE':('038615','15',0,250,'REPORTED','2026-12-03',['Trading as','SUPA','December 3, 2026']),
'OPTC':('003609','1',4060,4680,'MERGER_ONLY',None,['January 27, 2011','cancelled','Form 25']),
'DDRX':('116349','1',2160,2600,'MERGER_ONLY',None,['Merger','canceled and converted']),
'LAB':('493365','1',5970,6420,'REPORTED','2026-12-09',['December 8, 2026','LAB','commenced trading','TRLN','December 9, 2026']),
'CRMT':('007890','1',1475,1760,'REPORTED','2026-12-02',['December 2, 2026','suspended','began trading','CRMTQ']),
'OMEX-2026':('493784','1',44550,44905,'PLANNED','2026-12-10',['expected','AOMC','December 10, 2026']),
'SST':('000066','1',3310,3527,'PLANNED','2026-12-02',['will begin trading','December 2, 2026','SSTO']),
'TGL':('120603','3',389,830,'PRIOR_ONLY',None,['existing ticker symbol','TGL','16 November 2026']),
'OMH':('126674','1',970,1410,'PLANNED','2026-12-08',['OMH','OMSW','December 8, 2026','will begin trading']),
'BKHA':('012883','1',11450,11794,'REPORTED','2026-11-23',['commenced trading','VESI','November 23, 2026']),
'PBK':('054112','2',11608,12540,'PLANNED','2026-11-30',['November 30, 2026','expects','POWB']),
'MACI':('122973','1',1570,1900,'COVER_ONLY',None,['EVRL','Nasdaq Global Market','Warrants','EVRLW']),
'JBDI':('055126','1',775,1260,'PLANNED','2026-12-08',['JBDI','ZYMX','Subject to','anticipates','December 8, 2026']),
'RITRF':('118258','1',4120,4625,'TEMPORARY',None,['November 12, 2026','RITRD','twenty (20) business days','RITRF']),
'ASPC':('126874','1',3220,3540,'CONDITIONAL',None,['If the Company does not request','December 9, 2026']),
'CCHH':('125486','1',1260,1610,'PLANNED','2026-12-04',['CCHH','FDVS','will take effect','December 4, 2026'])}
SPLITS={
 'LAB':(35,'2026-11-30',('045589','1',3300,4020,['1-for-35','November 30, 2026'])),
 'PBK':(20,'2026-11-30',('054112','2',11608,12132,['every 20 pre-consolidated','expects','November 30, 2026'])),
 'CCHH':(3,'2026-12-04',('125486','1',2900,3836,['for every three (3)','November 27, 2026','in the marketplace','December 4, 2026'])),
 'RITRF':(250,'2026-11-12',('118258','1',3410,4150,['cumulative 1-for-250','November 12, 2026','OTC Markets']))}
def scope():
    receipt=DOC/'原文复核.json'
    r=read(receipt)
    check(sha(receipt)=='ef0e3b018ff53f619eaeb5a29753e5876b0c99e4234bd6a751841004fca88d17'
       and all(sha(DOC/n)==h for n,h in r['refs'].items()) and not r['totals']['exceptions'],'原文')
    f=SOURCES/'原件清单.json'
    s=SOURCES/'范围.json'
    check(sha(f)==read(DOC/'规则.json')['source'] and read(f)['binding']==sha(s),'头部')
    audit=PRICE/'覆盖.json'
    check(sha(audit)=='6fc8cc8f5b35915d47b1c2ef8bfd00022e8213228b0e6b2a3fc39dca2fccaac1'
        and sha(PRICE/'stocks.parquet')==read(audit)['outputs']['stocks']['file'],'行情')
    return dict(plan=sha(PLAN),version=RULE,snapshot=V,script=sha(SCRIPT),policy=POLICY,prices=sha(audit),
          documents=sha(receipt),timeline=sha(FILES/'区间.json'),review=Review().digest)
def run():
    guard(OUT)
    cfg=scope()
    index=read(SOURCES/'范围.json')
    attached=read(SOURCES/'原件清单.json')['docs']
    text={}
    for key,ref in attached.items():
        header,text[key]=parse(index['tasks'][key],ref)
        check(all(header['checks'].values()),'申报发生变化')
    cases={}
    intervals=[]
    for code,win in index['windows'].items():
        a=win['issuer']['previous']
        b=win['issuer']['current']
        dt=code.split('-',1)[1]
        name=a if a!='OMEX' else a+'-'+dt[:4]
        def citation(suffix,n,lo,hi,terms):
            key,=[key for key in win['files'] if key.endswith('-'+suffix)]
            sentence=text[key][n][lo:hi]
            check(len(sentence)==hi-lo and all(term in sentence for term in terms),name+' '+suffix)
            return dict(key=key,sequence=n,begin=lo,end=hi,passage_sha256=hashlib.sha256(sentence.encode()).hexdigest(),
                   original=attached[key]['digest'],accepted=index['tasks'][key]['acceptanceDateTime'])
        result=dict(from_symbol=a,to_symbol=b,provider_event=dt,unobserved_days=win['missing_calendar_days'],
                    status='UNRESOLVED',eligible=False)
        if name in DECISIONS:
            suffix,seq,start,end,kind,market,terms=DECISIONS[name]
            source=citation(suffix,seq,start,end,terms)
            result.update(status=kind,evidence=source,reported_day=market if kind=='REPORTED' else None,
                          scheduled_day=market if kind=='PLANNED' else None)
            if kind=='REPORTED' and market!=dt:
                lo,hi=sorted((dt,market))
                intervals.append((code,b,lo,hi))
        else:check(name in ('OMEX-2003','SOVF'),'事件无处置')
        if name in SPLITS:
            count,day,where=SPLITS[name]
            result.update(split_evidence=citation(*where),split_old_per_one=count,split_market_day=day)
        cases[code]=result
    check(len(cases)==18 and len(intervals)==2 and len({x[0] for x in intervals})==2,'窗口')
    effects=[]
    review=Review()
    split_check={}
    with connect() as d:
        q=d.execute
        for code,c in cases.items():
            if 'split_evidence' not in c:continue
            t=c['from_symbol']
            day=c['split_market_day']
            n=c['split_old_per_one']
            ds=q('select old_close,new_close,old_raw,new_raw,date from read_parquet(?) where route=? and ticker=? and target_code=? order by date',
              [str(PRICE/'stocks.parquet'),'ROLE',t,c['to_symbol']]).fetchall()
            check(ds and all(z[-1]<day for z in ds),'受影响历史')
            exact=compatible=stable=0
            for x,y,u,v,_ in ds:
                diff=abs(Decimal(y)-Decimal(x)*n)
                exact+=int(not diff)
                compatible+=int(diff<=Decimal('0.0005')*(n+1))
                stable+=int(Decimal(u)==Decimal(v))
            alt=q("""select countif(abs(cast(new_close as decimal(24,9))*2000-?*cast(old_close as decimal(24,9))*2000)<=?),
                   countif(old_raw::decimal(24,9)=new_raw::decimal(24,9)) from read_parquet(?) where ticker=? and route='ROLE'""",
                   [n,n+1,str(PRICE/'stocks.parquet'),t]).fetchone()
            check(alt==(compatible,stable),'金额复读')
            row,=q("select value from read_parquet(?) where ticker=? and date=? and action='split'",[str(FILES/'edges.parquet'),c['to_symbol'],day]).fetchall()
            split_check[t]=dict(provider_ratio=row[0],shares=n,day=day,rows=len(ds),identical_unadjusted=stable,
              scaled_exact=exact,scaled_compatible=compatible,first=ds[0][-1],last=ds[-1][-1],eligible=False)
        for code,t,lo,hi in intervals:
            for tab,inv in review.inv.items():
                keys=inv['pk']
                if not {'ticker','date'}<=set(keys):continue
                for part,src in review.cfg['parts'].items():
                    if src['table']!=tab or not (part.endswith('/ALL') or part.endswith('='+lo[:4]) or part.endswith('='+hi[:4])):continue
                    f=Path(src['path'])
                    check(sha(f)==src['sha256'],'受影响分区')
                    query='select file_row_number,'+','.join(map(quote,keys))+' from read_parquet(?,hive_partitioning=false,file_row_number=true) where ticker=? and date>=? and date<? order by 1'
                    for ordinal,*values in q(query,[str(f),t,lo,hi]).fetchall():
                        pk=dict(zip(keys,values))
                        evidence=review.resolve(tab,pk,keys)
                        check(evidence['ordinal']==ordinal and evidence['partition']==part and not evidence['eligible'],'原键')
                        effects.append(dict(event=code,part=part,ordinal=ordinal,key=pk,source=src['sha256'],eligible=False))
    cfg['scope_note']='差异日期仅按有 ticker 和 date 的原始主键定位。非交易类表的 date 含义不同，仅列待核引用。未来公告与真实到达时刻不混用。'
    OUT.mkdir(exist_ok=True,parents=True)
    refs={n:save_new(OUT/n,v) for n,v in [('范围.json',cfg),('事件.json',cases),('日期影响.json',effects),('合股相容性.json',split_check)]}
    result=dict(refs=refs,counts=Counter(x['status'] for x in cases.values()),intervals=[list(i) for i in intervals],
       related=Counter(x['part'] for x in effects),split_rows=sum(x['rows'] for x in split_check.values()),eligible=False)
    p=OUT/'逐项核对.json'
    print(p,save_new(p,result),result['counts'],result['related'],result['split_rows'])
if __name__=='__main__':
    with external_output_lock(M/'交易代码时间.lock'):run()
