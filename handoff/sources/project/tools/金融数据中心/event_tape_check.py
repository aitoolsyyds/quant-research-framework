"""Cross-check FINRA reports, exchange dates and provider observation windows. No price imputation."""
from collections import Counter,defaultdict
from datetime import date,datetime
from pathlib import Path
from decimal import Decimal
import csv,re
from center import M,V,guard,check,sha,read,external_output_lock
from evidence import save_new
from governance import PLAN,RULE,WORK
from nasdaq_status import RAW,SCOPE,OUT as NS
from nasdaq_status_check import OUT as QA
from nasdaq_cross_check import OUT as CROSS
from symbol_effective_check import OUT as ORIGINAL,Alert,check_digit
from symbol_claims import OUT as NOTES,FILES
from event_tape import OUT as SRC,ROOT,POLICY as BASE
from field_lookup import Review
from normalize import connect
from kibot_reference import inventory,BRANCH,LEDGER
SCRIPT=Path(__file__)
OUT=WORK/'市场事件逐日核验'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='逐一复核场所切换、交易代码边界和首条行情。验证业已更正的三项，另查早一日、迟一日和无报价案例。',
    输入='FINRA 报送、Nasdaq 日表与公告、SEC 发行人事件、公司行动、历史区间、股票及每日基本面、Kibot。',
    判断规则='只记录出现正量的代码。与上市日、停牌日及 Nasdaq 档案对应。上市、改名、停牌与退市分类分开评估。未找到不作无交易断言。',
    输出='逐日观察、日期对照和历史代码提示的精确增量。原始源不变，无版本连续性证明不推导整段。对已落盘的更正只再验证，不重复修正。',
    独立验收='原始报送逐条核日期与汇总行，反查原始区间，原始公告与市场交叉；禁止将另一个市场的正成交误认为交易所报价。')
DAYS={'EMAT':'2026-01-06','YARW':'2026-07-28','ZYMX':'2026-12-08','TRLN':'2026-12-09','OMSW':'2026-12-08','AOMC':'2026-12-10','CRMTQ':'2026-12-02'}
def verify_reports():
    proof=SRC/'核对.json'
    z=read(proof)
    check(sha(proof)=='ec77c4359dd8d9a14669d1b25f401e43993934e91879d7a879c95546769583b9' and
          all(sha(SRC/k)==v for k,v in z['refs'].items()) and not z['eligible'],'报送版本')
    policy=read(SRC/'口径.json')
    check(sha(SCRIPT.with_name('event_tape.py'))==policy['script'] and policy['version']==RULE and policy['plan']==sha(PLAN)
          and all(sha(Path(k))==v for k,v in policy['inputs'].items()),'输入')
    cases=read(SRC/'对照.json')
    files=read(SRC/'原件.json')
    observations=defaultdict(list)
    scope=policy['scope']
    wanted=set(scope)|{i[0] for i in scope.values()}
    count=0
    for name,origin in files.items():
        p=ROOT/name
        info=p.with_suffix('.json')
        rec=read(info)
        check(sha(p)==rec['sha256']==origin['sha256'] and sha(info)==origin['proof'] and
          rec['url']=='https://cdn.finra.org/equity/regsho/daily/'+name and name==origin['feed']+'shvol'+origin['date']+'.txt','来源')
        data=p.read_bytes().decode('ascii').splitlines()
        check(data[0]=='Date|Symbol|ShortVolume|ShortExemptVolume|TotalVolume|Market' and int(data[-1])==len(data)-2==origin['count'],'分母')
        touched=set()
        for i,row in enumerate(data[1:-1],2):
            day,t,short,exempt,total,venue=row.split('|')
            check(day==origin['date'] and t not in touched and (venue=='O')==name.startswith('FORF') and Decimal(total)>=0,'日期与代码')
            touched.add(t);count+=1
            if t in wanted:observations[day,t].append((origin['feed'],i,row.split('|')))
    check(count==z['rows'] and len(files)==z['files'] and set(cases)==set(scope),'全量')
    for ticker,(old,dates) in scope.items():
        check(set(cases[ticker])==set(dates.split()),ticker)
        for day,both in cases[ticker].items():
            check(set(both)=={r['feed'] for r in files.values() if r['date']==day} and 'CNMS' in both,'场所')
            for feed,pairs in both.items():
                actual={}
                for c in {ticker,old}:
                    found=[(i,row) for s,i,row in observations.get((day,c),[]) if s==feed]
                    actual[c]=None
                    if found:
                        (i,row),=found
                        actual[c]=dict(row=i,fields=row,positive=Decimal(row[4])>0)
                check(actual==pairs,'报送原行比对')
    return cases,scope
def notices():
    saved={}
    for t,code,identity,stamp,terms in [('YARW','ECA2026-527','92941V407','July 28, 2026',['Current Symbol: VYNE','New Symbol: YARW']),
         ('EMAT','eca2026-5','30054B107','January 6, 2026',['(OTC: WTMA)','Symbol: EMAT'])]:
        p=RAW/(code.upper()+'.html')
        f=p.with_suffix('.json')
        meta=read(f)
        check(sha(p)==meta['sha256'] and meta['url']=='https://www.nasdaqtrader.com/TraderNews.aspx?id='+code,'原件')
        g=Alert();g.feed(p.read_text(encoding='utf-8-sig'));g.close()
        body=' '.join(g.words)
        check(check_digit(identity) and identity in body and all(s in body for s in terms) and 'Marketplace Effective Date: '+stamp in body
             and datetime.strptime(stamp,'%B %d, %Y').date().isoformat()==DAYS[t],'交易所日期')
        saved[t]=dict(file=meta,proof=sha(f),cusip=identity)
    return saved
def run():
    guard(OUT,4<<30)
    cases,scope=verify_reports()
    docs=notices()
    base=read(ORIGINAL/'更正.json')
    check(sha(ORIGINAL/'更正.json')==read(ORIGINAL/'边界复核.json')['refs']['更正.json'],'更正历史')
    oldchecks={x['base'][1][1]:x for x in base.values()}
    proof=NOTES/'逐项核对.json'
    check(sha(proof)=='c43aebcb2968075516fecbce14ba6e9b19536b4f58ebefbbfd395fd89b3df9fc' and sha(NOTES/'事件.json')==read(proof)['refs']['事件.json'],'披露')
    notes={v['to_symbol']:v for v in read(NOTES/'事件.json').values() if v['provider_event']>='2026-01-01'}
    evidence={}
    def bind(path):
        evidence[str(path)]=sha(path)
        return evidence[str(path)]
    book=[]
    for lo,hi in SCOPE[:2]:
        p=NS/(lo+'.json')
        q=QA/(lo+'.json')
        check(bind(p)==read(q)['window'],'日表')
        bind(q);book.extend(read(p)['records'])
    for k in ('核对.json','口径.json','对照.json','原件.json'):bind(SRC/k)
    for p in (proof,ORIGINAL/'边界复核.json',LEDGER):bind(p)
    for n in ('periods','edges','roles'):
        f=FILES/(n+'.parquet')
        check(bind(f)==read(FILES/'区间.json')['files'][f.name],'行情依据')
    ledger=inventory()['raw']
    r=Review()
    detail={}
    changes={}
    with connect() as db:
        for table in ('daily','stocks'):
            paths=[]
            for k,part in r.cfg['parts'].items():
                if part['table']==table and k.endswith(('=2025','=2026')):
                    check(bind(Path(part['path']))==part['sha256'],'报价')
                    paths.append(part['path'])
            check(len(paths)==2,'分区')
            db.read_parquet(paths,hive_partitioning=False).create_view(table)
        for name in ('edges','roles','periods'):db.read_parquet(str(FILES/(name+'.parquet'))).create_view(name)
        for t,c in cases.items():
            prior=scope[t][0]
            days=[datetime.strptime(k,'%Y%m%d').date().isoformat() for k in c]
            def picks(feed,s):
                return [day for day,v in zip(days,c.values()) if (v.get(feed,{}).get(s) or {}).get('positive')]
            rows=[z for z in book if z[3] in (t,prior) and z[2] in days]
            raw=list(db.execute('select security_id,cusips from roles where "table"=\'stocks\' and ticker=?',[t]).fetchall())
            (sid,cusips),=raw
            data={}
            for tbl in ('stocks','daily'):
                dates=db.execute('select date from '+tbl+' where ticker=? and date in ? order by date',[t,days]).fetchall()
                data[tbl]=[day for day, in dates]
            observations=dict(new_nms=picks('CNMS',t),new_otc=picks('FORF',t),old_nms=picks('CNMS',prior),old_otc=picks('FORF',prior))
            edges=db.execute("select date,action,contraticker,contraname,phase from edges where ticker=? and date in ? order by 1,2,3,4",[t,days]).fetchall()
            before=db.execute("""select symbol_hint,valid_from,valid_to,exchange_hint,eligible from periods where security_id=?
                        and valid_from<=? and valid_to>? order by valid_from""",[sid,days[-1],days[0]]).fetchall()
            check(all(x[-1]=='NO' for x in before),'历史状态')
            answer=dict(security_id=sid,status_rows=rows,sources=observations,coverage=data,edges=[list(x) for x in edges],
                  periods=[list(x) for x in before],eligible=False)
            if prior==t:
                last,removed=days
                check(all(any(z[2]==removed and z[3]==t and z[5]==kind for z in rows) for kind in ['Issue Deletions','Issue Suspensions'])
                     and observations['new_otc']==[removed] and observations['new_nms']==[last] and data['stocks']==data['daily']==[last]
                     and any(z[0]==removed and z[1]=='exchangeto' and z[3]=='OTC' for z in edges),t)
                answer['finding']='VENUE_CHANGE_NOT_A_MISSING_NASDAQ_QUOTE'
            elif t=='TRBG':
                kib=BRANCH/'raw/kibot/raw/TRBG.csv'
                check(bind(kib)==ledger[t]['sha256'],'独立行情')
                with kib.open(newline='') as f:
                    dates=[datetime.strptime(x[0],'%m/%d/%Y').date().isoformat() for x in csv.reader(f)]
                check(any(z[2]==days[1] and z[5]=='Security Additions' for z in rows) and
                      [d for d in dates if d in days]==data['stocks']==data['daily']==observations['new_nms']==days[4:],'TRBG')
                answer.update(finding='TRADING_START_UNRESOLVED',unsettled=days[1:4],kibot=ledger[t]['sha256'])
            elif t=='ASPCF':
                check(observations['new_otc'][0]=='2026-12-09' and observations['old_nms'][-1]=='2026-12-08'
                      and any(z[2]=='2026-12-09' and z[3]==prior and z[5]=='Issue Suspensions' for z in rows),'场所边界')
                answer['finding']='OLD_CODE_THROUGH_LAST_OBSERVATION_NEW_VENUE_SEPARATE'
            else:
                first=DAYS[t]
                field='new_otc' if t=='CRMTQ' else 'new_nms'
                check(observations[field][0]==first and not set(observations[field])&set(observations['old_nms']),'代码切换')
                role='Issue Suspensions' if t=='CRMTQ' else 'Security Additions' if t=='EMAT' else 'Name/Symbol Changes'
                check(any(z[2]==first and z[3]==(prior if t=='CRMTQ' else t) and z[5]==role for z in rows),'交易所日表')
                if t in docs:check(docs[t]['cusip'] in cusips.split(),'CUSIP')
                if t in notes:check((notes[t]['reported_day'] or notes[t]['scheduled_day'])==first,'申报日期')
                action,=[e[0] for e in edges if e[1]=='tickerchangefrom' and e[2]==prior]
                check(first!=action,'日期差异')
                day=min(first,action)
                seen=prior if day<first else t
                prior_guess,=[x[0] for x in before if x[1]<=day<x[2]]
                check(prior_guess!=seen and day in data['stocks'] and day in data['daily'],'实物差异')
                check(day in (observations[field] if seen==t else observations['old_nms']),'缺对应正成交')
                if t in oldchecks:
                    check(oldchecks[t]['revised']==first and oldchecks[t]['old']==action and oldchecks[t]['security']==sid,'前轮复核')
                    answer['finding']='RECHECKED_PRIOR_BOUNDARY'
                else:
                    changes[t]=dict(security=sid,date=day,field='display_symbol_on_observation',before=prior_guess,after=seen,
                         regulator_file='FORF' if field=='new_otc' else 'CNMS',provider_event=action,market_day=first,
                         authority='TRADING_REPORT_AND_MARKET_DISCLOSURE',scope='ONE_OBSERVATION_ONLY',known_at=None,eligible=False)
                    answer['finding']='OBSERVED_SYMBOL_DIFFERENCE'
            detail[t]=answer
    check(set(changes)=={'EMAT','YARW','CRMTQ','ZYMX'} and len(detail)==13,'判读')
    OUT.mkdir(parents=True,exist_ok=True)
    cfg=dict(rule=RULE,plan=sha(PLAN),script=sha(SCRIPT),snapshot=V,policy=POLICY,sources=evidence,review=r.digest,notices=docs)
    refs={n:save_new(OUT/n,v) for n,v in [('范围.json',cfg),('逐项证据.json',detail),('仅限当日代码.json',changes)]}
    p=OUT/'逐日复核.json'
    stats=Counter(z['finding'] for z in detail.values())
    print(p,save_new(p,dict(refs=refs,stats=stats,eligible=False)),stats)
if __name__=='__main__':
    with external_output_lock(M/'场所与报送核查.lock'):run()
