"""Resolve the newly visible GP-history input candidates back to historical tickers and primary evidence."""
import re
from collections import Counter,defaultdict
from decimal import Decimal
from pathlib import Path
from center import M,V,read,sha,guard,check,external_output_lock
from evidence import save_new
from governance import WORK,RULE,PLAN,SNAP
from normalize import connect
from version_input_risk import REPORT as IMPACT,scope,STREAM,RESTORE,archives,POLICY as BASE
from window_exceptions import REPORT as WINDOW
from symbol_effective import OUT as ALERT,bulletin
from first_price_disclosure_check import clean
from gp_history_check import OUT as PRIOR
SCRIPT=Path(__file__)
OUT=WORK/'财报回溯与证券变更'/sha(SCRIPT)[:16]
REPORT=OUT/'新增输入核查.json'
BAL=WORK/'申报逐项核对/资产负债表/bd8a048067ba167d/候选逐字段核验.json'
POLICY=dict(BASE,目标='核对所有28条新增输入线索，区分历史上已存的换码记录、早期资料、错期和实际归档空位。核对疑似金额单位变化的原始报表、权益变动表及附注。',
 判断规则='原始申报按表头、实际列、附注和股本面值交叉验证。证券以交易所公告及原代码、日期和分离日识别。不同代码或交易日不直接拼接，MR单独隔离。',
 修复边界='同一申报的报表和附注只算一项来源。即使可辨明列和单位也不推定合并前后主体连续，不能将原始列赋给重述行。')
def unit_check():
    check(sha(BAL)=='d3712afacaa276b9524112c1bdd36e003adbd78ad2123689125f4449b9eafcc5','候选回执')
    prior=read(BAL)
    key='0001104659-24-070069'
    item=prior['files'][key]
    f=Path(item['path'])
    check(sha(f)==item['sha256'] and f.stem==key,'招股书')
    b=f.read_bytes()
    def plain(raw):return ' '.join(clean(raw).replace(chr(8203),'').replace(chr(65279),'').split())
    text=plain(b)
    tables=[plain(t) for t in re.findall(rb'(?is)<table\b.*?</table>',b)]
    audited,=[i for i,s in enumerate(tables) if 'Deferred offering costs $ 56,435 Total Assets $ 56,435' in s]
    summary,=[i for i,s in enumerate(tables) if 'Actual As Adjusted (Audited) Balance Sheet Data:' in s]
    equity,=[i for i,s in enumerate(tables) if 'Class B ordinary shares issued to Sponsor 6,060,811 606 24,394' in s]
    check('Melar Acquisition Corp. I BALANCE SHEET March 31, 2024 Assets:' in text and
          'Total assets (2) $ 56,435 $ 151,255,865 Total liabilities (3) $ 50,570 $ 6,167,400' in tables[summary] and
          'Shareholders’ equity (deficit) (5) $ 5,865 $ (4,911,535 )' in tables[summary],'实际及调整')
    sheet=tables[audited]
    check('Accrued expenses $ 13,070 Promissory note – related party 37,500 Total Current Liabilities 50,570' in sheet and
          'Total Shareholder’s Equity 5,865 Total Liabilities and Shareholder’s Equity $ 56,435' in sheet and
          'Balance as of March 31, 2024 6,060,811 $ 606 $ 24,394 $ (19,135 ) $ 5,865' in tables[equity],'权益列')
    note='As of March 31, 2024, the Company had borrowed $37,500 under the promissory note.'
    issue='6,060,811 Class B ordinary shares to the Sponsor for $25,000, or approximately $0.004 per share'
    check(note in text and issue in text and 'Class B ordinary shares, $0.0001 par value' in sheet,'美元面值和借款附注')
    par=(Decimal(6060811)*Decimal('0.0001')).quantize(Decimal('1'))
    check(par==606 and par+24394==25000 and 25000-19135==5865 and 13070+37500==50570 and
          50570+5865==56435 and par!=606000,'列示口径')
    findings=[x for x in prior['fields'] if x['key'][0]=='EVRL']
    check(len(findings)==12 and all(x['accession']==key and x['unit']=='USD' and x['eligibility']=='HOLD' for x in findings),'原证据')
    return dict(path=str(f),digest=sha(f),filing=key,table_indexes=[summary,audited,equity],
        note_position=text.index(note),share_position=text.index(issue),issued_shares=6060811,par_value='0.0001',rounded_par=str(par),
        actual=dict(assets='56435',liabilities='50570',equity='5865'),adjusted_assets='151255865',
        prior=sha(BAL),eligible=False,independent_issuers=1)
def corporate():
    check(sha(WINDOW)=='1f6640f893d16aa2955a49b54f518ba69d99b2939ada455d2397e2f3ba39ef18'
        and sha(ALERT/'事件.json')=='456d5b1406007cc4ca5c2abe0119ec681d88d7fdba7fa7a931cb506d5cce3493','公告')
    result={}
    for old,new,num in [('MACI','EVRL','641950'),('BKHA','VESI','641563')]:
        k=num+'-2026-11-23'
        row=read(ALERT/'事件.json')[k]
        ref=row['notice']
        item=read(WINDOW)['aliases'][old]
        check(item['candidate']==new and row['from_symbol']==old and row['to_symbol']==new and
              item['effective']==ref['effective']==row['provider'] and item['evidence']==ref['original'],'代码')
        again=bulletin(old,int(ref['alert'].split('-')[1]),new,ref['effective'],ref['old_cusip'],ref['new_cusip'],False)
        check(again==ref,'交易所原件')
        result[new]=dict(old=old,number=num,notice=ref,separated=item['separation'])
    return result
def run():
    guard(OUT,3<<30)
    check(sha(IMPACT)=='c69c2ca70d2967c095b2200ea4e8dc9bfea562e7d35005e7308490bd280d65b7','输入范围')
    imp=read(IMPACT)
    meta,cfg=scope()
    check(all(imp[k]==v for k,v in cfg.items()),'版本')
    unit=unit_check()
    names=corporate()
    base=RESTORE/'fundamentals'/archives('fundamentals')['base']['digest']
    old=[]
    for y,h in read(base/'还原.json')['parts'].items():
        p=base/y/'回读.json'
        check(sha(p)==h,'恢复分区')
        if read(p)['stored']:
            q=p.parent/'旧行.parquet'
            check(sha(q)==read(p)['payload'],'旧行')
            old.append(str(q))
    delta=read(STREAM/'fundamentals.json')['changed']
    byold={tuple(k):i for i,(k,s,*_) in enumerate(delta) if s=='OLD_ONLY'}
    bynew={tuple(k):i for i,(k,s,*_) in enumerate(delta) if s=='NEW_ONLY'}
    fields=read(SNAP)['fundamentals']['fields']
    pk=read(SNAP)['fundamentals']['pk']
    def key(row):return tuple(row[c] for c in pk)
    def select(db,table,codes):
        data=db.execute('select * from '+table+' where ticker in ('+','.join('?' for _ in codes)+')',codes)
        check([c[0] for c in data.description]==fields,'原列')
        return {key(r):r for vals in data.fetchall() for r in [dict(zip(fields,vals))]}
    with connect() as db:
        db.read_parquet(old,hive_partitioning=False).create_view('old')
        db.read_parquet(meta['current']['fundamentals'],hive_partitioning=False).create_view('new')
        db.read_parquet(meta['months'],hive_partitioning=False).create_view('obs')
        db.read_parquet(meta['old'],hive_partitioning=False).create_view('fact')
        old_rows=select(db,'old',['BKHA','MACI','CASY','SPDC'])
        new_rows=select(db,'new',['VESI','EVRL','CASY','SPDC'])
        comparison=[];verified=[]
        for k,i in sorted(bynew.items()):
            if k[0] not in names:continue
            old_key=(names[k[0]]['old'],*k[1:])
            j=byold.get(old_key)
            differences=None
            if j is not None:
                x=old_rows[old_key];y=new_rows[k]
                differences=[c for c in fields if x[c]!=y[c]]
                if k[0]=='EVRL' and k[-1]=='2024-03-31':
                    for c,val in unit['actual'].items():
                        check(x[c]==val and y[c]==str(int(val)*1000),'原值')
                    verified.append(dict(index=i,old_index=j,dimension=k[1],status='DISCLOSURE_CONFLICT' if k[1].startswith('AR') else 'RESTATEMENT_UNRESOLVED'))
            comparison.append(dict(key=list(k),old_index=j,new_index=i,fields=differences))
        incoming=imp['new_candidates']
        obs={};impacts=defaultdict(set);evidence=[]
        for c in incoming:
            k=tuple(c['key']);t=k[0];sid=c['id']
            check(k in new_rows and bynew[k]==c['index'],'新侧原值')
            if sid not in obs:
                obs[sid]=db.execute('select observation_date,reason,reportperiod from obs where security_id=? order by 1',[sid]).fetchall()
            days=[(d,r,a) for d,r,a in obs[sid] if d>=k[2]]
            check([len(days),days[0][0],days[-1][0]]==[c['count'],c['first'],c['last']],'日期上界')
            if t in names:
                prior=(names[t]['old'],*k[1:])
                check(sid=='SHARADAR:'+names[t]['number'] and prior in byold and all(x[1]=='NO_DIRECT_NATIVE_SOURCE' for x in days),'历史缺值')
                check(not db.execute('select 1 from fact where security_id=? limit 1',[sid]).fetchall(),'旧记录')
                label='HELD_PRE_MERGER'
            else:
                check(t in ['CASY','SPDC'] and k[3]<'1998-01-01' and all(a and a[:4]>='2014' for d,r,a in days),'早期')
                prior=None
                if t=='CASY':
                    prior=('CASY','ARQ','1994-03-17','1994-01-30')
                    check(k[-1]=='1994-01-31' and all(old_rows[prior][f]==new_rows[k][f] for f in ('assets','gp','cor','revenue')),'期间差异')
                label='PRECEDES_ARCHIVED_ANCHORS'
            impacts[label].update((sid,d) for d,r,a in days)
            evidence.append(dict(index=c['index'],old_index=byold.get(prior),class_name=label))
        check(len(verified)==4 and len(evidence)==28 and sum(map(len,impacts.values()))==imp['possible_overlapping_observations']==182,'反查')
        # Separate direct references from any newly observed data, even if the point-in-time link is missing.
        tally=db.execute("""with refs as (select security_id,observation_date,route,exact,unnest(quarter_ordinals) n,'ARQ' branch from obs
               union all select security_id,observation_date,route,exact,unnest(annual_ordinals),'ARY' from obs)
            select count(*),count(distinct (r.security_id,observation_date)) filter (where exact is not null and route=branch)
            from refs r join fact f on f.ordinal=r.n and f.security_id=r.security_id and f.dimension=r.branch
            join old o using(ticker,dimension,date,reportperiod)
            where f.ordinal in (select unnest(?))""",[[r['ordinal'] for r in imp['fact_delta']]]).fetchall()
        check(tally==[(2713,353)],'真实引用')
    OUT.mkdir(exist_ok=True,parents=True)
    result=dict(program=sha(SCRIPT),plan=sha(PLAN),policy=POLICY,snapshot=V,version=RULE,source=sha(IMPACT),alerts=names,
        unit=unit,comparison=comparison,known=verified,prior_refs=list(tally[0]),new_keys=evidence,
        observed={k:[list(u) for u in sorted(v)] for k,v in impacts.items()},eligible=False,corrected=0)
    print(save_new(REPORT,result),len(comparison),Counter(v['class_name'] for v in evidence),{k:len(v) for k,v in impacts.items()})
if __name__=='__main__':
    with external_output_lock(M/'需求状态.lock'):run()
