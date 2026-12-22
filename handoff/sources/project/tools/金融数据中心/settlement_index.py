"""Cross-index all interrupted 20-session coverage windows. No inferred settlements."""
from pathlib import Path
from collections import Counter,defaultdict
from hashlib import sha256
from center import M,V,guard,check,read,sha,external_output_lock
from governance import RULE,WORK,PLAN
from evidence import acquisition,save_new
from normalize import connect
from quote_check import checked_manifest
from label_terminal import RESULT as TERMINAL,POLICY as BASE
from label_inputs import VERSION,MANUAL
from event_sources import OUT as EVENTS
from security_sources import OUT as FORMS
SCRIPT=Path(__file__)
OUT=WORK/'V2.2终止事件核查'/sha(SCRIPT)[:16]
REPORT=OUT/'事件与申报.json'
REM=FORMS/'原始键'
POLICY=dict(BASE,目标='将入场当日至期末前的末日事件按永久证券号和实际末日去重，逐窗口保留依赖。',
 范围='2,033个月度观察，2,020个证券事件。只做证据定位，不判断是否实际持有或获得补偿。',
 输入='已核窗口、当版股票主档、全部SEC事件索引分区及Nasdaq退市通知原件索引。',
 判断规则='CIK仅定位。8-K系列搜末日前7至后14个日历日，交易所通知搜前14至后45日。普通股或普通股份文字、注册档号和2.01申报同时命中才列为同档候选。全部保留多类别及无结果。',
 业务边界='查找区间不代表结算日。通知覆盖不证明证券连续、对价或支付。原证券号不代表发行人或收购方。',
 输出='每事件保留全部窗口、对价线索、申报号及原位置、候选和未匹配原因，重复引用不重复取证。',
 核验依据='完整的主档、表单分区、文件编号、类别、原始公司行动及原始键回执。',
 独立验收='第二份SEC整包按主体重建申报，原始XML单独验类别和文件编号，日期边界和多对多情况保留。',
 完成条件='每个原始观察有且仅有一个对应事件。全部候选和无证项可追溯。未单独核实的现金、换股、支付和历史资格不放行。')
def sources():
    check(sha(TERMINAL)=='6ffed6d665197fcf7b864b5f004d05fcd9c455569978a38f5f8e4aa1cf857b2b'
          and sha(MANUAL)==sha(M/MANUAL.name)==VERSION,'终止回执')
    links=defaultdict(list)
    for r in read(TERMINAL)['rows']:
        if r[0]=='month' and r[4]<=r[6]<r[5]:
            check(r[12] is None and r[8]==1,'末日与缺价')
            links[r[2],r[6]].append(r)
    check(len(links)==2020 and len({(v[1],v[2]) for g in links.values() for v in g})==2033,'去重')
    paths=[]
    e=EVENTS/'事件源.json';n=REM/'来源核对.json'
    check(sha(e)=='078ee4dba56fe41dfa22f730077170ec672b4d416cb84f491406c953b63c81c9'
      and sha(n)=='c032dcc39f17afb4a85149d7b859196e4feaaf5cf023d84e5c32950a692bcc1d'
      and read(e)['rule']==sha(EVENTS/'范围.json') and read(n)['rule']==sha(FORMS/'规则.json')
      and sha(REM/'removal.parquet')==read(n)['files']['removal.parquet'],'注册依据')
    for k,h in read(e)['parts'].items():
        ref=EVENTS/k/'回读.json';p=ref.parent/'events.parquet'
        check(sha(ref)==h and read(ref)['source']==sha(p) and read(ref)['rule']==read(e)['rule'],'申报分区')
        paths.append(str(p))
    ticks=checked_manifest('tickers',acquisition()['tables'])
    return links,paths,ticks,{str(p):sha(p) for p in [e,n,TERMINAL,REM/'removal.parquet',EVENTS/'范围.json',FORMS/'规则.json']}
def lookup(links,paths,ticks):
    with connect() as db:
        q=db.execute
        q('create temp table u(id varchar,ticker varchar,d varchar)')
        db.executemany('insert into u values (?,?,?)',[(sid,x[0][3],d) for (sid,d),x in sorted(links.items())])
        q("""create temp table targets as select id,ticker,d,regexp_extract(secfilings,'CIK=([0-9]+)',1) cik,name,category from u
            join read_parquet(?,hive_partitioning=false) using(ticker) where "table"='stocks' and id='SHARADAR:'||permaticker""",[list(ticks)])
        check(q("select count(*),count(distinct(id,d)),countif(length(cik)=10) from targets").fetchone()==(2020,)*3,'证券主档')
        def collect(sql,paths):
            cur=q(sql,[paths])
            cols=[c[0] for c in cur.description][2:]
            records=defaultdict(list)
            for sid,d,*row in cur.fetchall():
                records[sid,d].append(dict(zip(cols,row,strict=True)))
            return records
        filings=collect("""select id,d,x.* exclude(cik) from targets join read_parquet(?,hive_partitioning=false) x using(cik)
          where date_diff('day',d::date,try_cast(filingDate as date)) between -7 and 14 and form like '8-K%'
          order by id,d,filingDate,accessionNumber,member,ordinal""",paths)
        forms=collect("""select id,d,n.* from targets join read_parquet(?) n on cik=issuer_cik
          where date_diff('day',d::date,try_cast(filing_date as date)) between -14 and 45 order by id,d,filing_date,accession""",str(REM/'removal.parquet'))
        return q('select * from targets order by id,d').fetchall(),filings,forms
def run():
    guard(OUT,4<<30)
    links,paths,ticks,inputs=sources()
    master,filings,forms=lookup(links,paths,ticks)
    rows=[];stats=Counter();sample=defaultdict(list)
    for sid,ticker,d,cik,name,category in master:
        windows=links[sid,d];first=windows[0]
        check(all(r[3]==ticker and r[10]==first[10] for r in windows),'多窗口事件不一致')
        events={a[-1]:a for r in windows for a in r[11]}
        notices=forms[sid,d];filing=filings[sid,d]
        common=[x for x in notices if x['class_hint'] in ('common_text_candidate','ordinary_text_candidate')]
        deal=[x for x in filing if '2.01' in x['items'].split(',')]
        joins=[[x['accessionNumber'],n['accession']] for x in deal for n in common
               if x['fileNumber'] and x['fileNumber']==n['issuer_file_number']]
        for tag,v in [('windows',windows),('notices',notices),('filings',filing),('common',common),('deal',deal),('joins',joins)]:
            stats[tag]+=len(v);stats[tag+'_events']+=bool(v)
        for x in deal:
            for a,b in joins:
                if x['accessionNumber']==a and x['form']=='8-K' and x['primaryDocument'].endswith('.htm'):
                    sample[sid,d].append([first[10],cik,a,x['primaryDocument'],b,ticker])
        rows.append(dict(id=sid,ticker=ticker,day=d,cik=cik,name=name,category=category,
            windows=[r[1:2]+r[4:6]+r[7:9] for r in windows],kind=first[10],actions=[events[k] for k in sorted(events)],
            filings=filing,notices=notices,links=joins,payment=None,eligible=False))
    check(stats['windows']==2033 and stats['notices']==1628 and stats['filings']==2998,'原始范围')
    selected=[];sizes=Counter()
    for key in sorted(sample,key=lambda k:sha256(''.join(k).encode()).hexdigest()):
        group=sample[key]
        if len(group)!=1:continue
        kind=group[0][0];sizes[kind]+=1
        if sizes[kind]<=2:selected.append([*key,*group[0]])
    obj=dict(program=sha(SCRIPT),manual=VERSION,plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,
       inputs=inputs,tickers=ticks,stats=dict(stats),events=rows,selection=dict(
         method='每种行动线索内唯一普通股候选同档8-K主件。按永久编号与末日串联后的SHA256从小到大取前二，不足保留空缺。',
         population=dict(sizes),columns=['id','day','kind','cik','filing','primary','notice','ticker'],rows=selected),
       eligible=False,applied=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,obj),stats,sizes,[x[-1] for x in selected])
    check(read(REPORT)==obj,'读回')
if __name__=='__main__':
    with external_output_lock(M/'收益输入.lock'):run()
