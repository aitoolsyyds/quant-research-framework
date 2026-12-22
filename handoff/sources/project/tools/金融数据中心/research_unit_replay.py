"""Independent replay of stock master mappings, separations, filing dates and pre-start seed exceptions."""
import re,html,json
from collections import Counter,defaultdict
from research_unit_sources import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,
    VERSION,TemporaryDirectory,persist,REPORT as SOURCE,PRIOR as WINDOW,CHAIN,POLICY as BASE,RAW,PACKAGE,ZipFile,date,datetime)
from research_delivery_check import raw
from form13_list_check import RAW as QUARTERS
from research_same_day import inputs
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'分离独立复验'
REPORT=DEST/'申报与身份复核.json'
PINS={SOURCE:'8b7cc5308f0e3612035b068c1375f3a72c9d2dd40582d1195cd961dd736cf30c',
      CHAIN:'50a5686a43384e22231ae065a7a318b31027d31277bbf90256bf1db86a5edc75',
      WINDOW:'d52a9e9d4d11d3440e1f260e34f12edf59117fbd7b05ffa67199295e496d7aed'}
POLICY=dict(BASE,目标='从证券原始表、全部分离行和SEC季度定宽表的字节位置独立验证。重建申报所述日期与起始行情冲突。普通股日期多解时本次复核覆盖原单个锚点结论，不选定日期。',
 输入='D002、D007、24份SEC定宽文本，10份10-K和6份8-K及原始日期。完整分母和排除原因分别核。',
 判断规则='左闭右开，不从主体名猜产品。季度资料逐个位置对照。原HTML去标签重读分开交易句，识别发行人写明的日期以及公告、交易、接收时间的差别。',
 独立验收='原行与历史区间分别查。反查双侧编码和未命中，年报按实际句式独立解析，累计式输入早于普通股起点的部分优先查来源。不得用公告日替代实际数据到达。',
 完成条件='每个季度定位和分离行对齐，十个申报和递推起点均可复核，接续仍须另审。')
def bind(db):
    pins=inputs(db)
    for f,h in PINS.items():
        check(sha(f)==h,'上游');pins[str(f)]=h
        r=read(f)
        for k,v in r['source'].items():
            check(pins.get(k,v)==v,'绑定冲突');pins[k]=v
        for k,v in r['files'].items():pins[str(f.parent/k)]=v
    check(all(sha(Path(k))==v for k,v in pins.items()),'重读')
    for t,ref,k in [('chain',CHAIN,'迁移线索'),('map0',CHAIN,'季度类别定位'),('links',CHAIN,'两侧代码区间'),
                    ('seed',SOURCE,'种子交集'),('daily0',SOURCE,'逐日时段'),('seg',WINDOW,'证据区间')]:
        db.read_parquet(str(ref.parent/(k+'.parquet'))).create_view(t)
    return pins
def master(db):
    q=db.execute;tick={};keys={};freq=Counter()
    for n,r in enumerate(raw('tickers'),2):
        if r['table']!='stocks':continue
        i=int(r['permaticker']);codes=r['cusips'].strip().split()
        check(r['ticker'] not in tick and n not in keys,'重复')
        tick[r['ticker']]=i;keys[n]=(i,codes);freq.update(codes)
    split={(int(i),d):(n,s,a) for i,d,n,s,a in q(
        'select id,d,source_line,prior_sym,new_sym from chain where source_line is not null').fetchall()}
    new={};old={};lines=0
    for n,row in enumerate(raw('actions'),2):
        k=row['action']
        if k not in ('spacunitseparation','tickerchangefrom','tickerchangeto'):continue
        key=tick.get(row['ticker']),row['date']
        if k=='spacunitseparation':
            check(split[key][:2]==(n,row['contraticker']),'分离行');lines+=1
        elif key in split:
            target=new if k=='tickerchangeto' else old
            check(key not in target,'同日重复');target[key]=row['contraticker']
    check(len(split)==lines==len(new)==len(old)==1422 and all(v[1:]==(old[k],new[k]) for k,v in split.items()),'全部事件')
    periods=read(CHAIN)['periods'];checked=Counter()
    for p,issues in sorted(periods.items()):
        data=(QUARTERS/(p+'.txt')).read_bytes().splitlines()
        bycode={}
        for j,line in enumerate(data,1):
            code=line[:9].decode('ascii')
            check(len(line)==80 and code not in bycode,'格式')
            title=line[40:67].decode('ascii').strip().upper()
            words=set(re.split('[^A-Z]+',title))
            tag='OTHER'
            if {'SPONSORED','ADR','ADS','DEPOSITARY'}&words:tag='DEPOSITARY'
            if title.startswith('*W') or words&{'WTS','WARRANTS','WARRANT','WT'}:tag='WARRANT'
            if words&{'UNIT','UT','UTS','UNITS'}:tag='UNIT'
            bycode[code]=(j,tag,line[67:70]==b'*D*')
        rows=q("""select id,source_line,slot,codes,owners,line_no,hint,removed,status,review,eligible from map0
           where period=? order by source_line,slot""",[p]).fetchall()
        z=0
        for line,(i,ids) in keys.items():
            for slot,code in enumerate(ids or [None],1):
                j,h,removed=bycode.get(code,(None,None,None))
                status='QUARTER_REVIEW' if issues else 'NO_ID' if code is None else 'NO_LINE' if j is None else 'DELETED' if removed else (
                    'MULTIPLE_SECURITY' if freq[code]>1 else 'MULTIPLE_CODE' if len(ids)>1 else 'SINGLE_HINT')
                check(rows[z]==(i,line,slot,len(ids),freq[code],j,h,removed,status,bool(issues),False),'季度定位 '+p)
                z+=1;checked[status]+=1
        check(len(rows)==z,'完整季度')
    check(sum(checked.values())==783648,'定位总数')
    check(not q("""select 1 from links l left join intervals i on i.id=l.owner_id and l.sym=i.sym
      and i.lo=l.lo and i.hi=l.hi where i.id is null or (l.side0='BEFORE' and (l.id<>l.owner_id or l.hi<>l.boundary))
      or (l.side0='AFTER' and (l.id=l.owner_id or l.lo<>l.boundary)) limit 1""").fetchall(),'代码边界')
    return dict(checked)
def text_of(p):
    content=p.read_text(errors='replace')
    return ' '.join(html.unescape(re.sub('<[^>]*>',' ',content)).replace('\xa0',' ').split())
def reparse(s,t):
    snippets=[]
    for m in re.finditer(r'(?:January|February|March|April|May|June|July|August|September|October|November|December) \d{1,2}, 20\d\d',t):
        before=t[m.start()-170:m.start()].lower();after=t[m.end():m.end()+130].lower()
        if s=='GSHTU':
            ok=after.startswith(', the common stock and warrants began trading')
        elif s=='CNACU':ok='began trading separately' in before and 'cnacw' in before
        elif s=='STNLU':ok='ordinary shares began trading on the nasdaq stock market on' in before[-68:]
        elif s in ('MIIIU','OSPRU','HYACU'):
            ok=bool(re.search('warrants (?:began|commenced) (?:separate |public )?trading (?:on the nasdaq capital market )?on $',before))
        else:
            ok=bool(re.search('warrants (?:began|commenced) (?:separate )?(?:public )?trading on $',before))
        if ok:snippets.append((datetime.strptime(m[0],'%B %d, %Y').date().isoformat(),m.start()))
    check(snippets,'未读到普通股日期 '+s)
    return sorted(snippets)
def filing(db):
    q=db.execute;all_rows=[]
    with ZipFile(PACKAGE) as z:
        for s,receipts in read(SOURCE)['docs'].items():
            for rec in receipts:
                rel=rec['meta'][3];cik,acc,name=rel.split('/')
                data=json.loads(z.read('CIK'+cik.zfill(10)+'.json'))
                found=[]
                for r in [data['filings']['recent']]+[json.loads(z.read(x['name'])) for x in data['filings']['files']]:
                    for j,a in enumerate(r['accessionNumber']):
                        if a.replace('-','')==acc:found.append((r['form'][j],r['primaryDocument'][j],r['acceptanceDateTime'][j]))
                check(found==[(rec['meta'][1],name,rec['meta'][4])],'SEC文件')
                t=text_of(RAW/rel)
                check(re.search(r'\b'+s+r'\b',t) and re.search(r'\b'+s[:-1]+r'\b',t),'角色')
                if found[0][0]=='10-K':
                    for day,pos in reparse(s,t):
                        all_rows.append((s,day,found[0][2],pos,rel))
    q("""create temp table mentions as select unnest(?) sym,unnest(?) reported_day,unnest(?) accepted,unnest(?) loc,unnest(?) rel""",
      [list(x) for x in zip(*all_rows)])
    q("""create temp table verified as select sym,min(reported_day) earliest,max(reported_day) latest,
       if(count(distinct reported_day)=1,min(reported_day),null) first_common,accepted,count(*) mentions
       from mentions group by sym,accepted""")
    check(q("select sym,earliest,latest from verified where first_common is null").fetchall()
       ==[('MIIIU','2016-08-24','2016-08-29')],'口径冲突')
    check(q("""select count(*),countif((d.common_day not between v.earliest and v.latest) or v.sym is null or
      d.sec_received<>v.accepted) from (select distinct prior_sym,common_day,sec_received from daily0) d left join verified v
      on v.sym=d.prior_sym""").fetchall()==[(10,0)],'年报')
    q("""create temp table exposure as select s.id,s.d,s.asof_day,s.prior_sym,s.seed,s.vendor_day,v.first_common,
       v.earliest,v.latest,v.accepted,v.mentions,s.report_received,s.text_review or v.first_common is null text_review,s.predecessor,case when s.seed<v.earliest then
       'SEED_BEFORE_COMMON' when v.first_common is null then 'DATE_CONFLICT' else 'CLASS_REVIEW' end priority,false eligible from seed s join verified v
       on s.prior_sym=v.sym""")
    check(q("""select count(*),countif(report_received<>(accepted::timestamptz<=s.cutoff_utc::timestamptz)),
         countif((early_prices>0)<>(priority='SEED_BEFORE_COMMON')) from exposure e join seed s using(id,d,report_received)""").fetchall()==[(12783,0,0)],'已知时间')
    return [list(r) for r in q("""select priority,count(*),count(distinct id),countif(not report_received),
       countif(predecessor),countif(text_review) from exposure group by 1 order by 1""").fetchall()]
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=bind(db);checked=master(db);stats=filing(db)
        files=persist(db,Path(tmp),[('递推起点审核','exposure','id,d'),('普通股日期原句位置','mentions','sym,loc')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,columns=['priority','n','ids','later','predecessor','text_review'],
           checked=checked,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
