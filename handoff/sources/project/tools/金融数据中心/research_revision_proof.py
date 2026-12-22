"""Read exceptional amendments as displayed; verify all time-cut paths without reusing the solver."""
import re,html,json,zipfile,csv
from collections import defaultdict
from decimal import Decimal
from datetime import date,timedelta,datetime
from symbol_filings import RAW
from research_revision_packages import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,
 connect,VERSION,TemporaryDirectory,persist,POLICY as BASE,REPORT as STRICT,DEST as X,needed)
from research_window_intervals import REG as WINDOWS,REPORT as GRAPH,DEST as H,CF,SUB,W,ORIGINAL,PERIOD
from research_duration_documents import plain
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'修订口径与窗口复验'
REPORT=DEST/'字段复核.json'
POLICY=dict(BASE,目标='复验窗口的金额解与来源时钟，排查日期偏移及修订字段业务口径差异。保留原试算不变。',
 输入='33份季度包复查结果、18份原申报和对应Companyfacts。读取实际披露中的产品、分部、项目和综合口径。不得因同标签直接变更毛利。',
 判断规则='按申报日期、章节与原件表头核字段。APPS按营业收入扣除牌照分成和其他直接成本，PAE扣营业成本，另验项目和分部利润。AMRSQ只作产品口径对照。其余日期按原件列和实际日期查，不改原日期。',
 输出='合并修订队列原数字、字段角色与处理建议。另列季度区间回验状态，后见列不得当时使用。',
 业务边界='公式仅适用于原件列明的公司与当期。模型收件假设不能替代历史可见性。候选值不写入业务原件或正式入口。',
 独立验收='以区间端点状态逐步展开可行金额集合，独立于递归解法。重读原始数组，按申报身份和截止选边，核对每个金额、分支及晚到案例。',
 完成条件='核查全部198个申报字段组合及所有窗口。只按当前实证范围登记。')
def bind(db):
    pins=needed(db)
    for p,h in [(STRICT,'79a19a3b9a0ac6c8604ecf0b4fb8f012236b0b16f2f532c2a712f6a4e93ebaa5'),
                (GRAPH,'587d0e30686a6397f864bbf26b4eb12460e0e82bd9ed34a548759febf41d6121')]:
        check(sha(p)==h,'前序回执')
        pins[str(p)]=h
    for n,t,_ in WINDOWS:
        p=H/(n+'.parquet');pins[str(p)]=read(GRAPH)['files'][p.name]
        db.read_parquet(str(p)).create_view(t)
    for p,t,doc in [(X/'跨包金额.parquet','checked',STRICT),(W/'原报复用.parquet','link',ORIGINAL),
        (W/'累计影响.parquet','scope',ORIGINAL),(PERIOD.parent/'原行覆盖.parquet','orig',PERIOD),
        (PERIOD.parent/'逐项引用.parquet','detail',PERIOD)]:
        pins[str(p)]=read(doc)['files'][p.name]
        db.read_parquet(str(p)).create_view(t)
    for p in [CF,SUB]:pins[str(p)]=read(GRAPH)['source'][str(p)]
    check(all(sha(Path(p))==h for p,h in pins.items()),'上游文件')
    return pins
def amounts_at(edges,a,b):
    # Forward expansion over subsets rather than a depth-first search.
    layer={(a,frozenset([a])):{0}};totals=set()
    while layer:
        added=defaultdict(set)
        for (j,seen),sums in layer.items():
            for x,y,z in edges:
                if j not in (x,y) or y>b:continue
                step,delta=(y,z) if j==x else (x,-z)
                if step in seen:continue
                values={v+delta for v in sums}
                if step==b:totals.update(values)
                else:added[step,seen|{step}].update(values)
        layer=added
    return totals
def independent(db):
    q=db.execute
    docs={}
    with zipfile.ZipFile(CF) as z,zipfile.ZipFile(SUB) as subs:
        for cik, in q('select distinct cik from receipts').fetchall():
            name='CIK'+cik+'.json'
            m=json.loads(subs.read(name));ref={}
            for a in [m['filings']['recent']]+[json.loads(subs.read(f['name'])) for f in m['filings']['files']]:
                for acc,form,day,recv in zip(*(a[k] for k in ('accessionNumber','form','filingDate','acceptanceDateTime')),strict=True):
                    ref[acc,form,day]=recv
            docs[cik]=[(x,ref.get((x['accn'],x['form'],x['filed']))) for x in
              json.loads(z.read(name),parse_float=Decimal)['facts']['us-gaap']['GrossProfit']['units']['USD']]
    quarters={(sid,d,m,int(i)):json.loads(path) for sid,d,m,i,path in q('select security_id,d,mode0,seq,paths from quarters').fetchall()}
    dates=dict(q('select idx,reportperiod from link').fetchall())
    n=0
    for sid,d,m,cik,cut,ids,paths,amount,state in q("""select a.security_id,a.d,a.mode0,o.cik,r.cut,s.ids,a.paths,a.amount,a.state
       from audit a join scope s using(security_id,d) join orig o on s.item=o.idx
       join detail r on s.security_id=r.security_id and s.d=r.d and s.item=r.idx""").fetchall():
        ends=[date.fromisoformat(dates[i])+timedelta(days=1) for i in ids]
        t=ends[0]
        earlier=[]
        for _ in range(4):
            for __ in range(3):t=(t-timedelta(days=1)).replace(day=1)
            earlier.insert(0,t)
        days=earlier+ends
        edges=[];loc={}
        for i,(x,recv) in enumerate(docs[cik],1):
            if not recv or not x.get('start'):continue
            l=date.fromisoformat(x['start']);r=date.fromisoformat(x['end'])+timedelta(days=1)
            if l not in days or r not in days or not 75<=(r-l).days<=381:continue
            if m=='RECEIPT_CUTOFF' and (x['filed']>d or datetime.fromisoformat(recv.replace('Z','+00:00'))>datetime.fromisoformat(cut)):continue
            edge=days.index(l),days.index(r),Decimal(x['val'])
            edges.append(edge);loc[i]=edge
        for seq in range(5):
            a,b=(3+seq,4+seq) if seq<4 else (3,7)
            found=amounts_at(edges,a,b)
            stored=json.loads(paths) if seq==4 else quarters.pop((sid,d,m,seq))
            check(found=={Decimal(y) for y,path in stored},'金额路径集合')
            for y,path in stored:
                j=a;v=Decimal(0);visited={a}
                for pos in path:
                    u,w,z=loc[abs(pos)]
                    if pos<0:u,w,z=w,u,-z
                    check(j==u and w not in visited and w<=b,'来源重复或穿越')
                    visited.add(w);j=w;v+=z
                check(j==b and v==Decimal(y),'目标')
            n+=1
        check((state=='UNIQUE')==(len(found)==1) and (Decimal(amount) if amount else None)==(next(iter(found)) if len(found)==1 else None),'原金额')
    check(not quarters and n==1460,'时段分母')
    return n
def locate(ticker,day,field,value,body):
    label='total assets' if field=='Assets' else {'PAE':'program profit','APPS':'segment profit','AMRSQ':'gross profit (loss) from product sales'}.get(ticker,'gross profit')
    text=date.fromisoformat(day).strftime('%B %d, %Y').replace(' 0',' ').lower()
    token=format(abs(value)//(1 if ticker=='TCCO' else 1000),',')
    for i,table in enumerate(re.findall(r'(?is)<table\b.*?</table>',body)):
        head=plain(table)[:350].lower()
        if text not in head:
            if ticker=='AMRSQ' and '2017 2016 fourth quarter' in head:pass
            elif ticker=='LFCR' and day in ('2022-02-27','2022-05-29') and 'fiscal year 2022 1st quarter 2nd quarter 3rd quarter 4th quarter' in head:pass
            else:continue
        for j,row in enumerate(re.findall(r'(?is)<tr\b.*?</tr>',table)):
            line=plain(row).lower()
            if line.startswith(label) and re.search(r'(?<![\d,])'+token+r'(?![\d,])',line):
                check(value>=0 or '('+token in line or '( '+token in line,'负数')
                return i,j,label
    raise ValueError((ticker,day,field,value))
BRIDGES={
 934691:(643303,496678,105451,8047),3123867:(666240,512877,119168,8047),
 2813824:(158075,83808,4468,0),2712318:(188568,91508,7827,0)}
def display(db,pins,tmp):
    q=db.execute
    query="""select distinct a.acc,a.idx,a.field,a.revised,a.reportperiod,c.status,i.ticker,i.cik,i.doc,l.revenue,l.cor,l.gp,l.mr_gp
        from amounts a join checked c on a.idx=c.idx::bigint and a.acc=c.acc and a.field=c.field
        join impacts i on a.acc=i.acc and a.idx=i.idx and a.field=i.field join link l on l.idx=a.idx where c.status!='EXACT' order by 1,2"""
    path=tmp/'exceptions.csv';seen=set()
    with path.open('w',newline='') as f:
        emit=csv.writer(f).writerow
        emit('acc idx field table_no row_no label interpretation derived_gp file'.split())
        for acc,idx,field,v,day,status,ticker,cik,doc,rev,cor,gp,mr in q(query).fetchall():
            p=RAW/str(int(cik))/acc.replace('-','')/doc;meta=p.with_suffix('.htm.json')
            h=read(meta)
            check(sha(p)==h['sha256'] and p.stat().st_size==h['bytes'] and h['url']=='https://www.sec.gov/Archives/edgar/data/'+str(p.relative_to(RAW)),'原件')
            pins[str(p)]=h['sha256'];pins[str(meta)]=sha(meta);seen.add(acc)
            raw=p.read_text(errors='replace');loc=locate(ticker,day,field,int(v),raw)
            result='DATE_PRESENTATION_REVIEW' if status=='NEAR_DATE_REVIEW' else 'DIRECT_DISPLAY_REVIEW'
            derived=None
            if idx in BRIDGES:
                r,c,other,amort=BRIDGES[idx]
                body=plain(raw).lower()
                check(int(rev)-int(cor)==int(gp),'原毛利')
                if ticker=='PAE':
                    check(f'revenues $ {r:,} $ — $ {r:,} cost of revenues {c:,} — $ {c:,}' in body and
                       f'selling, general and administrative expenses {other:,} — {other:,}' in body and
                       f'amortization of intangible assets {amort:,} — {amort:,}' in body,'项目利润列')
                    check((r-c-other-amort)*1000==int(v),'项目利润')
                    derived=(r-c)*1000
                    check(int(gp)==derived,'原值支持');result='PROGRAM_PROFIT_EXCLUDES_MORE'
                else:
                    check(ticker=='APPS' and (r-c)*1000==int(v),'分部利润')
                    table=next(plain(t).lower() for t in re.findall(r'(?is)<table\b.*?</table>',raw)
                       if 'reported adjustment restated' in plain(t).lower() and f'{int(rev)//1000:,}' in plain(t) and 'Other direct costs of revenues' in plain(t))
                    check(f'{r:,}' in table.split('net revenues')[1].split('costs of revenues')[0] and
                      f'{c:,}' in table.split('license fees and revenue share')[1].split('other direct costs')[0]
                      and f'{other:,}' in table.split('other direct costs of revenues')[1].split('product development')[0],'分部口径')
                    derived=(r-c-other)*1000;result='SEGMENT_EXCLUDES_DIRECT_COSTS'
                check(derived==int(mr) and derived!=int(v),'修订口径复算')
            if ticker=='AMRSQ':
                s=plain(raw)
                check('Renewable products $ 13,445' in s and 'Total revenue $ 80,588' in s
                  and (13445*1000-int(cor))==int(v) and int(rev)-int(cor)==int(gp),'产品收入')
                result='PRODUCT_ONLY'
            emit([acc,idx,field,*loc,result,derived,str(p)])
    check(len(seen)==18,'申报数')
    q("create temp table review as select * from read_csv(?,header=true,all_varchar=true)",[str(path)])
    path.unlink()
    q("""create temp table merged as select i.*,c.status package_status,c.ddate,c.amount_lines,
         coalesce(r.interpretation,'EXACT_SOURCE_REVIEW') interpretation,r.derived_gp,r.file,r.table_no,r.row_no,r.label
         from impacts i join checked c on i.idx=c.idx::bigint and i.acc=c.acc and i.field=c.field
         left join review r on i.idx=r.idx::bigint and i.acc=r.acc and i.field=r.field""")
    check(q("""select count(*),count(distinct acc),count(distinct (acc,idx,field)),count(distinct (security_id,d)),
      count(*) filter(where package_status!='EXACT' and file is null),countif(eligible) from merged""").fetchall()==[(501,148,198,320,0,0)],'复验范围')
    return [list(r) for r in q("""select interpretation,count(distinct(acc,idx,field)),count(distinct acc),
       count(distinct(security_id,d)),count(distinct (security_id,d)) filter(where direct) from merged group by 1 order by 1""").fetchall()]
def run():
    guard(OUT,4<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=bind(db);total=independent(db);stats=display(db,pins,Path(tmp))
        files=persist(db,Path(tmp),[('异口径','review','acc,idx,field'),('修订影响','merged','security_id,d,acc,idx,field,pos')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,policy=POLICY,
          files=files,stats=stats,validated_paths=total,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'回读')
        print(REPORT,sha(REPORT),stats,total)
if __name__=='__main__':
    with external_output_lock(M/'试点原行回查.lock'):run()
