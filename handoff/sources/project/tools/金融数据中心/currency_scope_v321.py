"""Trace unit flags into frozen observations. Sensitivity only, no return inputs."""
from fractions import Fraction
from pathlib import Path
from tempfile import TemporaryDirectory
import hashlib
import xml.etree.ElementTree as ET
from center import sha, check, guard, M, external_output_lock, read, write
from trial_v32 import bind, task_check, csvfile, record, TARGET, FISCAL
from trial_risk_v32 import frame
from verify_trial_v32 import rows
from history_boards_v32 import BASE, LINKS, CENSUS, PINS, INDEX, GP
from verify_label_boards_v32 import H
from previous_filing_v32 import RESULT
from issuer_facts_mixed import REPORT as MIX
from research_gp_fields import PROOF, BATCH
from terminal_docs_v32 import RAW, verify_doc
from normalize import connect

CODE=Path(__file__).resolve()
OUT=BASE/('币种影响-'+sha(CODE)[:12])
REPORT=OUT/'申报与席位.json'
ACC='0000842295-14-000057'
SID='SHARADAR:198156'
IDS=[2084143,2248490,678753,451257]


def inputs(db,pins):
    f,=(TARGET.parents[2]/'05_数据与运行支撑/第八阶段独立验收').glob('20261216_152926*')
    bind(f,'54cdcc3f7a19816676601bc55dbb8d77ac06330af599b25696ff831497daf80d',pins)
    d=read(f)
    path=bind(Path(d['file']['path']),d['file']['sha256'],pins)
    for r in (LINKS,CENSUS,INDEX):bind(r,PINS[r],pins)
    bind(H,'193f80f99501dcde259926dbedd02b40c99823c69443327222814954c06fdab8',pins)
    bind(FISCAL,'a2f19f27549b89a747106aaf8e1649544b4619686aca2a2905eb5b3e8adb2565',pins)
    bind(MIX,'26004acc54f5b62cad2273d5b962112902382df2645843fd3f597176a5d54dc1',pins)
    bind(PROOF,'ee4ae05f415057c0c62126d5977b8488d110e2ed61a27fc9ad677a56aad3d28a',pins)
    def chunk(r,name):
        return bind(r.parent/name,read(r)['files'][name],pins)
    for alias,r,name in [('l',LINKS,'原报时间引用'),('c',CENSUS,'长线逐键'),('n',FISCAL,'十一月末SEC金额对照'),
                          ('mixed',MIX,'原币比较')]:
        db.read_parquet(chunk(r,name+'.parquet')).create_view(alias)
    db.read_parquet(bind(RESULT/'原阻塞键与补充证据.parquet','3a82971e13caa58aca1d6918435637b4ddbb4007a7ed14fa7db0a5736594f2c7',pins)).create_view('e')
    b=BATCH/'输入与季包.parquet'
    db.read_parquet(bind(b,read(PROOF)['source'][str(b)],pins)).create_view('b')
    pages=[]
    for y in range(2015,2026):
        p=BASE/str(y)/'核对.json'
        bind(p,read(H)['parts'][str(y)],pins)
        check(not read(p)['returns_read'] and not read(p)['formal'],'scope')
        pages.append(chunk(p,'月末诊断.parquet'))
    db.read_parquet(pages).create_view('m')
    q=db.execute
    cases={v['offset']:(k,v) for k,vs in d['positions'].items() for v in vs}
    check(len(cases)==sum(map(len,d['positions'].values()))==203,'offsets')
    q('create table src(category varchar,id bigint)')
    db.executemany('insert into src values(?,?)',[(k,i) for i,(k,v) in cases.items()])
    q('create table targets as select s.*,x.* exclude(file_row_number) from src s join read_parquet(?,file_row_number=true) x on x.file_row_number=s.id',[path])
    digest=lambda x:hashlib.sha256(str(x).encode()).hexdigest()
    for i,s,a,p,dim,curr,u,state,miss in q('select id,security_id,acc,reportperiod,dimension,currency,reported_unit,link_state,missing_gp from targets').fetchall():
        v=cases[i][1]
        check([digest(s),digest(a),p,dim,curr,u,state,miss]==[v[k] for k in
              'sid_pin filing_pin reportperiod dimension currency original identity missing'.split()],'row '+str(i))
    check(q("select count(*),count(distinct security_id),countif(category='unsupported' and reported_unit='RUB' and currency='RUB'),countif(currency<>reported_unit) from targets").fetchone()==(203,39,6,197),'categories')
    folder,_,_,pool=frame('long',pins)
    current={r['永久ID']:r for r in rows(folder/'输入明细.csv')}
    ids={s for s, in q('select distinct security_id from targets').fetchall()}
    check(ids&current.keys()=={r['security_id'] for r in pool.values()}&ids=={'SHARADAR:121742'},'November')
    item=current['SHARADAR:121742']
    check(item['代码']=='CODA' and not any(item[k] for k in ['SEC申报编号','报告期','毛利USD']) and
          not q('select 1 from n join targets on n.sid=targets.security_id and n.accession=targets.acc').fetchall(),'07T')
    return current


def trace(q,current):
    q("""create temp table hit as select t.id,t.security_id,t.acc,t.ticker,t.currency,t.reported_unit,t.dimension,l.idx,l.reportperiod,t.date,l.filed,l.accession
         from targets t join l using(security_id,dimension,reportperiod)""")
    q("""create temp table refs as with x as (
         select security_id,d,route,unnest(ids) idx,'原窗口' role0 from c union all
         select security_id,d,earlier_route,unnest(earlier_ids),'较早窗口' from c)
         select hit.*,x.role0,m.d,m.gp_gap,m.amount_review,m.mom_gap,m.g_pos,m.eq_pos,m.g_n
         from x join hit using(security_id,idx) join m on m.sid=x.security_id and m.d=x.d
         where x.role0='较早窗口' or x.route=hit.dimension""")
    check(q('select count(*),count(distinct id),countif(acc=accession and date=filed) from hit').fetchone()==(28,28,26),'periods')
    check(q("""select count(*),count(distinct (security_id,d)),count(g_pos),count(eq_pos) from refs
           where role0='原窗口' and acc=accession""").fetchone()==(134,97,2,0),'use')
    check(q("""select count(*),count(distinct(security_id,d)) from refs where role0='较早窗口'""").fetchone()==(29,22),'earlier')
    check(q("""select count(*) from (select sid,unnest(earlier_ids) idx from e where alternative is not null) x
               join hit on x.idx=hit.idx and x.sid=hit.security_id""").fetchone()==(0,),'alternative')
    data=q("""select t.id,t.category,t.security_id,t.ticker,t.reportperiod,t.dimension,t.acc,t.currency,t.reported_unit,
              case when h.idx is null then '未定位' when h.acc=h.accession then '同申报' else '同期间不同申报' end,
              h.idx,h.accession,countif(r.role0='原窗口'),countif(r.role0='原窗口' and r.g_pos is not null),countif(r.role0='较早窗口')
              from targets t left join hit h using(id) left join refs r using(id) group by all order by t.id""").fetchall()
    out=['索引偏移 类别 永久编号 代码线索 期间 维度 索引申报 币种 原标签 原报映射 原报行 原报申报 对应原窗口次数 其中有名次 较早窗口次数 11月试排'.split()]
    for row in data:out.append([*row,'有该编号但未取该财报' if row[2] in current else '无该编号'])
    refrows=q("""select id,security_id,idx,acc,accession,acc=accession,role0,d,gp_gap,mom_gap,
                  case when role0='原窗口' then g_pos end,case when role0='原窗口' then eq_pos end
                  from refs order by id,d,role0""").fetchall()
    check(len(out)==204 and len(refrows)==172,'all records')
    return {'203条映射.csv':out,'引用与缺口.csv':['偏移 永久编号 原报行 索引申报 历史申报 同申报 范围 月末 原榜毛利缺口 动量缺口 原窗口毛利名次 原窗口组合名次'.split(),*refrows]}


def facts(q):
    prefix='842295/'+ACC.replace('-','')+'/'
    docs={prefix+n:verify_doc(prefix+n) for n in [ACC+'.txt','x10q2014q3.htm']}
    raw=(RAW/prefix/(ACC+'.txt')).read_text(errors='replace')
    xml,=[i.split('<XBRL>')[1].split('</XBRL>')[0].strip() for i in raw.split('<DOCUMENT>')
          if '<TYPE>EX-101.INS' in i and '<FILENAME>torm-20140930.xml' in i]
    check('<!DOCTYPE' not in xml and '<!ENTITY' not in xml,'xml')
    root=ET.fromstring(xml)
    unit,=[next(iter(n)).text for n in root if n.tag.endswith('}unit') and n.get('id')=='MYR']
    check(unit=='iso4217:MYR','measure')
    for name,x in [('SalesRevenueGoodsNet',11317000),('CostOfGoodsSold',9809000),('GrossProfit',1508000),('Assets',52039000)]:
        period='AsOf2014-09-30' if name=='Assets' else 'From2014-07-01to2014-09-30'
        field,=[n for n in root if n.tag.endswith('}'+name) and n.get('contextRef')==period]
        check(field.get('unitRef')=='MYR' and int(field.text)==x,'fact '+name)
    check(q("select primary_acc,unit1,unit2,gp1,gp2,reason from mixed where idx=2084143").fetchone()==
          (ACC,'MYR','USD',1508000,1508000,'TAG_PRESENTATION_CONFLICT'),'comparison')
    legs=q("""select b.idx,b.reportperiod,l.accession,b.revenue,b.cor,b.gp,b.assets,b.currency from b join l using(idx,security_id,reportperiod)
              where b.security_id=? and b.idx in (select unnest(?)) order by b.reportperiod""",[SID,IDS]).fetchall()
    check([r[0] for r in legs]==IDS and legs[0][2]==ACC and all(r[-1]=='USD' and int(r[3])-int(r[4])==int(r[5]) for r in legs),'ratio inputs')
    check(tuple(map(int,legs[0][3:7]))==(11317000,9809000,1508000,52039000),'feed')
    value=Fraction(sum(int(r[3])-int(r[4]) for r in legs),int(legs[-1][6]))
    check(value==Fraction(4807,43869),'window')
    return docs,value,['行 期间 申报 收入 成本 毛利 总资产 索引币种'.split(),*legs]


def rerank(q,value,pins):
    cases=q("""select d,security_id,idx,g_pos,g_n,eq_pos,mom_gap from refs where role0='原窗口' and g_pos is not null order by d""").fetchall()
    check(cases==[(day,SID,2084143,pos,size,None,'VOLUME_REVIEW') for day,pos,size in
                  [('2015-11-30',310,344),('2015-12-31',311,345)]],'affected')
    out=['月末 永久编号 精确值 原名次 原百分位 敏感性名次 敏感性百分位'.split()]
    changes=[]
    for day,_,_,rank,n,*_ in cases:
        (p,h),=q('select result,result_sha256 from read_parquet(?) where source=? and month=?',[str(INDEX),GP,day[:7]]).fetchall()
        check(q('select quarter_ordinals,route,exact,release_state from read_parquet(?) where security_id=? and observation_date=?',
                [bind(Path(p),h,pins),SID,day]).fetchall()==[(IDS,'ARQ',str(value),'HELD_CLOCK')],'raw inputs')
        src=q('select sid,exact,g_pos,g_score,g_n from m where d=? and g_pos is not null order by g_pos',[day]).fetchall()
        values={s:Fraction(v) for s,v,*_ in src}
        ordered=sorted(values,key=lambda s:(-values[s],s))
        keep=[s for s in ordered if s!=SID]
        check(len(ordered)==len(src)==n and values[SID]==value and keep[:20]==ordered[:20],'top20')
        def pct(s,group):
            return Fraction(50*(sum(values[o]<values[s] for o in group)+sum(values[o]<=values[s] for o in group)+1),len(group))
        moved=changed=top=0
        for s,v,pos,score,total in src:
            full=pct(s,ordered)
            check(total==n and ordered[pos-1]==s and abs(float(full)-score)<1e-10,'score')
            new=keep.index(s)+1 if s!=SID else None
            alt=pct(s,keep) if new else None
            moved+=int(bool(new) and new!=pos)
            changed+=int(bool(new) and full!=alt)
            top+=int(pos<=20 and full!=alt)
            out.append([day,s,v,pos,float(full),new,None if not new else float(alt)])
        check(moved==n-rank,'movement')
        changes.append(dict(day=day,rank=rank,n=n,withheld_n=n-1,moved=moved,percentile_changed=changed,
                            top20_percentile_changed=top,top20_order_changed=False))
    return out,changes


def main():
    with external_output_lock(M/'V3.2.lock'),connect() as db:
        task_check()
        guard(OUT,4<<30)
        pins={}
        current=inputs(db,pins)
        tables=trace(db.execute,current)
        docs,value,tables['四季核算.csv']=facts(db.execute)
        tables['隔离敏感性.csv'],changes=rerank(db.execute,value,pins)
        with TemporaryDirectory(dir=BASE) as td:
            tmp=Path(td)/'out'
            tmp.mkdir()
            for name,data in tables.items():csvfile(tmp/name,data)
            proof=dict(code=sha(CODE),pins=pins,sec=docs,files={k:sha(tmp/k) for k in tables},changes=changes,
                  exact_filings=26,other_filings=2,not_linked=175,exact_references=134,exact_month_keys=97,
                  grade='C',returns_read=False,formal=False,applied=False,scope='TORM 2014Q3 收入成本标签 MYR 与 USD 索引冲突。原数值吻合，不推定币种正确。只对两月毛利榜暂缓该键复算，原始分母保留。未入同池。较早窗口和异版另列。11 月试排 CODA 未用该申报。')
            write(tmp/REPORT.name,proof)
            if not OUT.exists():tmp.rename(OUT)
            check(read(REPORT)==proof and all(sha(OUT/k)==h for k,h in proof['files'].items()),'readback')
            record('05',REPORT)
            print(REPORT,sha(REPORT),changes)


if __name__=='__main__':main()
