"""Check every annual SEC fund class row, preserving the two distinct source locations."""
import csv,io,re
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from xml.etree import ElementTree as ET
from center import M,guard,check,read,sha,V,external_output_lock
from evidence import save_new
from governance import WORK,PLAN,RULE
from normalize import connect
from fund_series_sources import OUT as FILES,RAW,INDEX,URL,receipt,discover
from holding_identity import RULES as BASE

SCRIPT=Path(__file__)
OUT=WORK/'基金份额历史索引'/sha(SCRIPT)[:16]/FILES.name
RECORD=OUT/'名录比对.json'
XML_FIELDS='reporting_file_number cik entity_name entity_org_type series_id series_name class_id class_name class_ticker'.split()
YEARS=tuple(str(y) for y in range(2010,2027))
POLICY=dict(BASE,目标='逐年还原证券主档遗漏的基金登记证据。并行格式作为同一来源的完整性复查。',
 范围='官网 2010–2026 年全部年度 CSV 和 XML。保留没有可用日期或交易代码的记录。',
 业务边界='登记记录不证明销售、活跃、交易场所或期间内持续有效。不得合并不同份额。两个格式源自同一监管目录。',
 输入='SEC 目录原件、目录行更新日、全部文件及下载时间、哈希和长度。',
 输出='年度明细保留原始定位、机构及两级编号、代码、同键冲突与格式差异。原始名称和地址按行号回读。',
 判断规则='按文件、年份、原序号核对。CIK 保留十位。份额 ID 与系列 ID 不可替换。缺失、重复、错列、格式不符、未见对侧均单列。',
 容差='代码保留大小写。仅去首尾空白。数字 CIK 补前导零。NULL、[NULL]、空和 n/a 等标记不得当证券代码。',
 核验依据=URL,异常分类='记录和格式单独计数。无标注日期时禁止按年份或下载时间推断可用性。',
 关联影响='Q02、Q03、Q14、Q16、Q19、Q22。原始登记信息仅补充身份线索。',
 独立验收='逐年从原始两种格式重新提取，核对序号、所有身份键和交易代码、两侧差集，再比对应有持仓清单。',
 完成条件='原件全登记，所有实际行和非数据行可追溯。无证证券继续受限。')
def inputs():
    paths=read(FILES/'原件.json')
    jobs=discover()
    check(sha(FILES/'原件.json')=='94ec13e757ca4067822762f133fc2cb33c48377e1fa5de6e22a41a9fcd435534'
      and paths['binding']==sha(FILES/'清单.json') and read(FILES/'清单.json')['jobs']==jobs
      and read(FILES/'清单.json')['page']==receipt(INDEX,URL),'目录')
    for name,job in jobs.items():
        p=RAW/name
        check(receipt(p,job['url'])['sha256']==paths['files'][name],'原始文件 '+name)
    return dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,source=sha(FILES/'原件.json'),
                manifest=paths,days={k:j['day'] for k,j in jobs.items()},policy=POLICY,eligible=False)
def csvrows(p,excluded):
    with p.open(encoding='utf-8-sig',newline='') as f:
        header=False
        for i,row in enumerate(csv.reader(f,strict=True),1):
            check(len(row) in (14,16),'原始列数 '+str((p.name,i)))
            if row[1].strip() in ('CIK','CIK Number'):
                check(not header and row[4].lower().replace('_',' ')=='series id' and
                   row[6].lower().replace('_',' ')=='class id' and row[8].lower().replace('_',' ').startswith('class ticker'),'表头')
                header=True
                excluded.append([i,'HEADER'])
            elif row[1].strip().isdigit():
                check(header,'无表头')
                yield i,row[:9],bool(any(row[14:]))
            else:
                check((not any(row)) or (not any(row[1:]) and row[0] in
                  ('Request for Series & Class Report with Address Data','Open Gov Series and Class List v final','No filters applied'))
                  or all(set(r)<=set('-') for r in row),'未知非记录行')
                excluded.append([i,'FURNITURE'])
        check(header,'缺失表头')
def xmlrows(p):
    b=p.read_bytes()
    check(b'<!ENTITY' not in b and b'<!DOCTYPE' not in b,'XML')
    doc=ET.fromstring(b)
    check(doc.tag=='root','根标签')
    for i,n in enumerate(doc,1):
        check(n.tag=='company' and len(n)==len({a.tag for a in n}),'字段唯一性')
        fields={c.tag:c.text or '' for c in n}
        yield i,[fields.get(k,'') for k in XML_FIELDS],False
def classify(row,extra):
    filing,cik,company,org,series,series_name,cl,clname,ticker=(s.strip() for s in row)
    if re.fullmatch(r'[0-9]{1,10}',cik):cik=cik.zfill(10)
    if extra:flag='EXTRA_COLUMN'
    elif not re.fullmatch(r'[0-9]{10}',cik) or not int(cik):flag='CIK'
    elif not re.fullmatch('S[0-9]{9}',series):flag='SERIES'
    elif not re.fullmatch('C[0-9]{9}',cl):flag='CLASS'
    elif ticker.upper() in ('','NULL','[NULL]','N/A','NONE','NOT APPLICABLE'):flag='NO_SYMBOL'
    elif not re.fullmatch('[A-Z][A-Z0-9]{0,9}',ticker):flag='REVIEW_SYMBOL'
    else:flag='IDENTIFIER'
    return [cik,series,cl,ticker,filing,org,company,series_name,clname,flag]
def build(yr,folder,db):
    excluded=[];counts=Counter()
    rawfile=folder/'原序.csv'
    with rawfile.open('x',newline='') as f:
        writer=csv.writer(f)
        writer.writerow(['fmt','ordinal','cik','series_id','class_id','ticker','file_no','org','issuer','series_name','class_name','form_state'])
        for mode,items in [('CSV',csvrows(RAW/(yr+'.csv'),excluded)),('XML',xmlrows(RAW/(yr+'.xml')))]:
            for i,row,extra in items:
                writer.writerow([mode,i,*classify(row,extra)])
                counts[mode]+=1
    q=db.execute
    q("""create or replace temp table items as select * exclude(ordinal), ordinal::int ordinal,
        count(*) over(partition by fmt,class_id) repeats
        from read_csv(?,header=true,all_varchar=true,nullstr='__reserved_null__',parallel=false)""",[str(rawfile)])
    q("""create or replace temp table classrows as
        select a.fmt,a.ordinal,a.cik,a.series_id,a.class_id,a.ticker,a.form_state,
            case when a.form_state not in ('IDENTIFIER','NO_SYMBOL','REVIEW_SYMBOL') then 'INVALID_ID'
                when a.repeats<>1 then 'DUPLICATE'
                when b.ordinal is null then 'NO_UNIQUE_PEER'
                when a.cik<>b.cik or a.series_id<>b.series_id or a.ticker<>b.ticker
                  or b.form_state not in ('IDENTIFIER','NO_SYMBOL','REVIEW_SYMBOL') then 'CONFLICT'
                when a.file_no<>b.file_no or a.org<>b.org or a.issuer<>b.issuer or a.series_name<>b.series_name
                  or a.class_name<>b.class_name then 'NAME_OR_ORG'
                else 'SAME' end pair_state,b.ordinal peer
        from items a left join items b on a.class_id=b.class_id and a.fmt<>b.fmt
        and a.repeats=1 and b.repeats=1""")
    p=folder/'原序.parquet'
    q('copy (select * from classrows order by fmt,ordinal) to ? (format parquet, compression zstd)',[str(p)])
    check(dict(q("select fmt,count(*) from read_parquet(?) group by 1",[str(p)]).fetchall())==counts,'实际行')
    for a,b in [('classrows','read_parquet(?)'),('read_parquet(?)','classrows')]:
        check(not q('select 1 from (select * from '+a+' except all select * from '+b+') limit 1',[str(p)]).fetchall(),'读回')
    stats=[list(r) for r in q('select fmt,form_state,pair_state,count(*) from classrows group by 1,2,3 order by 1,2,3').fetchall()]
    rawfile.unlink()
    return dict(counts=dict(counts),ignored=excluded,states=stats,sha256=sha(p))
def run():
    guard(OUT,5<<30)
    cfg=inputs()
    OUT.mkdir(parents=True,exist_ok=True)
    mark=save_new(OUT/'来源.json',cfg)
    periods={};totals=Counter();states=Counter()
    with connect() as db:
        for yr in YEARS:
            part=OUT/yr
            if not part.exists():
                with TemporaryDirectory(dir=OUT) as tmp:
                    data=build(yr,Path(tmp),db)
                    save_new(Path(tmp)/'核对.json',dict(year=yr,source=mark,eligible=False,**data))
                    Path(tmp).rename(part)
            f=part/'核对.json'
            r=read(f)
            check(r['source']==mark and r['year']==yr and r['sha256']==sha(part/'原序.parquet'),'年度回读')
            periods[yr]=sha(f)
            totals.update(r['counts'])
            for mode,flag,pair,n in r['states']:states[mode+' '+pair]+=n
            print(yr,r['counts'],[tuple(v[1:]) for v in r['states'] if v[0]=='CSV' and v[2]!='SAME'][:5],flush=True)
    print(RECORD,save_new(RECORD,dict(years=periods,source=mark,counts=dict(totals),states=dict(states),eligible=False)),states)
if __name__=='__main__':
    with external_output_lock(M/'基金份额历史核对.lock'):run()
