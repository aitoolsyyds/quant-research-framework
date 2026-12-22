"""ADTX: test an exact-version, field-scoped correction. Nothing here updates the production catalog."""
from pathlib import Path
from collections import Counter
from decimal import Decimal
import hashlib,re
from xml.etree import ElementTree as ET
from center import M,V,guard,read,sha,external_output_lock,check
from governance import WORK,PLAN,RULE
from evidence import save_new
from normalize import connect
from filing_revision_xml import REPORT as XML,POLICY as BASE
from filing_revision_sources import SCOPE,PRIORITY,path
from filing_directory_match import compare
from filing_shift_facts import extract
from filing_versions_used import BIND,ROWS,REPORT
SCRIPT=Path(__file__)
OUT=WORK/'财报修正隔离层'/sha(SCRIPT)[:16]
PROPOSAL=OUT/'ADTX.json'
ACC='0001213900-25-044298'
CIK='0001726711'
SEC='SHARADAR:631604'
TAGS={'revenue':'Revenues','cor':'CostOfRevenue','gp':'GrossProfit','opex':'OperatingExpenses','opinc':'OperatingIncomeLoss'}
POLICY=dict(BASE,目标='逐项核 Aditxt 第一季度成本符号及派生影响，逐字段绑定旧版和回退。仅写隔离层。',
 范围='2025-03-31 ARQ 三个列报金额及毛利率、三个 ART 窗口各四项。2025-12-31 年报与滚动样本作为不修改对照。全库 AR 与 MR 反号候选另列。',
 判断规则='主申报及 XBRL 的 CIK、实际期间、单位、精度、列和符号为依据。成本、毛利、营业利润直接定位，毛利率按原有三位小数推导。滚动调整仅验证单次影响，保持其他季度不变，不推断其他差异同因。',
 业务边界='原件、快照、原试算、正式入口不改。SEC 同一申报多个载体不算独立发布。申报封装计数、供应商到达时间和其他季度尚未独立通过。历史可用时间未知。',
 失败恢复='按完整主键和字段前值验证。回退按版本移除本隔离层，回查源文件摘要。时间或摘要偏移禁止套用。',
 独立验收='按另取主件内联标签和正文验证，原始包重读，四季比较年度与每个滚动窗口，测试错版本、键、原值及重复应用。')
def sources():
    cfg=read(SCOPE);row=cfg['tasks'][ACC]
    check(sha(XML)=='9f0e3742633d03ef419816e8624d50018111379a447f30d5e4a7a4e3decd5c51' and read(XML)['source']==sha(PRIORITY)
       and read(PRIORITY)['binding']==sha(SCOPE) and row['cik']==CIK and row['form']=='10-Q' and row['reportDate']=='2025-03-31'
       and row['filingDate']=='2025-05-15' and row['acceptanceDateTime']=='2025-05-15T20:36:46.000Z','申报绑定')
    f=path(row);idx=f.with_name(ACC+'-index.htm');main=f.with_name(row['primaryDocument'])
    h=read(XML)['items'][ACC]['header']
    check(sha(f)==read(PRIORITY)['files'][ACC]['digest'] and h['issuers']==[CIK] and
          all(v for k,v in h['checks'].items() if k!='documents'),'申报')
    directory=compare(ACC,idx,h)
    check(directory['header_agrees'] and directory['json_clock_agrees'] and not directory['issues'] and
        not directory['unmatched_inputs'] and not directory['missing_renders'] and
        directory['state']=='COUNT_REVIEW' and (directory['declared'],directory['container'])==(70,69),'附件')
    check(sha(main)==read(main.with_suffix('.htm.json'))['sha256']=='de54ca7d6f0209e6d431f6e7956d9ab9d9b363019e3a77e5c29f4afb7fb77e54'
       and sha(idx)=='0a2153403cfcd28f2b02df18449a17bd2cb1450555d2a174acc8c9fede6a4731','主件及目录')
    return f,idx,main,h,directory
def amounts(f,h):
    seq,xml=extract(f.read_bytes(),h)
    check(hashlib.sha256(xml).hexdigest()==read(XML)['items'][ACC]['xml'],'附件')
    root=ET.fromstring(xml)
    contexts=[e.get('id') for e in root.findall('{*}context') if e.findtext('{*}entity/{*}identifier')==CIK
       and e.findtext('{*}period/{*}startDate')=='2025-01-01' and e.findtext('{*}period/{*}endDate')=='2025-03-31'
       and e.find('.//{*}segment') is None and e.find('.//{*}scenario') is None]
    check(contexts==['c0'],'期间')
    usd={e.get('id') for e in root.findall('{*}unit') if len(e)==1 and e.findtext('{*}measure')=='iso4217:USD'}
    values={};evidence={}
    for field,tag in TAGS.items():
        (pos,v),=[(i,e) for i,e in enumerate(root) if e.tag.endswith('}'+tag) and '/us-gaap/' in e.tag and e.get('contextRef') in contexts]
        check(v.get('unitRef') in usd and v.get('decimals')=='0','单位')
        values[field]=int(v.text)
        evidence[field]=dict(tag=v.tag,seq=seq,context=contexts[0],ordinal=pos,decimals=0,unit='USD',value=v.text)
    check(values['revenue']-values['cor']==values['gp'] and values['gp']-values['opex']==values['opinc'],'利润关系')
    return values,evidence
def margin(gp,rev):
    return str((Decimal(gp)/Decimal(rev)).quantize(Decimal('0.001')))
def run():
    guard(OUT,4<<30)
    f,idx,main,h,directory=sources()
    values,evidence=amounts(f,h)
    parts=read(BIND)['parts']
    check(sha(ROWS)==read(REPORT)['rows'] and sha(BIND)==read(REPORT)['binding'] and all(sha(Path(k))==v for k,v in parts.items()),'输入')
    root=M.parent/'02_标准化数据'
    masters={name:read(root/name/V/'manifest.json')['files'] for name in ['tickers','descriptions']}
    check(all(sha(Path(k))==v for files in masters.values() for k,v in files.items()),'字典')
    with connect() as db:
        q=db.execute
        db.read_parquet(list(parts),hive_partitioning=False).create_view('raw')
        check(q("""select permaticker,currency,name,secfilings from read_parquet(?,hive_partitioning=false)
            where ticker='ADTX' and "table"='fundamentals'""",[list(masters['tickers'])]).fetchall()==
           [('631604','USD','ADITXT INC','https://www.sec.gov/cgi-bin/browse-edgar?action=getcompany&CIK='+CIK)],'主体')
        check(q("""select count(*) from read_parquet(?,hive_partitioning=false) where "table"='fundamentals'
             and indicator='grossmargin' and description like '%[GP]%[Revenue]%'""",[list(masters['descriptions'])]).fetchone()==(1,),'毛利率')
        cur=q("""select * from raw where ticker='ADTX' and reportperiod between '2025-03-31' and '2025-12-31' order by reportperiod,dimension""")
        labels=[c[0] for c in cur.description]
        rows=[dict(zip(labels,r)) for r in cur.fetchall()]
        by={(r['dimension'],r['reportperiod']):r for r in rows}
        check(len(by)==len(rows),'版本重复')
        uses=[list(r) for r in q("""select observation_date,ordinal,dependency from read_parquet(?) where security_id=? and
            ticker='ADTX' and dimension='ARQ' and reportperiod='2025-03-31' and reads_revenue_cor order by 1""",[str(ROWS),SEC]).fetchall()]
        check([v[0] for v in uses]==['2025-08-29','2025-09-30','2025-11-28','2025-12-31'],'历史影响')
        flags=[list(x) for x in q("""select a.ticker,a.dimension,a.date,a.reportperiod,a.fiscalperiod,b.fiscalperiod,
            a.cor,b.cor,a.revenue,b.revenue,a.gp,b.gp from raw a join raw b on a.ticker=b.ticker and a.reportperiod=b.reportperiod
            and right(a.dimension,1)=right(b.dimension,1) where a.dimension like 'AR%' and b.dimension like 'MR%'
            and nullif(a.cor,'')::bigint<>0 and nullif(a.cor,'')::bigint=-nullif(b.cor,'')::bigint order by 1,2,3,4""").fetchall()]
    src=by['ARQ','2025-03-31']
    check(src['date']=='2025-05-15' and src['fiscalperiod']=='2025-Q1' and src['revenue']==str(values['revenue']) and src['opex']==str(values['opex']),'主键')
    impact={k:values[k]-int(src[k]) for k in ('cor','gp','opinc')}
    check(impact=={'cor':1468,'gp':-1468,'opinc':-1468} and len(flags)==50,'差额')
    changes=[]
    for dim,end in [('ARQ','2025-03-31')]+[('ART',d) for d in ('2025-03-31','2025-06-30','2025-09-30')]:
        v=by[dim,end];m=by['M'+dim[1:],end]
        updates={k:str(int(v[k])+delta) for k,delta in impact.items()}
        updates['grossmargin']=margin(updates['gp'],v['revenue'])
        check(margin(v['gp'],v['revenue'])==v['grossmargin'] and all(m[k]==value for k,value in updates.items()),'同期对照')
        for field,new in updates.items():
            key=[v[x] for x in ['ticker','dimension','date','reportperiod']]
            changes.append(dict(id='ADTX-'+dim+'-'+end+'-'+field,snapshot=V,key=key,field=field,old=v[field],new=new,
               unit='ratio' if field=='grossmargin' else 'USD',basis='WINDOW_IMPACT' if dim=='ART' else 'RATIO' if field=='grossmargin' else 'REPORTED',
               effective=None,eligible=False))
    check(len(changes)==16 and all(by['ART','2025-12-31'][k]==by['ARY','2025-12-31'][k] for k in impact),'边界')
    rec=dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,source=sha(XML),inputs=sha(REPORT),
       primary=str(main),primary_hash=sha(main),directory=directory,dictionary=masters,filing=ACC,cik=CIK,security=SEC,issuer='ADITXT INC',
       sec_received_utc=read(SCOPE)['tasks'][ACC]['acceptanceDateTime'],public_at=None,vendor_at=None,amounts=evidence,changes=changes,
       uses=uses,opposite_sign_candidates=flags,reason='原申报成本符号与归档相反，原件直接列示成本、毛利及营业亏损。三个滚动窗口为传导试验。',
       hold=['附件计数 70 与 69','历史供应商到达未核实','滚动窗口依赖其他原季度','待独立复核'],rollback='排除该隔离层并复验原摘要',
       eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROPOSAL,rec),impact,uses,len(changes),len(flags))
    check(read(PROPOSAL)==rec,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
