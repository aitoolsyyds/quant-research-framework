"""Rebuild the source locator index for monetary checks, keeping the complete SEC NUM key."""
import argparse
from collections import Counter
from pathlib import Path
import shutil
import tempfile
import zipfile

from center import V,M,guard,external_output_lock,read,sha,check
from evidence import save_new
from governance import PLAN,RULE,WORK
from security_sources import RAW
from normalize import connect
from fiscal_fsds import OUT as FS,POLICY as P

SCRIPT=Path(__file__)
OUT=WORK/'财报金额原表'/sha(SCRIPT)[:16]
TAGS=sorted(set("""
Assets Liabilities StockholdersEquity StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest
LiabilitiesAndStockholdersEquity MinorityInterest LiabilitiesCurrent AssetsCurrent AssetsNoncurrent
LiabilitiesNoncurrent Equity EquityAttributableToOwnersOfParent NoncontrollingInterests EquityAndLiabilities
Revenues Revenue RevenueFromContractWithCustomerExcludingAssessedTax RevenueFromContractWithCustomerIncludingAssessedTax
SalesRevenueNet SalesRevenueGoodsNet SalesRevenueServicesNet CostOfRevenue CostOfGoodsSold CostOfGoodsAndServicesSold
CostOfSales GrossProfit NetIncomeLoss ProfitLoss ProfitLossAttributableToOwnersOfParent
OperatingIncomeLoss EarningsPerShareBasic EarningsPerShareDiluted CashAndCashEquivalentsAtCarryingValue
CashAndCashEquivalents CommonStockSharesOutstanding WeightedAverageNumberOfSharesOutstandingBasic
""".split()))
POLICY=dict(P,目标='逐包从 SEC 财务数据集复查金额、单位和来源，保留可重复核对的完整原始定位。',
 范围='全部已冻结季度 ZIP 的全部 NUM 行、全部 SUB 申报。抽取定义的报表相关标签及同名扩展标签，保留零值、空值、分部和共同申报上下文。',
 业务边界='定期报告季包并非全部披露。近似报告期、不同分类法、单位、分项与重述均不合并。不得将 SEC 一项披露的多份副本当作独立来源。',
 输入='季度来源复核中的原包、下载凭证、字段和每个成员摘要、完整行数。',
 输出='每季定位表、申报对照、来源行号和 SHA、整包及标签分母、上下文与单位原文。',
 判断规则='保留 adsh、tag、version、ddate、qtrs、uom、segments、coreg 八字段，使用原件内从一开始且包含表头的逻辑记录序号追踪每次出现。原值和脚注原文不截断，不解析为二进制浮点。',
 核验依据='https://www.sec.gov/files/financial-statement-data-sets.pdf 与源件、冻结 ZIP 的 SHA 和每成员摘要。',
 容差='原始字段、行数、来源摘要及关联必须准确。日期或计量有歧义时不推断。',
 异常分类='包损坏、成员变化、列变动、申报号无定位、金额不明、多个维度、相同标签含义不同。',
 修复方法='先定位原包，再独立逐行检查；必要时复核注册声明、原申报和分类法。',修复边界='仅生成核验证据，不修改原包、历史试算或正式版本。',
 关联影响='财务金额、单位、版本、毛利资产分子与分母及下游历史输入。',
 独立验收='原始主表与逐件定位双向统计，按字节逐行重建所选标签，保留偏差。',失败恢复='先校验已完成季度绑定和原件，再续未完成部分。临时目录中完成回读，再原子移动。',
 完成条件='全部文件和全部行分母对齐，抽取记录可按归档和原行重读。仅证明来源定位。',
 持续维护='快照、标签或规则变更时新建版本，保留旧定位和引用。')

def context():
    manifest=FS/'版本.json'
    cfg=read(manifest)
    quality=RAW.parent/'derived/fsds_quality.json'
    check(len(POLICY)==16 and cfg['plan']==sha(PLAN) and cfg['snapshot']==V and cfg['version']==RULE and
          sha(manifest)==read(FS/'逐键/回读.json')['manifest'] and sha(quality)==cfg['quality'],'prior scope')
    sources={}
    for item in read(quality)['packages']:
        file=Path(item['path'])
        pointer=Path(str(file)+'.meta.json')
        k=file.name
        check(k not in sources and file==RAW/'fsds'/k and sha(pointer)==cfg['quarters'][k]['metadata'] and
              read(pointer)['sha256']==item['sha256']==cfg['quarters'][k]['archive'],'prior reference')
        parts={m['name']:m for m in item['members'] if m['name'] in ('num.txt','sub.txt')}
        check(len(parts)==2 and parts['sub.txt']==cfg['quarters'][k]['sub'],'members')
        sources[k]=dict(sha256=item['sha256'],members=parts)
    check(set(sources)==set(cfg['quarters']),'quarter list')
    return dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,prior=sha(manifest),
                policy=POLICY,tags=TAGS,sources=sources)

def stage(d,path,name,defn):
    if defn['rows']:
        d.execute(f"""create or replace temp view {name} as select * from read_csv('{path}',
           header=true,delim='\t',quote='"',escape='"',all_varchar=true,strict_mode=true,
           nullstr='__NEVER_NULL_FSDS__',parallel=false) with ordinality""")
    else:
        cols=','.join('"'+s+'" varchar' for s in defn['fields'])
        d.execute(f'create or replace temp table {name} ({cols},ordinality bigint)')
    check(d.sql('select * from '+name).columns==defn['fields']+['ordinality'],'schema '+name)

def extract(folder,k,item,binding):
    guard(folder,5<<30)
    with zipfile.ZipFile(RAW/'fsds'/k) as z,connect() as d:
        for member,metadata in item['members'].items():
            check(z.namelist().count(member)==1,'missing or repeated '+member)
            path=folder/member
            with z.open(member) as src,path.open('xb') as f:
                shutil.copyfileobj(src,f,4<<20)
            check(path.stat().st_size==metadata['uncompressed_bytes'] and sha(path)==metadata['sha256'],'bytes '+member)
            stage(d,path,member[:3],metadata)
        d.execute("""create temp table filers as select adsh,cik,form,period,fy,fp,filed,accepted,nciks,aciks,
                     prevrpt,instance,ordinality+1 sub_line from sub""")
        n,distinct=d.execute('select count(*),count(distinct adsh) from filers').fetchone()
        check(n==distinct==item['members']['sub.txt']['rows'],'filers')
        d.execute('create temp table tag_list(tag varchar primary key)')
        d.executemany('insert into tag_list values (?)',[(tag,) for tag in TAGS])
        scanned,lines,missing,wanted=d.execute("""select count(*),max(n.ordinality),countif(f.adsh is null),
           countif(t.tag is not null) from num n left join filers f using(adsh) left join tag_list t using(tag)""").fetchone()
        check(scanned==item['members']['num.txt']['rows']==(lines or 0),'NUM count')
        d.execute("""create temp table hits as select n.adsh,n.tag,n.version,n.ddate,n.qtrs,n.uom,n.segments,n.coreg,
               n.value,n.footnote,n.ordinality+1 num_line from num n semi join tag_list t using(tag)""")
        count,positions,dim,nil,custom=d.execute("""select count(*),count(distinct num_line),
             countif(segments<>'' or coreg<>''),countif(value=''),countif(version=adsh) from hits""").fetchone()
        check(count==(wanted or 0)==positions,'selection')
        bytag=dict(d.execute('select tag,count(*) from hits group by tag').fetchall())
        for rel in ('filers','hits'):
            dest=folder/(rel+'.parquet')
            d.execute(f'copy {rel} to ? (format parquet,compression zstd)',[str(dest)])
            d.read_parquet(str(dest)).create_view('written',replace=True)
            for a,b in [(rel,'written'),('written',rel)]:
                check(not d.execute(f'select * from {a} except all select * from {b} limit 1').fetchall(),'parquet fields')
    for member in item['members']:
        (folder/member).unlink()
    counts=dict(quarters=1,filings=n,examined=scanned,unlinked=missing or 0,selected=count,context=dim or 0,
                empty=nil or 0,extension=custom or 0)
    save_new(folder/'回读.json',dict(binding=binding,package=k,source=item['sha256'],counts=counts,tags=bytag,
           files={f.name:sha(f) for f in folder.glob('*.parquet')},eligible=False))

def verify_part(folder,k,item,binding):
    proof=read(folder/'回读.json')
    check(proof['binding']==binding and proof['package']==k and proof['source']==item['sha256']
        and set(proof['files'])=={'filers.parquet','hits.parquet'} and
        all(sha(folder/n)==h for n,h in proof['files'].items()),'archive part '+k)
    check(proof['counts']['examined']==item['members']['num.txt']['rows'] and
        sum(proof['tags'].values())==proof['counts']['selected'],'population '+k)
    return proof

def run(trial):
    guard(OUT,6<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    cfg=context()
    key=save_new(OUT/'范围.json',cfg)
    sums,tags,parts=Counter(),Counter(),{}
    for k,item in sorted(cfg['sources'].items()):
        if trial and k not in ('2009q1.zip','2011q2.zip','2025q3.zip'):
            continue
        check(sha(RAW/'fsds'/k)==item['sha256'],'archive '+k)
        folder=OUT/k[:-4]
        if not folder.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as work:
                tmp=Path(work)/'quarter'
                tmp.mkdir()
                extract(tmp,k,item,key)
                check(sha(SCRIPT)==cfg['program'],'script changed')
                tmp.rename(folder)
        data=verify_part(folder,k,item,key)
        sums.update(data['counts'])
        tags.update(data['tags'])
        parts[k]=sha(folder/'回读.json')
        if trial or len(parts)%5==0:
            print(k,len(parts),dict(sums),flush=True)
    if not trial:
        check(sums['filings']==read(FS/'逐键/回读.json')['filings'] and len(parts)==len(cfg['sources']),'scope')
        print(save_new(OUT/'金额原件.json',dict(binding=key,parts=parts,counts=dict(sums),tags=dict(tags),eligible=False)),dict(sums))

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--trial',action='store_true')
    with external_output_lock(M/'财报金额原表.lock'):
        run(parser.parse_args().trial)
