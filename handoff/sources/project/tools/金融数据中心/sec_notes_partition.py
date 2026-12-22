from issuer_spells_audit import (REPORT as AUD,M,O,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,VERSION,
    TemporaryDirectory,persist,POLICY as BASE)
from issuer_spells_clock import PACKAGE,RECEIPT
from research_gp_exposure import F,ROLES
from zipfile import ZipFile
from decimal import Decimal
from review_amounts import clean,rows
from datetime import datetime
import json,re
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]

from sec_notes_source import ROOT,INDEX,catalog,take
import argparse
from collections import Counter
from csv import writer
POLICY=dict(BASE,目标='批量取得同一份申报、同一上下文内的证券代码、类别、交易所三项线索，保留原始文本及全部不完整、重复、多主体和旧年度。',
 范围='按SEC附注包独立分区，覆盖目标期间全部表单与上市状态，仅抽取登记信息标签。每份申报及没有三项标签的申报均计入。',
 输入='官方附注数据集 sub.tsv 与 txt.tsv，按目录冻结URL、包摘要、申报号和实际行号。后续独立比对申报受理时间、证券身份。',
 判断规则='同申报、版本、日期、期间、维度、共同登记主体和上下文都相同才组合，不跨上下文补值。只用非空唯一三项、标准标签、无共同登记与多账户疑问的行作候选。',
 业务边界='申报时点为登记线索，不能证明连续交易、历史成分或首个可得时刻。同源多次申报不产生第二独立来源，禁止当作证券池。',
 输出='每包所有申报、选定原始字段、同上下文组合、逐项质量状态，原件行号从一计且包含标题行。',
 独立验收='以不同实现复验原始分隔文件与组合分组、申报冲突和日期。核对明细与原文跨接，跨月重复另审。',
 失败恢复='分包归档。重启前按源摘要与程序逐件验证。未冻结的新版本不可沿用现有摘要。')
TAGS=('Security12bTitle','SecurityExchangeName','TradingSymbol','NoTradingSymbolFlag','EntityCentralIndexKey','DocumentPeriodEndDate','EntityRegistrantName')
WANTED=frozenset(s.encode() for s in TAGS)
SUB='adsh cik name form period filed accepted nciks aciks instance'.split()
TXT='adsh tag version ddate qtrs iprx lang dimh dimn coreg context value'.split()
SAMPLES=('2018q4','2019q3','2025_11','2025_12')
def report(name):return OUT/name/'身份抽取.json'
def binding(name):
    links=catalog(0);reg=INDEX/'目录.json'
    check(sha(reg)=='cb1c342c5d746efebd9c6869631c2a3b38b2dc8819aa266020fd0ad1743f1dae' and name in links,'目录变化')
    check((ROOT/name).is_dir(),'请先取得 '+name)
    src,rc=take(name,0)
    check(read(rc)['url']==links[name],'来源重定向')
    pins={str(x):sha(x) for x in (reg,rc,src,INDEX/'SEC.html')}
    return src,pins
def get(db,z,key,tmp):
    cols=TXT if key=='txt' else SUB
    total=kept=0
    path=tmp/(key+'.csv')
    with z.open(key+'.tsv') as stream,path.open('x',encoding='utf-8',newline='') as f:
        w=writer(f);w.writerow(['line0',*cols])
        head=stream.readline().decode('utf-8-sig').rstrip('\r\n').split('\t')
        check(head[:2]==['adsh',cols[1]] and len(head)==len(set(head)) and set(cols)<=set(head),'字段漂移')
        ix=[head.index(s) for s in cols]
        for j,line in enumerate(stream,2):
            total+=1
            if key=='txt' and line.split(b'\t',2)[1] not in WANTED:continue
            fields=line.rstrip(b'\r\n').decode('utf-8').split('\t')
            check(len(fields)==len(head),'列数 '+str(j))
            w.writerow([j,*(fields[i] for i in ix)]);kept+=1
    db.execute(f"""create temp table {key} as select line0::bigint line0,* exclude(line0)
        from read_csv(?,all_varchar=true,header=true,delim=',',quote='"',escape='"',nullstr='__NEVER__',strict_mode=true)""",[str(path)])
    check(db.execute(f"select count(*),count(distinct line0) from {key}").fetchall()==[(kept,kept)],'行数')
    path.unlink()
    return total,kept
def build(db):
    q=db.execute
    check(not q("select 1 from sub group by adsh having count(*)<>1 limit 1").fetchall(),'多申报')
    check(not q("select 1 from txt anti join sub using(adsh) limit 1").fetchall(),'无对应申报')
    q("""create temp table securities as with a as
        (select adsh,version,ddate,qtrs,dimh,dimn,coreg,context,
        countif(tag='TradingSymbol') n_sym,countif(tag='Security12bTitle') n_title,
        countif(tag='SecurityExchangeName') n_ex,countif(tag='NoTradingSymbolFlag') n_flag,
        max(value) filter(tag='TradingSymbol') sym0,max(value) filter(tag='Security12bTitle') title0,
        max(value) filter(tag='SecurityExchangeName') venue0,
        bool_or(iprx<>'0') variants,list(line0 order by line0) refs
        from txt where tag in ('TradingSymbol','Security12bTitle','SecurityExchangeName','NoTradingSymbolFlag')
        group by all)
        select a.*,case when not starts_with(version,'dei/') then 'NON_STANDARD'
           when coreg<>'' or nciks<>'1' or aciks<>'' then 'COREG'
           when variants or greatest(n_sym,n_ex,n_title)>1 or (n_sym>0 and n_flag>0) then 'REPEATED'
           when n_flag>0 then 'NO_SYMBOL_FLAG'
           when n_sym=0 or trim(sym0)='' then 'NO_SYMBOL'
           when n_ex=0 or n_title=0 or trim(venue0)='' or trim(title0)='' then 'SYMBOL_ONLY'
           when trim(context)='' then 'MISSING_CONTEXT'
           else 'TRIPLE' end status0,false eligible
         from a join sub using(adsh)""")
    q("""create temp table items as with ids as (select adsh,count(*) n_id,count(distinct value) n_val,
        min(value) filing_cik from txt where tag='EntityCentralIndexKey' and coreg='' and starts_with(version,'dei/') group by 1)
       select s.*,lpad(cik,10,'0') company,i.* exclude(adsh),case when n_val is null then 'NO_ID'
          when n_val>1 or not regexp_full_match(filing_cik,'[0-9]{1,10}') then 'AMBIGUOUS'
          when try_cast(cik as bigint)=try_cast(filing_cik as bigint) then 'AGREE' else 'CONFLICT' end cik_status,
          coalesce(n,0) context_count,coalesce(n3,0) triples,false eligible from sub s left join ids i using(adsh)
        left join (select adsh,count(*) n,countif(status0='TRIPLE') n3 from securities group by 1) j using(adsh)""")
    check(not q("""select 1 from items where not regexp_full_match(cik,'[0-9]{1,10}') or eligible or
         not regexp_full_match(adsh,'[0-9]{10}-[0-9]{2}-[0-9]{6}') limit 1""").fetchall(),'申报标识')
    return dict(status=[list(r) for r in q('select status0,count(*) from securities group by 1 order by 1').fetchall()],
        coverage=list(q("""select count(*),countif(cik_status='AGREE'),countif(context_count=0),
          countif(triples>0),sum(triples),countif(triples>1),countif(second(accepted::timestamp)<>0)
          from items""").fetchall()[0]),tags=[list(r) for r in q("select tag,count(*) from txt group by 1 order by 1").fetchall()])
def run(name):
    guard(OUT,8<<30);OUT.mkdir(exist_ok=True,parents=True)
    src,pins=binding(name);dest=report(name)
    common=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),
        partition=name,source=pins,policy=POLICY,eligible=False,applied=0)
    if dest.exists():
        old=read(dest);check(all(old[k]==v for k,v in common.items()) and
            all(sha(dest.parent/f)==h for f,h in old['files'].items()),'恢复')
        print('reused',name,sha(dest),old['stats']['coverage'],flush=True);return
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp,ZipFile(src) as z:
        counts={k:list(get(db,z,k,Path(tmp))) for k in ('sub','txt')}
        stats=build(db);stats['counts']=counts
        files=persist(db,Path(tmp),[('申报','items','line0'),('原文','txt','line0'),('证券上下文','securities','adsh,version,ddate,qtrs,dimh,dimn,coreg,context')])
        doc=dict(**common,stats=stats,files=files)
        save_new(Path(tmp)/dest.name,doc);Path(tmp).rename(dest.parent)
        check(read(dest)==doc and all(sha(dest.parent/f)==h for f,h in files.items()),'回读')
        print(name,sha(dest),stats,flush=True)
if __name__=='__main__':
    import sys
    with external_output_lock(M/'附注身份分区.lock'):
        for name in sys.argv[1:] or SAMPLES:run(name)
