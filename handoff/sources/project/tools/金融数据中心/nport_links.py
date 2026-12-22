"""Extract explicit ticker and CUSIP co-reports. No issuer identity is inferred from prices or names."""
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile
import argparse
from center import M,V,guard,check,sha,read,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from normalize import connect
from nport_sources import OUT as FILES,ROOT,index,receipt,CATALOG,GUIDE
from fund_holdings import POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'基金持仓证券标识'/sha(SCRIPT)[:16]/FILES.name
FIELDS={
 'SUBMISSION':'ACCESSION_NUMBER FILING_DATE SUB_TYPE REPORT_DATE REPORT_ENDING_PERIOD',
 'REGISTRANT':'ACCESSION_NUMBER CIK',
 'FUND_REPORTED_INFO':'ACCESSION_NUMBER SERIES_ID',
 'FUND_REPORTED_HOLDING':'ACCESSION_NUMBER HOLDING_ID ISSUER_CUSIP ASSET_CAT ISSUER_TYPE INVESTMENT_COUNTRY UNIT DERIVATIVE_CAT',
 'IDENTIFIERS':'HOLDING_ID IDENTIFIERS_ID IDENTIFIER_TICKER IDENTIFIER_ISIN'}
POLICY=dict(BASE,目标='提取申报中明确同时给出的交易代码和证券编号，区分持仓所属期、申报批次、修订和来源持仓行。',
 范围='逐批次核对 SUBMISSION、REGISTRANT、FUND_REPORTED_INFO、FUND_REPORTED_HOLDING、IDENTIFIERS 五表，其他原件仅保全。',
 输入='SEC N-PORT 名录原件、说明、所选完整 ZIP、校验值和表头。',
 输出='报告行号、标识行号、版本、原始报告和提交日期、资产类别、代码和 CUSIP 及冲突。原件数据留在外盘。',
 判断规则='仅按同包同一持仓编号连接，明细归属按申报号，报告人和被投主体分别保留。无交易代码、无对应持仓、日期异常及修订单列。',
 容差='按原始大小写、完整代码与有效校验位核对，ISIN 及其他标识不能代替缺失交易代码。',
 核验依据=CATALOG+' '+GUIDE,独立验收='重读原始 ZIP，核对每个明确代码与证券编号的关联及缺失、类别、时点。用证券主档和 13F 原件作为后续交叉对照。',
 业务边界='同一份基金持仓披露的申报方与被持有证券不同。仅构成带日期的线索，禁止把文件季度当报告日或当时市场准入证明。',
 完成条件='输入全部受检、关联字段与原件一致。部分覆盖、冲突和待核独立记录。')
def inputs(key):
    d=read(FILES/'来源.json')
    check(sha(FILES/'来源.json')=='194104fed476a6faa1de2f064792c90aa0023cae83adc131f367ef93e139f7a1'
      and index()==d['jobs'] and key in d['jobs'] and receipt(ROOT/'directory.html',CATALOG)['sha256']==d['directory']
      and receipt(ROOT/'guide.pdf',GUIDE)['sha256']==d['guide'],'NPORT 目录')
    f=ROOT/(key+'.zip')
    proof=read(FILES/(key+'.json'))
    record=receipt(f,d['jobs'][key])
    check(proof['binding']==sha(FILES/'来源.json') and proof['record']==sha(ROOT/(key+'.zip.json'))
      and proof['source']==record['sha256'],'原始包')
    return dict(plan=sha(PLAN),snapshot=V,version=RULE,program=sha(SCRIPT),record=proof['record'],file=record['sha256'],
        policy=POLICY,quarter=key,receipt=sha(FILES/(key+'.json')),eligible=False)
def project(db,z,work):
    tables={}
    q=db.execute
    for t,columns in FIELDS.items():
        member,=[n for n in z.namelist() if Path(n).name.upper()==t+'.TSV']
        dst=work/(t+'.tsv')
        with z.open(member) as f,dst.open('xb') as stream:
            first=f.readline()
            labels=first.decode('utf-8-sig').rstrip('\r\n').split('\t')
            check(set(columns.split())<=set(labels) and len(labels)==len(set(labels)),'结构 '+t)
            stream.write(first);n=0;last=b''
            while b:=f.read(1<<20):
                stream.write(b);n+=b.count(b'\n');last=b[-1:]
        n+=int(last!=b'\n')
        check(dst.stat().st_size==z.getinfo(member).file_size,'解压')
        desc=','.join("'"+c+"':'VARCHAR'" for c in labels)
        q('create temp table '+t+' as select '+','.join(columns.split())+""" from read_csv(?,header=true,delim='\\t',
          quote='"',escape='"',auto_detect=false,strict_mode=true,nullstr='__not_a_code__',columns={"""+desc+'})',[str(dst)])
        pk='HOLDING_ID' if t=='FUND_REPORTED_HOLDING' else 'IDENTIFIERS_ID' if t=='IDENTIFIERS' else 'ACCESSION_NUMBER'
        sizes=q('select count(*),count(distinct '+pk+'),countif('+pk+"='') from "+t).fetchone()
        check(sizes==(n,n,0),'主键或物理行 '+str((t,sizes,n)))
        tables[t]=dict(member=member,fields=labels,rows=n)
        dst.unlink()
    return tables
def build(db,folder,key):
    q=db.execute
    with ZipFile(ROOT/(key+'.zip')) as z:
        tables=project(db,z,folder)
    q("""create temp table reports as select accession_number,sub_type,cik,series_id,
        strftime(strptime(filing_date,'%d-%b-%Y'),'%Y-%m-%d') filed,
        strftime(strptime(report_date,'%d-%b-%Y'),'%Y-%m-%d') as report_day,
        report_ending_period
        from submission left join registrant using(accession_number)
        left join fund_reported_info using(accession_number)""")
    a=q("""select count(*),countif(cik is null),countif(series_id is null),countif(filed<report_day),
             min(filed),max(filed),min(report_day),max(report_day) from reports""").fetchone()
    b=q("""select count(*),countif(r.filed is null),countif(h.issuer_cusip=''),
             countif(regexp_full_match(h.issuer_cusip,'[A-Z0-9]{8}[0-9]'))
             from fund_reported_holding h left join reports r using(accession_number)""").fetchone()
    c=q("""select count(*),countif(h.accession_number is null),countif(identifier_ticker<>''),
             countif(regexp_full_match(identifier_ticker,'[A-Z][A-Z0-9.\\-]{0,12}')),
             countif(regexp_full_match(identifier_ticker,'[A-Z][A-Z0-9.\\-]{0,12}') and
                   regexp_full_match(h.issuer_cusip,'[A-Z0-9]{8}[0-9]'))
             from identifiers i left join fund_reported_holding h using(holding_id)""").fetchone()
    check(a[0]==tables['SUBMISSION']['rows'] and b[0]==tables['FUND_REPORTED_HOLDING']['rows']
         and c[0]==tables['IDENTIFIERS']['rows'] and b[1]==c[1]==0,'缺少外键 '+str((a,b,c)))
    p=folder/'标识.parquet'
    q("""copy (select accession_number,holding_id,identifiers_id,identifier_ticker ticker,issuer_cusip cusip,
           identifier_isin isin,asset_cat,issuer_type,investment_country,unit,derivative_cat
           from identifiers join fund_reported_holding using(holding_id)
           where identifier_ticker<>'' order by holding_id,identifiers_id)
           to ? (format parquet,compression zstd)""",[str(p)])
    q("copy (select * from reports order by accession_number) to ? (format parquet,compression zstd)",[str(folder/'申报.parquet')])
    d=q("""select count(*),count(distinct ticker),count(distinct cusip),count(distinct (ticker,cusip))
            from read_parquet(?)""",[str(p)]).fetchone()
    check(d[0]==c[2],'证券键')
    return dict(tables=tables,submission=list(a),holdings=list(b),refs=list(c),symbols=list(d))
def run(key):
    guard(OUT,7<<30)
    cfg=inputs(key)
    OUT.mkdir(exist_ok=True,parents=True)
    mark=save_new(OUT/(key+'.json'),cfg)
    final=OUT/key
    if not final.exists():
        with TemporaryDirectory(dir=OUT) as tmp,connect() as db:
            folder=Path(tmp)
            stats=build(db,folder,key)
            save_new(folder/'核验.json',dict(binding=mark,stats=stats,eligible=False,files={p.name:sha(p) for p in folder.glob('*.parquet')}))
            folder.rename(final)
    r=read(final/'核验.json')
    check(r['binding']==mark and all(sha(final/f)==h for f,h in r['files'].items()),'回读')
    print(key,sha(final/'核验.json'),{k:v for k,v in r['stats'].items() if k!='tables'},flush=True)
if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('keys',nargs='+')
    with external_output_lock(M/'基金持仓证券标识.lock'):
        for key in ap.parse_args().keys:run(key)
