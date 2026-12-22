"""Lossless SEC source references for insider filing and transaction reconciliation."""
import os
import tempfile
from pathlib import Path
import zipfile

from center import M, V, check, external_output_lock, guard, read, sha
from evidence import save_new
from governance import PLAN, RULE, WORK
from insider_sources import PAGE, ROOT, TABLES, links, proof
from normalize import connect

RULES = {
    '目标':'按季度标识申报、报告人、交易和持仓，保留原表与申报号。',
    '范围':'SEC 已公布季度目录全部 Form 3/4/5 及修订，所有发行人。',
    '业务边界':'提取结构化原始线索，申报人和证券身份另核，季度结束后的披露不得由此推断缺报。',
    '输入':'冻结 SEC 目录、官方字段说明、各 ZIP 哈希和表头，六表全部行。脚注及签名保留在 ZIP。',
    '输出':'季度、申报、报告人和原交易表索引，行数、非唯一键、孤立键及日期范围。',
    '判断规则':'按制表符和标准双引号转义解析，保留原始包，逐包核对原件物理行数与索引，保留空值与修订标识。',
    '核验依据':'SEC 官方季度下载、主键定义、表内表头及原始物理行。',
    '容差':'字节和行数零误差，不允许隐式舍入或替换乱码。',
    '异常分类':'字段不兼容停该包，非唯一键与孤立键分别待核，未发布季度缺证。',
    '修复方法':'保留原件，修复读取或映射后按新绑定重建。',
    '修复边界':'不覆盖源记录，不把 SEC 季度提取件与申报 XML 作为不同独立来源。',
    '关联影响':'Q03、Q14、Q17、Q22，索引可供核对，不触发使用资格。',
    '独立验收':'先验压缩包、CRC 和物理行，再对账 SQL 解析和 Parquet 回读。异常另用原始行复查。',
    '失败恢复':'仅复用输入输出哈希及程序绑定完全一致的季度，保留未覆盖项。',
    '完成条件':'全部已公布包均有绑定、原行计数、解码、索引回读。此步骤不授予数据质量通过。',
    '持续维护':'新增季度或更新源件另建版本，重查旧期晚报和更正。'}

BASE = WORK/'内部人申报索引'
PROGRAM = Path(__file__)
INDEX = BASE/sha(PROGRAM)[:16]
LAYOUT = {
    'SUBMISSION':'FILING_DATE PERIOD_OF_REPORT DATE_OF_ORIG_SUB DOCUMENT_TYPE ISSUERCIK ISSUERTRADINGSYMBOL',
    'REPORTINGOWNER':'RPTOWNERCIK RPTOWNERNAME',
}
for category in ('NONDERIV','DERIV'):
    for kind in ('TRANS','HOLDING'):
        key = category+'_'+kind
        LAYOUT[key] = key+'_SK SECURITY_TITLE TRANS_FORM_TYPE SHRS_OWND_FOLWNG_TRANS DIRECT_INDIRECT_OWNERSHIP'
        if kind == 'TRANS':
            LAYOUT[key] += (' TRANS_DATE TRANS_CODE TRANS_SHARES TRANS_PRICEPERSHARE TRANS_ACQUIRED_DISP_CD'
                            ' TRANS_DATE_FN TRANS_SHARES_FN TRANS_PRICEPERSHARE_FN')

def binding():
    page = proof(ROOT/'directory.html', PAGE)
    urls = links()
    check(read(ROOT/'quarterly.json') == dict(directory=page['sha256'],urls=urls), 'quarter drift')
    guide = proof(ROOT/'readme.pdf', 'https://www.sec.gov/files/insider_transactions_readme.pdf')
    return dict(version=RULE,snapshot=V,plan=sha(PLAN),rule=RULES,program=sha(PROGRAM),
                page=page['sha256'], guide=guide['sha256'], quarters=urls, fields=LAYOUT)

def project(db, directory, archive, name, header):
    member, = [m for m in archive.namelist() if m.lower().endswith('.tsv') and Path(m).stem.upper()==name]
    columns = ['ACCESSION_NUMBER', *LAYOUT[name].split()]
    check(set(columns)<=set(header),name+' new fields '+str(set(columns)-set(header)))
    tmp = directory/(name+'.tsv')
    lines = 0
    with archive.open(member) as f, tmp.open('xb') as out:
        last = b''
        while buf := f.read(1<<20):
            lines += buf.count(b'\n')
            last = buf[-1:]
            out.write(buf)
    n = lines + (last!=b'\n') - 1
    db.execute("""create or replace temp view data as select * from read_csv(
        '""" + str(tmp).replace("'","''") + """',delim='\\t',auto_detect=false,header=true,quote='"',
        escape='"',strict_mode=true,nullstr='__FC_NO_NULL_7231__',columns={""" +
        ','.join("'"+col+"':'VARCHAR'" for col in header)+"})")
    path = directory/(name+'.parquet')
    db.execute('copy (select '+','.join(columns)+' from data) to ? (format parquet, compression zstd)',[str(path)])
    db.read_parquet(str(path)).create_view('projected',replace=True)
    key = ','.join(columns[:1 if name=='SUBMISSION' else 2])
    empty = ' or '.join(c+"='' or "+c+" is null" for c in key.split(','))
    total,unique,blanks = db.sql(f'select count(*),count(distinct ({key})),countif({empty}) from projected').fetchall()[0]
    check(n==total and total>0,'SEC physical rows '+name)
    stats=dict(member=member,rows=n,duplicate_excess=n-unique,missing_key=blanks,sha256=sha(path))
    if name=='SUBMISSION':
        dates=db.sql("""select min(d)::varchar,max(d)::varchar,countif(d is null) from (
           select try_strptime(FILING_DATE,'%d-%b-%Y')::date d from projected)""").fetchall()[0]
        stats.update(first=dates[0],last=dates[1],unknown=dates[2])
        db.execute('create or replace temp table submissions as select ACCESSION_NUMBER from projected')
    else:
        stats['orphans']=db.sql('select count(*) from projected anti join submissions using(ACCESSION_NUMBER)').fetchall()[0][0]
    tmp.unlink()
    return stats

def read_index(q, policy, source):
    folder = INDEX/q
    item = read(folder/'manifest.json')
    check(item['policy']==policy and item['quarter']==q and item['archive']==source
          and set(item['tables'])==set(LAYOUT), 'quarterly binding '+q)
    check(all(sha(folder/(k+'.parquet'))==v['sha256'] for k,v in item['tables'].items()),'SEC files '+q)
    return item

def run():
    guard(BASE, 6<<30)
    INDEX.mkdir(parents=True, exist_ok=True)
    cfg=binding()
    policy=save_new(INDEX/'规则与范围.json',cfg)
    items={}
    pending=[]
    with connect() as db:
        for q,url in sorted(cfg['quarters'].items(),reverse=True):
            path=ROOT/(q+'.zip')
            if not path.exists():
                pending.append(q)
                continue
            source=proof(path,url)
            final=INDEX/q
            if not final.exists():
                guard(final,2<<30)
                with tempfile.TemporaryDirectory(dir=INDEX) as tmp, zipfile.ZipFile(path) as z:
                    directory=Path(tmp)
                    check(set(source['headers'])==TABLES,'SEC member set')
                    records={k:project(db,directory,z,k,source['headers'][k]) for k in LAYOUT}
                    save_new(directory/'manifest.json',dict(quarter=q,policy=policy,archive=source['sha256'],tables=records))
                    check(sha(PROGRAM)==cfg['program'] and sha(path)==source['sha256'],'concurrent change')
                    os.rename(directory,final)
                print(q,records['SUBMISSION']['rows'],flush=True)
            items[q]=read_index(q,policy,source['sha256'])['tables']
    print('indexed',len(items),'outstanding',len(pending),flush=True)
    if not pending:
        counts={k:sum(v[k]['rows'] for v in items.values()) for k in LAYOUT}
        save_new(INDEX/'索引对账.json',dict(policy=policy,counts=counts,
            quarters={q:sha(INDEX/q/'manifest.json') for q in items}))
        print(counts)

if __name__ == '__main__':
    with external_output_lock(M/'内部人季度索引.lock'):
        run()
