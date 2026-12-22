"""Check the FSDS quarterly filing index against the archived raw submissions and both timestamp candidates."""
import csv
import hashlib
import tempfile
import zipfile
from pathlib import Path

from center import guard, external_output_lock, read, check, sha, M, V
from evidence import save_new
from governance import WORK, PLAN, RULE
from security_sources import RAW
from fiscal_headers import targets, GUIDE, OUT as H
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'财报季度来源复核'/sha(SCRIPT)[:16]
FIELDS='adsh cik name sic form period fy fp filed accepted prevrpt instance nciks aciks source_package'.split()
POLICY=dict(GUIDE,目标='从 SEC 财报季包双向复核申报索引，区分时点争议、共同申报及无覆盖。',范围='原库全部季包的 sub.txt，对照历史申报索引和两版争议集合。',
 输入='下载元数据、ZIP、sub.txt 原行、旧索引、时点争议键。',输出='来源行定位、反向缺失数、同号多主体、时点匹配类别。',
 判断规则='逐包主档重读，与旧索引逐行按多重集反查。只用精确主体、表单、申报号和登记日；共同主体另列。当地时间仅作原文对照。',
 业务边界='SEC 同源资料，覆盖有限。期间可能归至月末，accepted 不带时区。未验数值、独立来源、供应商时点及资格。',
 独立验收='原包 SHA、解压 CRC、明细哈希、字段及行数与历史索引交叉检查。按主体与申报号回查原件。',
 失败恢复='临时目录验证完成后一次提交，重跑重新核对实际文件。',完成条件='已存季包连续，原行与派生索引双向一致，每条争议一个处理状态。')

def archive():
    record=RAW.parent/'derived/fsds_quality.json'
    vintage=record.parent/'fsds_filing_sic_vintages.csv.gz'
    meta=read(record)
    packages={Path(i['path']).name:i for i in meta['packages']}
    timeline=sorted((RAW/'fsds').glob('*.zip'))
    sequence=[n*4+q-1 for n,q in (map(int,p.stem.split('q')) for p in timeline)]
    check(sequence==list(range(sequence[0],sequence[-1]+1)) and set(packages)=={p.name for p in timeline}
            and len(packages)==len(meta['packages']),'archive coverage')
    sources={}
    for f in timeline:
        pointer=Path(str(f)+'.meta.json')
        tag=read(pointer)
        data=packages[f.name]
        check(str(f)==data['path']==tag['path'] and tag['http_status']==200 and tag['bytes']==f.stat().st_size
            and tag['url']=='https://www.sec.gov/files/dera/data/financial-statement-data-sets/'+f.name
            and tag['sha256']==data['sha256']==sha(f),'quarter '+f.name)
        sub,=[m for m in data['members'] if m['name']=='sub.txt']
        sources[f.name]=dict(archive=tag['sha256'],metadata=sha(pointer),sub=sub)
    check(read(H/'任务.json')==targets(),'population')
    return vintage,dict(policy=POLICY,version=RULE,plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),quarters=sources,
       quality=sha(record),vintage=sha(vintage),scope=sha(H/'任务.json'),unique=meta['unique_accessions'])

def prepare(dest,cfg,vintage):
    raw=dest/'source.csv'
    with raw.open('w',encoding='utf8',newline='') as stream:
        out=csv.writer(stream)
        out.writerow(FIELDS+['line_no'])
        for name,detail in cfg['quarters'].items():
            guard(dest,1<<30)
            sub=detail['sub']
            with zipfile.ZipFile(RAW/'fsds'/name) as z:
                check(z.namelist().count('sub.txt')==1,'member')
                buf=z.read('sub.txt')
            check(hashlib.sha256(buf).hexdigest()==sub['sha256'] and len(buf)==sub['uncompressed_bytes'],'quarter content')
            lines=buf.decode('utf-8-sig').rstrip('\r\n').split('\n')
            names=lines[0].rstrip('\r').split('\t')
            check(names==sub['fields'] and len(lines)==1+sub['rows'],'fields and rows')
            inds=[names.index(field) for field in FIELDS[:-1]]
            for i,line in enumerate(lines[1:],2):
                values=line.rstrip('\r').split('\t')
                check(len(values)==len(names),'width')
                out.writerow([values[j] for j in inds]+[name,i])
    with connect() as d:
        d.execute("set timezone='UTC'")
        for relation,path in [('src',raw),('vintage',vintage)]:
            d.read_csv(str(path),header=True,all_varchar=True,sep=',').create_view(relation)
        fields=','.join(FIELDS)
        for a,b in [('src','vintage'),('vintage','src')]:
            check(not d.execute(f'select {fields} from {a} except all select {fields} from {b} limit 1').fetchall(),'vintage '+a)
        count,distinct=d.execute('select count(*),count(distinct adsh) from src').fetchone()
        check(count==distinct==cfg['unique']==sum(x['sub']['rows'] for x in cfg['quarters'].values()),'filings')
        d.execute("create temp table jobs(cik varchar,acc varchar,form varchar,filed varchar,prior varchar,latest varchar)")
        jobs=read(H/'任务.json')['jobs']
        d.executemany('insert into jobs values (?,?,?,?,?,?)',
            [(j['cik'],j['acc'],j['form_old'],j['filed_old'],j['old'],j['new']) for j in jobs])
        d.execute("""create temp table checks as
        with joined as (select j.*,s.source_package,s.line_no,s.cik as primary_cik,s.aciks,s.period,s.nciks,s.accepted,
            s.form as fsds_form,s.filed as fsds_filed,
            try_cast(s.accepted as timestamp)=timezone('America/New_York',prior::timestamptz) as matches_old,
            try_cast(s.accepted as timestamp)=timezone('America/New_York',latest::timestamptz) as matches_new
            from jobs j left join src s on j.acc=s.adsh)
        select *,case when source_package is null then 'NO_FSDS'
            when fsds_form is distinct from form or fsds_filed is distinct from replace(filed,'-','') then 'KEY_REVIEW'
            when primary_cik::bigint<>cik::bigint then
             case when list_contains(string_split(aciks,' '),cast(cik::bigint as varchar)) then 'CO_FILER' else 'ISSUER_REVIEW' end
            when matches_old and not matches_new then 'OLD_NY'
            when matches_new and not matches_old then 'NEW_NY'
            else 'TIME_REVIEW' end as category,false as eligible
        from joined""")
        rows=dict(d.execute("select category,count(*) from checks group by 1").fetchall())
        check(sum(rows.values())==len(jobs),'one diagnostic per key')
        d.sql('select * from checks order by cik,acc').write_parquet(str(dest/'时点对照.parquet'),compression='zstd')
    raw.unlink()
    save_new(dest/'回读.json',dict(manifest=sha(OUT/'版本.json'),table=sha(dest/'时点对照.parquet'),counts=rows,
        quarters=len(cfg['quarters']),filings=count,reverse_difference=0,eligible=False))

def run():
    guard(OUT,2<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    vintage,cfg=archive()
    key=save_new(OUT/'版本.json',cfg)
    final=OUT/'逐键'
    if not final.exists():
        with tempfile.TemporaryDirectory(dir=OUT) as tmp:
            dest=Path(tmp)/'逐键'
            dest.mkdir()
            prepare(dest,cfg,vintage)
            check(sha(SCRIPT)==cfg['program'] and sha(vintage)==cfg['vintage'],'input drift')
            dest.rename(final)
    record=read(final/'回读.json')
    check(record['manifest']==key and record['table']==sha(final/'时点对照.parquet'),'readback')
    print(record)

if __name__=='__main__':
    with external_output_lock(M/'财报季度来源复核.lock'):
        run()
