"""Isolate two legacy 8-K code corrections. Preserve all other candidate and ambiguous rows."""
from pathlib import Path
import sys
import tempfile
from center import V,O,M,read,check,guard,sha,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from event_reconcile import OUT as PAIRS,views
from event_replay import OUT as AUDIT,bound,bind_year
from filing_history import fetch
from input_map import TARGET
from normalize import connect
from quality import Q

SCRIPT=Path(__file__)
OUT=WORK/'公司事件更正影响'/sha(SCRIPT)[:16]
ROOT=Q/'corrections'/'events'/sha(SCRIPT)[:16]
CASES=[('AMZN','2004-07-22','0001018724','0001193125-04-122852','d8k.htm','Amazon.com, Inc.','July 22, 2004'),
       ('ADBE','2004-06-17','0000796343','0001104659-04-017178','a7036-1ba.htm','Adobe Systems Incorporated','June 17, 2004')]

def dependencies():
    pointer=TARGET/'映射回读.json'
    mapping=read(pointer)
    f=Path(mapping['map']['path'])
    check(mapping['map']['sha256']==sha(f) and read(f)['version']==RULE and
        all(sha(f.parent/k)==h for k,h in read(f)['outputs'].items()),'downstream mapping')
    deps=read(f.parent/'组件需求.json')
    check(len(deps)==mapping['components'] and len({x['source_id'] for x in deps})==mapping['source_ids'],'definitions')
    linked=[(r['source_id'],r['component']) for r in deps if any(v.lower().startswith('events.')
            or v.lower()=='eventcodes' for v in r['candidate_fields'])]
    return dict(mapping=sha(f),receipt=sha(pointer),components=len(deps),direct=[list(v) for v in linked],
       effects=['公司事件分类','主体日事件索引','事件筛选与统计','依赖事件类别的后续输入'],
       unknown='仅查登记的显式候选输入。间接依赖与未解析字段未排除，未对任何因子数据重算或替换。')

def evidence():
    cfg,inputs=bound()
    prior=AUDIT/'逐码复核.json'
    proof=read(prior)
    check(sha(AUDIT/'规则.json')==proof['rule'] and read(AUDIT/'规则.json')==cfg
        and set(proof['parts'])==set(read(PAIRS/'双向核对.json')['parts']),'annual coverage')
    for y,h in proof['parts'].items():
        check(sha(AUDIT/(y+'.json'))==h,'annual audit')
    return inputs,dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,source=cfg['pair'],audit=sha(prior),
       inputs=dependencies(),policy=cfg['policy'],cases=[list(x) for x in CASES],authority=inputs['authority'],
       threshold='只处理单一股类候选、单一非修订申报、旧 12 唯一项目、官方正文确认业绩及仅一个供应商代码 21 的明确原件。禁止自动套用全部线索。')

def corrections(db,cfg,rule,online):
    out={}
    for ticker,day,cik,acc,doc,name,date_text in CASES:
        row=db.execute("""select o.security_id,o.eventcodes,o.filings,o.cik_size,o.support,o.window_state,o.link_state,
             s.form,s.items,s.accessionNumber,s.primaryDocument,s.acceptanceDateTime,s.member,s.ordinal
             from observed o join sec s on o.cik=s.cik and o.date=s.filingDate
             where o.ticker=? and o.date=? and o.cik=?""",[ticker,day,cik]).fetchall()
        check(len(row)==1 and row[0][1:11]==('21',1,1,'UNEXPLAINED','IN_RANGE','P','8-K','12',acc,doc),'singular filing')
        rel=str(int(cik))+'/'+acc.replace('-','')+'/'+doc
        file=O/'01_原始数据源/SEC/原始申报文件'/rel
        check(online or file.is_file(),'missing original')
        meta,body=fetch(rel)
        anchors=[name,date_text,'item 12. results of operations and financial condition','financial results']
        check(all(x.lower() in body.lower() for x in anchors) and 'item 2.' not in body.lower(),'filing text')
        item=ticker+'_'+day+'_eventcodes'
        overlay=ROOT/(item+'.json')
        out[item]=save_new(overlay,dict(id=item,rule=rule,snapshot=V,dataset='events',field='eventcodes',security_id=row[0][0],
          ticker=ticker,date=day,cik=cik,old='21',new='22',unit='Sharadar event code',filing=meta,raw_path=str(file),
          vendor_sha=cfg['inputs']['events']['sha256'],dictionary_sha=cfg['inputs']['descriptions']['sha256'],
          authority=cfg['authority'][0],accession=acc,form='8-K',reported_item='12',anchors=anchors,
          accepted_utc=row[0][11],locator=list(row[0][12:]),vendor_available_at=None,effective_release=None,
          reason='旧表单项目 12 及正文均为经营业绩，供应商字典 21 表示收购或处置，22 表示经营业绩。',
          period='2004Q2 issuer fiscal results',impact='仅此证券申报日的事件类型与依赖查询，原始金额、价格和财报不变',
          rollback='排除此版本独立更正层，按原始 ZIP 哈希读取。未经时点和主体资格验收不得作为正式输入。',
          published=False,eligible=False))
    return out

def run(online):
    guard(OUT,4<<30)
    for path in [OUT,ROOT]:
        guard(path)
        path.mkdir(parents=True,exist_ok=True)
    inputs,rule=evidence()
    digest=save_new(OUT/'范围.json',rule)
    with connect() as db:
        views(db,inputs)
        bind_year(db,'2004')
        patches=corrections(db,inputs,digest,online)
        for name in ['observed','by_day','filed']:
            files=[]
            for year in read(PAIRS/'双向核对.json')['parts']:
                d=PAIRS/year
                p=d/(name+'.parquet')
                check(sha(p)==read(d/'回读.json')['files'][p.name] and
                    sha(d/'回读.json')==read(PAIRS/'双向核对.json')['parts'][year],'pairs changed')
                files.append(str(p))
            db.read_parquet(files,hive_partitioning=False).create_view('all_'+name)
        db.execute("""create temp table impacts as
           select o.ticker,o.security_id,o.cik,o.date,o.eventcodes,o.link_state,o.filings,o.window_state,o.cik_size,
             bool_or(o.support='OUTSIDE_ARCHIVE') as archive_gap, bool_or(o.support='NO_FILING') as no_filing,
             bool_or(o.support='UNMAPPED') as unknown_code,bool_or(o.support='UNEXPLAINED') as discrepancy,
             bool_or(o.legacy12 and o.legacy2) as mixed,bool_or(o.legacy12 and not o.legacy2 and o.code='21') as legacy_issue,
             bool_or(o.legacy12 and not o.legacy2 and o.eventcodes='21' and o.filings=1 and o.amendments=0
                and o.cik_size=1 and o.link_state='P' and o.window_state='IN_RANGE') as legacy_single
             from all_observed o group by all""")
        db.execute("""create temp view effect as select i.*,
              case when i.legacy_single then s.accessionNumber end as single_accession,
              case when i.legacy_single then s.primaryDocument end as primary_document,
              case when i.discrepancy then 'E' else 'D' end code_quality, false eligible
              from impacts i left join sec s on i.legacy_single and i.cik=s.cik and i.date=s.filingDate
              and s.form='8-K' and s.items='12'""")
        stats=[list(x) for x in db.sql("""select left(date,4) y,count(*),countif(archive_gap),countif(no_filing),
            countif(unknown_code),countif(discrepancy),countif(legacy_issue),countif(legacy_single),
            count(single_accession),countif(mixed) from effect group by 1 order by 1""").fetchall()]
        check(sum(row[1] for row in stats)==inputs['inputs']['events']['rows'] and
            sum(row[8] for row in stats)==read(AUDIT/'逐码复核.json')['totals']['strict_item12'],'impact keys')
        dest=OUT/'全年份'
        if not dest.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as t:
                fp=Path(t)/'事件影响.parquet'
                db.execute('copy (select * from effect order by date,ticker) to ? (format parquet,compression zstd)',[str(fp)])
                save_new(fp.parent/'回读.json',dict(rule=digest,file=sha(fp)))
                Path(t).rename(dest)
        check(read(dest/'回读.json')==dict(rule=digest,file=sha(dest/'事件影响.parquet')),'impact cache')
        db.read_parquet(str(dest/'事件影响.parquet')).create_view('saved')
        for a,b in [('saved','effect'),('effect','saved')]:
            check(not db.sql(f'select * from {a} except all select * from {b} limit 1').fetchall(),'row integrity')
        receipt=OUT/'更正影响.json'
        print(save_new(receipt,dict(rule=digest,annual=stats,columns='year rows archive_gap no_filing unknown_code discrepancy legacy_issue legacy_single single_accession mixed'.split(),
            patches=patches,detail=sha(dest/'回读.json'),published=False)),patches,rule['inputs']['direct'])

if __name__=='__main__':
    with external_output_lock(M/'事件原件抽查.lock'):
        check(sys.argv[1:] in ([],['--fetch']),'mode')
        run('--fetch' in sys.argv)
