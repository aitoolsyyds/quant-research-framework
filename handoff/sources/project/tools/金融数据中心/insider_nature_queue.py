"""Q17. Recheck both directions by exact owner description. Partition exceptional prices for original XML."""
import sys,urllib.error
from insider_column_impact import (scope,connect,setup,population,read,sha,check,guard,M,external_output_lock,
    SUMMARY,ROOT,BASE,PK,JOIN,PLAN,RULE,V,Path,Counter,tempfile,save_new,PRIOR,VERS)
from insider_xml import RAW
from filing_history import fetch
SCRIPT=Path(__file__)
WORKDIR=ROOT/('持有方式双向复核-'+sha(SCRIPT)[:16])
BIND=WORKDIR/'核对队列.json'
QUEUE=WORKDIR/'候选.parquet'
READY=WORKDIR/'申报原件.json'
def paths_only():
 check(sha(SUMMARY)=='2b016b890dbaf1f2f0678a774f502a1b0eb4d5badbc08e8545f83025eb5c1925','历史核验')
 for yr,h in read(SUMMARY)['parts'].items():
    p=ROOT/yr/'核对.json';m=BASE/yr/'对账.json'
    check(sha(p)==h and sha(ROOT/yr/'影响.parquet')==read(p)['sha256'] and sha(m)==read(PRIOR)['years'][yr]
          and sha(BASE/yr/'links.parquet')==read(m)['links'],'旧键')
def stage():
 guard(ROOT,4<<30);paths_only();cfg=scope()
 check(all(sha(Path(k))==v for k,v in cfg['files']['insiders'].items()),'供应商')
 with connect() as db,tempfile.TemporaryDirectory(dir=ROOT) as tmp:
  setup(db);print(population(db,cfg,Path(tmp)/'markers.csv'))
  paths=[str(ROOT/y/'影响.parquet') for y in read(SUMMARY)['parts']]
  db.read_parquet(paths).create_view('issues')
  db.read_parquet(list(cfg['files']['insiders']),hive_partitioning=False).create_view('v')
  db.read_parquet([str(BASE/y/'links.parquet') for y in read(SUMMARY)['parts']]).create_view('l')
  db.execute(f"""create temp table focus as select {PK},issuer,date as day,formtype as form,
                 person_key(ownername) person,securityadcode kind,transactioncode code,abs(num(transactionshares)) qty,
                 balance_key(sharesownedfollowingtransaction) balance,directorindirect directness,
                 natureofownership vendor_nature,transactiondate vendor_day,transactionpricepershare vendor_price,
                 securitytitle vtitle,strict_hits,marked_hits,hits,vendor_hits,flags,
                 count(*) over(partition by issuer,date,formtype,person_key(ownername),securityadcode,transactioncode,
                 abs(num(transactionshares)),balance_key(sharesownedfollowingtransaction),directorindirect) observed_vendor
                 from v join issues using({PK}) join (select {PK},issuer from l) using({PK})""")
  db.execute(f"""create temp table refined as
     select *,count(*) over(partition by {PK}) anchor_hits,
     count(*) over(partition by q,branch,acc,sk) reverse_hits
     from focus join eligible_keys using({JOIN}) where vendor_nature<>'' and vendor_nature=nature""")
  db.execute("""create temp table probes as select *,case
         when price='' and vendor_price='' then 'EMPTY_PAIR'
         when price='' or vendor_price='' then 'ONE_EMPTY'
         when num(price) is null or num(vendor_price) is null then 'BAD_FORMAT'
         when num(price)=num(vendor_price) then 'EXACT' else 'PRICE_DIFF' end pricing
         from refined where anchor_hits=1 and reverse_hits=1 and marked_hits=hits and flags=0""")
 
  check(db.sql('select count(*),countif(observed_vendor<>vendor_hits) from focus').fetchall()==[(46023,0)],'供应商完整性')
  check(db.sql(f"""select count(*),count(distinct({PK})),count(distinct(q,branch,acc,sk)),
    countif(new_n<>'1' or vendor_day is distinct from trade_day) from probes""").fetchall()==[(8487,8487,8487,0)],'双向唯一及日期')
  groups=dict(db.sql('select pricing,count(*) from probes group by 1').fetchall())
  check(groups==dict(EXACT=7311,PRICE_DIFF=624,ONE_EMPTY=189,EMPTY_PAIR=363),'金额组')
  db.execute(f"""create temp table trial as select *,
     count(*) over(partition by {JOIN}) match_count,
     count(*) over(partition by {JOIN})=hits and hits=vendor_hits as complete_group,
     pricing in ('PRICE_DIFF','ONE_EMPTY') or vendor_hits=1 as inspect_xml,
     false as eligible from probes""")
  units=db.sql("""select acc,issuer,count(*) from trial where inspect_xml group by 1,2 order by 1""").fetchall()
  files={a:dict(issuer=i,rows=n,path=f'{int(i)}/{a.replace("-","")}/{a}.txt') for a,i,n in units}
  check(len(units)==len(files)==260 and sum(u[2] for u in units)==819,'原件范围')
  ncomplete=db.sql(f'select count(*),count(distinct({JOIN})) from trial where complete_group').fetchall()[0]
  if not WORKDIR.exists():
    p=Path(tmp)/'stage';p.mkdir()
    db.execute(f'copy (select * from trial order by {PK}) to ? (format parquet,compression zstd)',[str(p/QUEUE.name)])
    save_new(p/BIND.name,dict(script=sha(SCRIPT),scope=sha(SUMMARY),version=RULE,plan=sha(PLAN),snapshot=V,
       queue=sha(p/QUEUE.name),counts=groups,all_candidates=8487,complete_groups=ncomplete[1],complete_rows=ncomplete[0],
       review='仅双向唯一、非空逐字相同、原 SEC 候选完全覆盖、无已知版本风险。日期价格均为匹配后复核。六份原有供应商单行组作对照。',
       files=files,eligible=False,applied=0))
    guard(ROOT,4<<30);p.rename(WORKDIR)
  b=read(BIND)
  check(b['queue']==sha(QUEUE) and b['files']==files and b['counts']==groups and b['scope']==sha(SUMMARY),'重读')
  db.read_parquet(str(QUEUE)).create_view('recovered')
  for a,b in [('trial','recovered'),('recovered','trial')]:
    check(not db.sql(f'select * from {a} except all select * from {b} limit 1').fetchall(),'逐列')
  print(sha(BIND),len(files),ncomplete,flush=True)
def download(online):
 guard(WORKDIR,4<<30);r=read(BIND);refs={};failed={}
 check(r['queue']==sha(QUEUE) and r['script']==sha(SCRIPT) and r['scope']==sha(SUMMARY),'范围')
 for acc,x in r['files'].items():
    guard(WORKDIR,4<<30);p=RAW/x['path'];receipt=p.with_suffix('.txt.json')
    if not p.exists() and online:
        try:fetch(x['path'])
        except urllib.error.HTTPError as e:
            if e.code in (403,429):raise
            failed[acc]=str(e.code);continue
        except (TimeoutError,urllib.error.URLError) as e:
            failed[acc]=type(e).__name__;continue
    if not p.exists():
        failed[acc]='MISSING';continue
    data=read(receipt)
    check(data['url']=='https://www.sec.gov/Archives/edgar/data/'+x['path'] and sha(p)==data['sha256']
        and data['bytes']==p.stat().st_size and acc.encode() in p.read_bytes(),'申报 '+acc)
    refs[acc]=dict(file=sha(p),receipt=sha(receipt))
    if len(refs)%40==0:print(len(refs),len(failed),flush=True)
 if failed:print(failed,flush=True)
 check(len(refs)==260 and not failed,'申报缺口')
 print(save_new(READY,dict(queue=sha(BIND),refs=refs,eligible=False)),flush=True)
if __name__=='__main__':
 check(sys.argv[1:] in ([],['--fetch']),'参数')
 with external_output_lock(M/'中心.lock'):
    stage();download('--fetch' in sys.argv)
