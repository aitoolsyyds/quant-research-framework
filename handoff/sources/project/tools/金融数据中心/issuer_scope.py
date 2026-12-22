"""Close the difference between security-based issuer coverage and the older Companyfacts-only roster."""
from pathlib import Path
import csv
from collections import Counter
import tempfile
import zipfile
from center import M,V,check,guard,read,sha,external_output_lock
from evidence import save_new
from governance import RULE,PLAN,WORK
from normalize import connect
from issuer_conflicts import ROOT,OUT as CHECKS
from issuer_evidence import OUT as ISSUERS,build,holders,POLICY
from security_sources import RAW,BRANCH

SCRIPT=Path(__file__)
OUT=WORK/'主体范围补验'/sha(SCRIPT)[:16]

def run():
    guard(OUT,4<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    csv.field_size_limit(16000000)
    arc=RAW/'companyfacts.zip'
    meta=read(arc.with_name(arc.name+'.meta.json'))
    check(sha(arc)==meta['sha256'] and arc.stat().st_size==meta['bytes'],'facts archive')
    with zipfile.ZipFile(arc) as z:
        ids={p[3:13] for p in z.namelist()}
        check(len(ids)==len(z.filelist) and {'CIK'+c+'.json' for c in ids}==set(z.namelist()),'companyfacts universe')
    with connect() as db:
        observed,base=holders(db)
        source=ISSUERS/'发行人索引.json'
        index=read(source)
        check(base==read(ISSUERS/'规则.json') and index['rule']==sha(ISSUERS/'规则.json'),'profile policy')
        first=ROOT/'独立核对.json'
        audit=read(first)
        check(audit['rule']==sha(CHECKS/'范围.json') and read(CHECKS/'范围.json')['index']==sha(source)
             and all(sha(ROOT/k)==v for k,v in audit['files'].items()),'prior audit')
        missing=sorted(ids.difference(observed))
        db.read_parquet(str(ROOT/'fresh_only.parquet'),hive_partitioning=False).create_view('extra')
        extra=dict(db.sql('select cik,count(*) from extra group by 1').fetchall())
        prior=BRANCH/'build_event_index.py'
        check('for name in facts.namelist()' in prior.read_text() and 'companyfacts.zip' in prior.read_text(),'prior seed')
        rules=dict(POLICY)
        rules.update({'范围':'合并原始 Companyfacts 全部成员和证券相关全体申报主体，按差集另查历史全档，含旧版未选中事件的主体。',
          '判断规则':'检查旧程序的证券分母假设，按相同旧筛选条件重建差集，逐个 CIK 核实是否确因原范围未包含。',
          '独立验收':'旧线索全部找回，新线索按主体分组复核在旧归档中的存在性。原先无选中事件的发行人重新读取所有相关表单。'})
        rule=save_new(OUT/'范围.json',dict(version=RULE,snapshot=V,plan=sha(PLAN),policy=rules,program=sha(SCRIPT),
            index=sha(source),audit=sha(first),legacy_script=sha(prior),legacy_archive=meta['sha256'],base=base['program']))
        parts={}
        counts=Counter()
        with zipfile.ZipFile(RAW/'submissions.zip') as z:
            for i in range(0,len(missing),400):
                chunk=missing[i:i+400]
                dest=OUT/f'{i:06d}'
                if not dest.exists():
                    guard(OUT,3<<30)
                    with tempfile.TemporaryDirectory(dir=OUT) as t:
                        build(db,z,chunk,Path(t),rule)
                        Path(t).rename(dest)
                ref=dest/'回读.json'
                results=read(ref)
                check(results['ids']==chunk and results['rule']==rule and
                   all(sha(dest/k)==h for k,h in results['files'].items()),'new group')
                parts[dest.name]=sha(ref)
                counts.update(results['counts'])
        paths=[]
        for folder,summary in [(ISSUERS,index['parts']),(OUT,parts)]:
            for k,h in summary.items():
                p=folder/k/'回读.json'
                check(sha(p)==h and all(sha(p.parent/name)==w for name,w in read(p)['files'].items()),'actual holdings')
                paths.append(p.parent)
        for t in ('profiles','filings'):
            db.read_parquet([str(p/(t+'.parquet')) for p in paths],hive_partitioning=False).create_view(t)
        all_ciks={c for c, in db.sql('select cik from profiles').fetchall()}
        check(ids|set(observed)==all_ciks and len(all_ciks)==db.sql('select count(*) from profiles').fetchall()[0][0],'coverage')
        db.read_parquet([str(OUT/k/'filings.parquet') for k in parts],hive_partitioning=False).create_view('addition')
        new_legacy=db.sql("""select count(*) from addition where form in ('8-A12B','8-A12B/A','CERTNAS') or
               (form in ('8-K','8-K/A') and regexp_matches(replace(items,' ',''),'(^|,)(3[.]01|4[.]02)(,|$)'))""").fetchall()[0][0]
        totals=Counter(index['counts'])
        totals.update(counts)
        check(db.sql('select count(*) from filings').fetchall()==[(totals['selected'],)],'event count')
        result=dict(rule=rule,parts=parts,increment=dict(counts),all_counts=dict(totals),
                 legacy_ciks=len(ids),extended=len(set(observed)-ids),added_profiles=len(missing),
                 extra_in_legacy=len(set(extra)&ids),extra_outside=len(set(extra)-ids),
                 extra_records=sum(n for c,n in extra.items() if c not in ids),unexpected_legacy=new_legacy,
                 same_scope_missing=audit['counts']['old_only'],eligible=False)
        check(sha(SCRIPT)==read(OUT/'范围.json')['program'],'same program')
        print(save_new(OUT/'合并范围.json',result),{k:v for k,v in result.items() if k not in ('rule','parts')})
if __name__=='__main__':
    with external_output_lock(M/'主体范围补验.lock'):
        run()
