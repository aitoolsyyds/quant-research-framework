"""Bounded behavior and provenance checks; no experiment/strategy evaluation."""
import csv,gzip,hashlib,json
from pathlib import Path
from route_input import route
ROOT=Path(__file__).resolve().parent

def main():
    cases=[
      ('Enact preIPO excluded',('ACT','2020-10-30','ENACT:1823529:common'),'EXCLUDE'),
      ('Enact firstdate conditional',('ACT','2021-09-16','ENACT:1823529:common'),'CONDITIONAL_ENGINEERING_INPUT_NOT_FORMAL_FACTOR_TEST'),
      ('weekend not filled',('ACT','2021-09-18','ENACT:1823529:common'),'WAIT_NO_PRICE_ROW'),
      ('GOOG cannot use ClassA key',('GOOG','2015-10-05','ALPHABET:1652044:02079K305'),'WAIT'),
      ('GOOG boundary cannot be successor',('GOOG','2015-10-02','ALPHABET:1652044:02079K107'),'WAIT_BOUNDARY_ISSUER_EPISODE'),
      ('GOOGL boundary cannot be predecessor',('GOOGL','2015-10-02','GOOGLE:1288776:ClassA'),'WAIT_BOUNDARY_ISSUER_EPISODE'),
      ('GOOG postevent corresponding ClassC',('GOOG','2015-10-05','ALPHABET:1652044:02079K107'),'CONDITIONAL_ENGINEERING_INPUT_NOT_FORMAL_FACTOR_TEST'),
      ('Adicet not unrelated ACET',('ACET','2018-02-01','ADICET:1720580:007002108'),'EXCLUDE_FROM_POSTMERGER_CLASS'),
    ]
    results=[]
    for name,args,want in cases:
        got=route(*args);assert got['state']==want,(name,got)
        results.append(dict(check=name,result=got,expected=want,pass_check=True))
    registry=json.loads((ROOT/'derived/source_registry.json').read_text())
    for s in registry:
        p=Path(s['path']);assert p.stat().st_size==s['bytes'];assert hashlib.sha256(p.read_bytes()).hexdigest()==s['sha256']
    with (ROOT/'derived/all_4315_identity_price_coverage.csv').open() as f:coverage=list(csv.DictReader(f))
    assert len(coverage)==len({r['ticker_request'] for r in coverage})==4315
    assert sum(int(r['series_count']) for r in coverage)==12945
    with gzip.open(ROOT/'derived/close_date_routes.csv.gz','rt') as f:rows=list(csv.DictReader(f))
    summary=json.loads((ROOT/'derived/quality_summary.json').read_text())
    assert len(rows)==sum(summary['close_date_route_counts'].values())==27458
    boundary=[r for r in rows if r['ticker'] in ['GOOG','GOOGL'] and r['date']=='2015-10-02']
    assert len(boundary)==6
    assert all(not r['class_episode_key'] and r['lineage_bridge_key'] and r['routing_state']=='WAIT_BOUNDARY_ISSUER_EPISODE' for r in boundary)
    results.append(dict(check='source hashes,all-code uniqueness,route rows and unknown boundary episodes',
                        source_count=len(registry),route_rows=len(rows),pass_check=True))
    (ROOT/'evidence/local_verification.json').write_text(json.dumps(results,ensure_ascii=False,indent=2)+'\n')
    print('PASS',len(results),'checks;',len(registry),'source bindings;',len(rows),'mode-date routes')

if __name__=='__main__':main()
