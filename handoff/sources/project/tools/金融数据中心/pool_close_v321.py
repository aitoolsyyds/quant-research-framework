"""Rebuild the observed universe from the third capture using the existing Nasdaq rules."""
from collections import Counter,defaultdict
from pathlib import Path
from datetime import datetime
import csv
from io import TextIOWrapper
from zipfile import ZipFile
from center import guard,sha,read,check,write,external_output_lock,M
from close_dependencies_v321 import ROOT,REPORT,VERSION,LIMIT,SRC,WINDOW,e,q
from watch_inputs_dec16 import stamp

CODE=Path(__file__).resolve()
OUT=ROOT/('初筛-'+sha(CODE)[:12]+'.json')


def run():
    guard(OUT,3<<30)
    check(sha(REPORT)=='430c8072742f5b58420cc5879109a2cebbc0d876a3bf99907398ae8aa603030e','capture')
    info=read(REPORT)
    days=list(map(str,WINDOW))
    pages=info['pages']
    check(set(pages)==set(days+['nasdaq','tickers','actions']) and info['version']==VERSION,'coverage')
    paths={}
    for asset,r in pages.items():
        p=Path(r['path'])
        meta=Path(r['receipt'])
        check(sha(p)==r['sha256'] and sha(meta)==r['receipt_sha'],'archive')
        rec=read(meta)
        check(rec['version']==VERSION and rec['sha256']==r['sha256'] and
              rec.get('fetched',rec.get('received'))==r['received'] and stamp(r['received'])<=LIMIT,'time')
        paths[asset]=p
    listing,created=e.parse_directory(paths['nasdaq'].read_bytes())
    check(created==stamp(pages['nasdaq']['created']),'directory')
    def table(asset):
        with ZipFile(paths[asset]) as z:
            name,=z.namelist()
            with z.open(name) as fp:
                records=csv.DictReader(TextIOWrapper(fp,encoding='utf-8-sig'))
                check(records.fieldnames==SRC[asset]['fields'],'columns')
                for row in records:
                    check(None not in row and None not in row.values(),'shape')
                    yield row
    vendors=[r for r in table('tickers') if r['table']=='stocks']
    union=e.evidence(listing,vendors,str(LIMIT.date()),exclude_explicit_units=True)
    events=defaultdict(set)
    for r in table('actions'):
        if days[0]<=r['date']<=str(LIMIT.date()):
            for k in ['ticker','contraticker']:
                if r[k]:events[r[k]].add(r['action'])
    marks=defaultdict(dict)
    for d in days:
        received=stamp(pages[d]['received'])
        check(q.capture_calendar()[0][datetime.fromisoformat(d).date()][1]<=stamp(pages[d]['requested'])<=received,'session')
        data=q.parse_page(paths[d].read_bytes(),d,set(),received)
        check(len(data)==pages[d]['rows']<q.PAGE_SIZE,'rows')
        for r in data:
            marks[r['ticker']][d]=all(r[k] is not None for k in ['low','high','close','volume']) and 0<r['low']<=r['close']<=r['high'] and r['volume']>0
    selected=set()
    for x in union:
        if x['decision']!='ELIGIBLE_OBSERVED':continue
        check(x['security_id'] and x['security_id'] not in selected,'identity')
        selected.add(x['security_id'])
        v=marks[x['symbol']]
        x.update(actions=sorted(events[x['symbol']]),missing=[d for d in days if d not in v],flagged=[d for d in days if v.get(d) is False])
    meta=dict(clock=str(LIMIT),signal_days=days,directory=created.isoformat(),received={k:v['received'] for k,v in pages.items()},
              decision_counts=dict(Counter(r['decision'] for r in union)),official=False,outcomes_read=False)
    proof=dict(code=sha(CODE),capture=sha(REPORT),meta=meta,rows=union)
    if not OUT.exists():write(OUT,proof)
    check(read(OUT)==proof,'readback')
    print(OUT,sha(OUT),len(union),len(selected))


if __name__=='__main__':
    with external_output_lock(M/'V3.0当期输入.lock'):run()

