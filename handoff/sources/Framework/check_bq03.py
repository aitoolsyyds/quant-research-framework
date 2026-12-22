"""Receipt reconciliation only. Do not parse 03 input rows or authorize any use."""
from pathlib import Path
import json
import receipt as r, read_guard,coverage02
ROOT=r.ROOT.parent/'Windows-BusinessQuant/BQ-03'
PINS={'当前回执.json':'821854357389066e925b80875b3b48eb362a1765cd7629c36050468b463a4974',
      '本轮终局核对回执.json':'5f4e9f9ee991d6580edb94af9f233ceb71d6fe1976c0a8ba7e14efe72600982c',
      'SHA256SUMS':'7d8028cdb9b856c0cbb75e573bda38a85a96d7f30c7497684d0560120f54bd00',
      '02':'48f7f4e31590a5ebefd054875a8f83f9d4a6da53d77a355aee5505d41b2b494e'}
def require(ok):
    if not ok:raise ValueError('new cross-line review required')
def verify():
    raw={name:r.raw_file(ROOT,name) if name!='02' else r.raw_file(r.ROOT,'Data/goal-progress-v2.json') for name in PINS}
    require(all(r.sha(v)==PINS[k] for k,v in raw.items()))
    current=r.parse(raw['当前回执.json'])
    require(current['终局回执SHA256']==PINS[current['终局回执']])
    end=r.parse(raw[current['终局回执']])
    data=r.parse(raw['02'])['bq03']
    require(data['version']==current['version'] and current['native_goal_status']=='blocked')
    keys=set()
    for row in raw['SHA256SUMS'].decode().splitlines():
        pin,name=row.split('  ',1)
        require(Path(name).name==name and name not in keys and not name.startswith('.'))
        coverage02.source('results/Windows-BusinessQuant/BQ-03/'+name,pin,{})
        keys.add(name)
    require(len(keys)==data['checksums']==30)
    require(end['category_count']==8 and end['unique_case_records']==13 and end['51_retested_IDs']==[])
    require(end['new_proven_mature_capabilities']==data['usage_approved']==0 and
            end['true_increment']==current['counts']['real_BQ_increment']=='未知' and data['true_increment'] is None)
    require(all(v is False for v in (current['handoff_sent'],current['integrated'],data['integrated'],
            end['dual_line_integrated'],end['handoff_sent'],end['completion_proven'])))
    read_guard.verify()
    return dict(pins=PINS,version=data['version'],receipts_verified=3,checksums=len(keys),categories=8,cases=13,
                original_retested=0,original_denominator=51,verified_new_capabilities=0,increment=None,
                signal=False,integrated=False,scope='receipts only',program=r.sha(Path(__file__).read_bytes()))
if __name__=='__main__':
    with r.shared(),read_guard.capture():
        out=json.dumps(verify(),indent=2,sort_keys=True).encode()
        p=Path('01-bq03-'+r.sha(out)[:16]+'.json')
        if not p.exists():
            with p.open('xb') as f:f.write(out)
        require(p.read_bytes()==out)
        print(p,r.sha(out))
