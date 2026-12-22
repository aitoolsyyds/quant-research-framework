"""Test-only producer, ephemeral isolated data tree. No changes in Windows-MVP/Data."""
import rules,receipt as r
from copy import deepcopy

def publish(p,review,put,case=None):
    src=review['publisher']
    scope={k:review[k] for k in ('batch','line','rule','purpose','basis')}
    scope.update(observed=p['observed'],cutoff=p['cutoff'])
    def save(path,data):return put('Data/'+path,rules.canon(data))
    original=save('original',p)
    src['originals']=[original]
    rights=dict(**scope,**{'from':review['from'],'until':review['until']},rank=True,historical_picks=True,withdrawn_at=None)
    entries=[dict(membership=deepcopy(row['membership']),disposition='eligible',source_hash=original['sha256'],
                  row_hash=r.sha(rules.canon(row))) for row in p['rows']]
    sample=p['rows'][0]['membership']
    excluded=[('delisted',dict(status='delisted',until=p['cutoff'])),('transferred',dict(status='transferred',until=p['cutoff'])),
              ('other_market',dict(market='XNYS')),('other_class',dict(type='etf'))]
    for reason,change in excluded:
        entries.append(dict(membership=dict(sample,id='outside-'+reason,**change),disposition=reason,source_hash=original['sha256'],row_hash=None))
    roll=dict(**scope,boundary='limited_review',total=len(entries),eligible=len(p['rows']),excluded=len(excluded),unknown=0,entries=entries)
    if case=='empty':
        roll.update(total=len(excluded),eligible=0,entries=entries[-len(excluded):])
        src['originals']=[save('original',dict(p,rows=[],ids=[]))]
        for e in roll['entries']:e['source_hash']=src['originals'][0]['sha256']
    if case=='unknown':roll['unknown']=1
    if case=='missing':entries.pop(0)
    if case=='duplicate':entries[-1]=entries[-2]
    if case=='late':entries[-1]['membership']['available']=p['action']
    if case=='switch':entries[0]['row_hash'],entries[1]['row_hash']=entries[1]['row_hash'],entries[0]['row_hash']
    if case=='end':entries[0]['membership']['until']=p['cutoff']
    if case=='venue':entries[-2]['membership']['market']='UNKNOWN'
    if case=='future_exit':entries[-4]['membership']['until']=p['action']
    if case=='revoked':rights['withdrawn_at']=p['cutoff']
    if case=='wrong_line':rights['line']='other'
    if case=='bool':rights['rank']=1
    if case=='diagnostic':rights['historical_picks']=False
    if case=='expired':rights['until']='2020-01-01T00:00:00Z'
    if case=='owner':entries[0]['source_hash']='0'*64
    if case=='denominator':roll['eligible']-=1
    if case=='fake_exclusion':entries[-1]['membership']['type']='common'
    src['counter']=save('counter',roll)
    src['rights']=save('rights',rights)
    manifest=dict(**scope,status='historical_research',schema='historical-review/1',
                  rights=src['rights'],counter=src['counter'],originals=src['originals'],withdrawn_at=None,
                  actual_available=review['actual_available'],completed=review['completed'])
    if case=='wrong_batch':manifest['batch']='other'
    if case=='withdrawn':manifest['withdrawn_at']=p['cutoff']
    path='releases/'+p['snapshot']+'/manifest.json'
    src['manifest']=save(path,manifest)
    src['pointer']=save('current.json',dict(batch_id=p['snapshot'],sha256=src['manifest']['sha256'],
                         manifest=path,status='historical_research' if case!='pointer' else 'withdrawn'))

def exercise(p,review,put,read,stopped,good,write):
    cut=dict(p,rows=p['rows'][:-1],ids=p['ids'][:-1])
    stopped(read(packet=write(cut),owners={row['id']:r.sha(rules.canon(row)) for row in cut['rows']}))
    empty=dict(p,rows=[],ids=[])
    stopped(read(packet=write(empty),owners={}))
    for case in ('unknown','missing','duplicate','late','switch','end','venue','future_exit','revoked','wrong_line','bool',
                 'diagnostic','expired','owner','denominator','fake_exclusion','wrong_batch','withdrawn','pointer'):
        publish(p,review,put,case)
        stopped(read())
    publish(p,review,put,'empty')
    all_out=read(packet=write(empty),owners={})
    assert all_out['selection']=='historical_empty' and all_out['universe']['total']==all_out['universe']['excluded']==4
    publish(p,review,put)
    assert read()==good
    assert good['universe']['total']==26 and good['universe']['eligible']==22 and good['universe']['excluded']==4
    print(review['rule'],'21 faults, 4 exclusions, certified empty and restoration passed')
