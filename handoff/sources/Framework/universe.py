"""01 adapter for a reviewed historical release. No current path or default approval."""
from collections import Counter
from pathlib import PurePosixPath
import rules,receipt as r

def require(ok):
    if not ok:raise ValueError('独立资格范围、用途或归属未核')

def classify(member,cut,available,batch):
    require(set(member)==set('id ticker market type start until status public received available snapshot source'.split()))
    require(all(type(v) is str and v.strip()==v and v for v in member.values()))
    require(member['snapshot']==batch)
    start,end=[rules.when(member[k]) for k in ('start','until')]
    public,received,ready=[rules.when(member[k]) for k in ('public','received','available')]
    require(start<end and public<=received<=ready<=available<=cut)
    require(member['status'] in ('active','delisted','transferred'))
    if member['status']!='active':
        require(end<=cut)
        return member['status']
    require(start<=cut<end)
    if member['market'] in ('XNYS','XASE'):return 'other_market'
    require(member['market']=='XNAS')
    if member['type'] in ('etf','preferred','warrant','adr','fund','unit'):return 'other_class'
    require(member['type']=='common')
    return 'eligible'

def verify(review,packet,docs,now):
    refs=review['publisher']
    ptr,manifest,authority,roll=[r.parse(docs[refs[k]['path']]) for k in ('pointer','manifest','rights','counter')]
    batch=review['batch']
    scope={k:review[k] for k in ('batch','line','rule','purpose','basis')}
    scope.update(observed=packet['observed'],cutoff=packet['cutoff'])
    require(ptr==dict(batch_id=batch,manifest='releases/'+batch+'/manifest.json',
                       sha256=refs['manifest']['sha256'],status='historical_research'))
    entry=PurePosixPath(refs['pointer']['path'])
    require(entry.name=='current.json' and str(entry.parent/ptr['manifest'])==refs['manifest']['path'])
    require(manifest==dict(**scope,status=ptr['status'],schema='historical-review/1',
                           rights=refs['rights'],counter=refs['counter'],originals=refs['originals'],
                           withdrawn_at=None,actual_available=review['actual_available'],completed=review['completed']))
    require(set(authority)==set(scope)|{'from','until','rank','historical_picks','withdrawn_at'})
    require(all(authority[k]==v for k,v in scope.items()))
    require(authority['rank'] is authority['historical_picks'] is True and authority['withdrawn_at'] is None)
    require(rules.when(authority['from'])<=rules.when(review['from'])<=now<rules.when(review['until'])<=rules.when(authority['until']))
    require(set(roll)==set(scope)|{'boundary','total','entries','eligible','excluded','unknown'})
    require(all(roll[k]==v for k,v in scope.items()))
    require(roll['boundary'] in ('full_xnas','limited_review') and type(roll['entries']) is list)
    require(all(type(roll[k]) is int and roll[k]>=0 for k in ('total','eligible','excluded','unknown')))
    require(roll['total']==len(roll['entries'])==roll['eligible']+roll['excluded'] and roll['unknown']==0)
    cut,available=rules.when(packet['cutoff']),rules.when(review['actual_available'])
    originals={item['sha256'] for item in refs['originals']}
    seen=set()
    reasons=Counter()
    qualified={}
    for entry in roll['entries']:
        require(set(entry)=={'membership','source_hash','row_hash','disposition'} and entry['source_hash'] in originals)
        m=entry['membership']
        disposition=classify(m,cut,available,batch)
        require(disposition==entry['disposition'] and m['id'] not in seen)
        seen.add(m['id'])
        if disposition=='eligible':
            qualified[m['id']]=entry
        else:
            require(entry['row_hash'] is None)
            reasons[disposition]+=1
    require(len(qualified)==roll['eligible'] and sum(reasons.values())==roll['excluded'])
    require(set(qualified)==set(packet['ids'])==set(review['owners']) and len(packet['ids'])==len(packet['rows'])==len(qualified))
    for row in packet['rows']:
        sid=row['id']
        require(qualified[sid]['membership']==row['membership'] and
                qualified[sid]['row_hash']==review['owners'][sid]==r.sha(rules.canon(row)))
    return dict(boundary=roll['boundary'],total=len(seen),eligible=len(qualified),excluded=sum(reasons.values()),
                unknown=0,reasons=dict(reasons),counter=refs['counter']['sha256'])
