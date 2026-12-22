"""Read-only diagnostic. Never expose label endpoints to feature queries."""
import sys,json
from research_separation_lookup import lookup as prior,load,check,connect,V
from research_separation_replay import REPORT as REPLAY,OUTCOMES,AX
PINS={REPLAY:'3a4a8cc7d2aaa9c51599ca01ef12c7f0a00b1782dc1f1b916dbfbcb19dc871c8',
      OUTCOMES:'314622e68fe0fb935b30fc66e31a688627fad40c27d9b13a1acf723baa50d38b',
      AX:'7c52f9819cc9819c039635806209ab6bb489b6d24443c6e4a7d0e921d0f45f3d'}
def lookup(purpose,snapshot,security_id,day,frequency):
    a=prior(purpose,snapshot,security_id,day,frequency)
    check(a['review_only'] and not a['eligible'] and not a['applied'],'只读')
    params=[int(security_id.split(':')[1]),day,frequency=='month']
    with connect() as db:
        def get(doc,name,t,orderby=''):
            load(db,doc,PINS[doc],name,t)
            c=db.execute('select * from '+t+' where id=? and d=? and monthly=? '+orderby,params)
            cols=[x[0] for x in c.description]
            return [dict(zip(cols,row)) for row in c.fetchall()]
        ax=get(AX,'资格重查','ax')
        outside=a['state']=='OUTSIDE_OLD_PANEL'
        if ax:
            check(len(ax)==1 and ax[0]['old_selected']!=outside,'原资格')
            a.update(axis_review=ax[0],axis_digest=PINS[AX],retrospective_only=True)
        if purpose!='RETURN_LABELS':return a
        out=get(OUTCOMES,'复验并集','o')
        if not out:return a
        check(len(out)==1 and out[0]['old_pool']!=outside,'原观察')
        hits=get(OUTCOMES,'日期交集','h','order by dt,origin0')
        refs=get(REPLAY,'原观察定位','p','order by dt')
        check(len(hits)==out[0]['risks'] and bool(refs)==out[0]['dual_endpoint'],'证据')
        a.update(retrospective_only=True,label_review=dict(schedule=out[0],events=hits,open_refs=refs,
            mode='CALENDAR_ONLY' if outside else 'OLD_OBSERVATION',eligible=False,
            receipts={str(k):v for k,v in PINS.items()}))
    return a
def test():
    def key(i,d,f='day',p='RETURN_LABELS'):
        return lookup(p,V,'SHARADAR:'+str(i),d,f)
    for i in (644564,644725):
        p=key(i,'2025-07-31','month')['label_review']
        check(p['schedule']['unit_endpoint'] and p['mode']=='OLD_OBSERVATION' and p['open_refs'][0]['dt']=='2025-08-04','月末')
    a=key(645202,'2025-10-30')
    check(a['label_review']['mode']=='CALENDAR_ONLY' and a['state']=='OUTSIDE_OLD_PANEL','假设')
    check(key(171049,'2015-03-06')['axis_review']['raw_state']==0,'早期')
    check(key(171049,'2015-03-26')['axis_review']['share_hint']=='QPAC','普通股')
    check(key(171049,'2017-07-12')['axis_review']['share_hint']=='XELA','交易日')
    check(not key(171049,'2015-03-26')['axis_review']['seen'],'事后')
    check('label_review' not in key(644725,'2025-07-31','month','GP_AT'),'隔离')
    check('label_review' not in key(171049,'2015-03-26','day','ROC10'),'隔离')
    check('label_review' not in key(644725,'2015-01-02'),'池外')
    return 10
if __name__=='__main__':
    if len(sys.argv)==1:print('verified',test())
    else:print(json.dumps(lookup(*sys.argv[1:]),default=str,ensure_ascii=False))
