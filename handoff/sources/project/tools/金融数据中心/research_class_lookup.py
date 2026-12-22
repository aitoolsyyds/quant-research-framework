"""Read-only historical review. Always evaluate both the original scope and the incremental evidence."""
import json,sys
from research_unit_lookup import lookup as basic
from research_class_overlay import UP,REPORT,REVERSE,AUDIT,REVIEW,guard,read,sha,check,V,PLAN,VERSION,RULE,connect
DIGEST='f3b28eb8fc45a109b56cb315f00e4b29aff9e510980ce8e860de3f9017964a52'
def lookup(purpose,snapshot,security_id,day,frequency):
    result=basic(purpose,snapshot,security_id,day,frequency)
    if purpose not in ('ROC10','MOM12_1'):return result
    guard(REPORT)
    check(sha(REPORT)==DIGEST,'增补索引')
    result.update(scope='PRODUCT_AND_DUAL_REVIEW',previous_state=result['state'],supplement=str(REPORT),detail=None)
    with connect() as db:
        for doc,name,t in [(REPORT,'观察风险并集','risk'),(REVERSE,'影响反查','rev'),(REPORT,'分离后旧行','actual')]:
            v=read(doc);p=doc.parent/(name+'.parquet')
            check(sha(doc)==UP.get(doc,DIGEST) and not v['eligible'] and not v['applied'] and v['snapshot']==V
                and v['version']==RULE and v['manual']==VERSION and v['plan']==sha(PLAN)
                and sha(p)==v['files'][p.name],'上游')
            db.read_parquet(str(p)).create_view(t)
        def rows(t):
            r=db.execute('select * from '+t+' where id=? and d=? and purpose=? order by all',
                 [int(security_id.split(':')[1]),day,purpose])
            return [dict(zip([x[0] for x in r.description],row)) for row in r.fetchall()]
        risk=rows('risk');rev=rows('rev');actual=rows('actual')
        check(len(risk)<=1 and all(not r['eligible'] and r['cutoff_utc']==result.get('cutoff_utc') for r in risk+rev+actual),'观察键')
        if risk or rev:
            result.update(state='REVIEW',detail=risk[0] if risk else None,positions=rev,old_rows=actual,
                evidence_paths=[str(p) for p in (REVERSE,AUDIT,REVIEW)])
        check(not result['eligible'] and not result['applied'],'无正式放行')
    return result
def test():
    def get(i,d,lane='ROC10'):
        return lookup(lane,V,'SHARADAR:'+str(i),d,'day' if lane=='ROC10' else 'month')
    for d in ('2025-10-02','2025-10-16'):
        r=get(645000,d);check(r['detail']['source_index']==38444241 and r['detail']['candidate']=='E','HVMC')
    for d in ('2025-10-14','2025-10-15','2025-10-17'):
        r=get(644951,d);check(r['state']=='REVIEW' and r['previous_state']=='NO_CLASS_TRIGGER'
            and len(r['old_rows'])==1 and r['detail']['candidate']=='E','补充')
    r=get(644951,'2025-10-31','MOM12_1')
    check(r['detail'] is None and r['positions'] and not r['old_rows'],'缺口不转成有值')
    check(get(108380,'2022-01-31','MOM12_1')['detail']['candidate']=='P','缺证')
    check(get(645000,'2015-01-02')['state']=='OUTSIDE_OLD_PANEL','范围')
    for a in [('ROC10','wrong','SHARADAR:645000','2025-10-02','day'),('ROC10',V,'SHARADAR:645000','2025-10-02','month')]:
        try:lookup(*a)
        except ValueError:continue
        raise ValueError('应当拒绝')
    return 10
if __name__=='__main__':
    if len(sys.argv)==1:print('checked',test())
    else:print(json.dumps(lookup(*sys.argv[1:]),default=str,ensure_ascii=False))
