"""Read-only old research eligibility evidence. The feature and label paths remain separate."""
import sys,json
from research_pair_lookup import lookup as previous,load,connect,check,V
from research_separation_audit import REPORT as AUDIT,POST,W,FIL,EV
PINS={AUDIT:'a69f02a80edd6b5bdc5c1c3e68446e650722c76462aa3922248286931922ae84',
      POST:'8bd1850a3292122dbe7eede9e7cd54f2bdf1309265c380c9ffac251f1fb4f0f6',
      W:'7d22f6a7748f42b84ef8028eda6afc3e34ae5cdc34e2e571e09731f1150b5d24',
      EV:'f17dec79f0b26965639285173b9cdf1cdfe835ea18a0e29d4c5ea113cae7befd',
      FIL:'e6945400d48df08c34d364d574160b4f6e3b5bdaa307ce8fe4ac5f39f2f2a4d3'}
def lookup(purpose,snapshot,security_id,day,frequency):
    result=previous(purpose,snapshot,security_id,day,frequency)
    if purpose not in ('ROC10','MOM12_1','NATR14'):return result
    check(not result['eligible'] and not result['applied'] and not result['post_decision'],'旧键')
    key=[int(security_id.split(':')[1]),day,purpose]
    with connect() as db:
        docs=[(EV,'用途全键','x'),(AUDIT,'有值状态','v'),(POST,'用途影响','a'),(AUDIT,'位置反查','p'),
              (AUDIT,'独立行情重查','r'),(FIL,'双时间','c'),(FIL,'分拆原文','f'),(W,'端点','refs')]
        for file,name,t in docs:load(db,file,PINS[file],name,t)
        def rows(sql,k=key):
            q=db.execute(sql,k)
            return [dict(zip([c[0] for c in q.description],r)) for r in q.fetchall()]
        risk=rows("""select x.event_line,x.valued,v.input_state,v.reason0,v.pre_count,x.known0
           from x left join v using(id,d,purpose) where x.id=? and x.d=? and x.purpose=?""")
        post=rows('select * from a where id=? and d=? and purpose=?')
        check(len(risk)<=1 and len(post)<=1,'重复')
        if not (risk or post):return result
        check(result['state']!='OUTSIDE_OLD_PANEL' and len({r['valued'] for r in risk+post})==1,'旧观察')
        priced=(risk+post)[0]['valued']
        post_rows=rows("""select p.dt,p.pos,r.share0,r.unit0,r.raw0,r.share_close,r.unit_close,r.ohlc_unit,r.both_versions
           from p join r using(id,dt,pos) where p.id=? and p.d=? and p.purpose=? order by p.dt""")
        check(len(post_rows)==(post[0]['points0'] if post else 0) and all(r['dt']<=day for r in post_rows),'报价依据')
        state=risk[0]['input_state'] if risk else None
        check(not risk or bool(state)==priced,'用途状态')
        if state=='F':
            lines=rows("""select a.dt,a.pos,a.slot0,c.historical,c.stated,c.confirmed_at,f.rel,f.position0
              from refs a join c using(id,event_line) join f using(id) where a.id=? and a.d=? and a.purpose=?
              and a.dt<c.stated and f.evidence0='CONFIRMED' order by a.dt""")
            check(len(lines)==risk[0]['pre_count']>0,'前置报价')
        else:lines=[]
        if purpose=='NATR14' and state:
            check(state==result['class_state'],'递推原状态')
        result.update(state_before_separation=result['state'],state='REVIEW',retrospective_only=True,
          separation=dict(input_state=state or ('P' if priced else 'NO_VALUE'),valued=priced,prior_hits=risk,
          before_share=lines,post_switch=post_rows,post_impact=post,
          receipts={str(f):d for f,d in PINS.items()},eligible=False))
    return result
def test():
    def get(i,d,p='ROC10',f='day'):
        a=lookup(p,V,'SHARADAR:'+str(i),d,f)
        check(not a['eligible'] and not a['applied'],'只读')
        return a
    for i,d,p,f,g in [(645202,'2025-10-31','ROC10','day','F'),(645202,'2025-11-14','ROC10','day','P'),
       (119272,'2019-05-31','MOM12_1','month','F'),(119272,'2019-06-28','MOM12_1','month','P'),
       (124266,'2018-02-05','NATR14','day','E'),(121391,'2018-09-14','NATR14','day','P'),
       (644427,'2025-07-03','ROC10','day','E'),(644725,'2025-08-29','MOM12_1','month','NO_VALUE')]:
        r=get(i,d,p,f)['separation']
        check(r['input_state']==g and bool(r['before_share'])==(g=='F') and r['valued']==(g!='NO_VALUE'),'状态')
    z=get(645202,'2025-11-17')['separation']
    check(not z['prior_hits'] and not z['post_impact'][0]['known0'] and z['post_switch'][0]['dt']=='2025-11-03','新键')
    check('separation' not in get(644725,'2025-07-31','RETURN_LABELS','month'),'隔离')
    check('separation' not in get(644725,'2015-01-02'),'时间外')
    check('separation' not in get(644725,'2025-07-31','GP_AT','month'),'财报')
    for args in [('ROC10','invalid','SHARADAR:645202','2025-11-17','day'),('ROC10',V,'SHARADAR:645202','2025-11-17','month')]:
        try:lookup(*args)
        except ValueError:continue
        raise ValueError('参数')
    return 14
if __name__=='__main__':
    if len(sys.argv)==1:print('verified',test())
    else:print(json.dumps(lookup(*sys.argv[1:]),default=str,ensure_ascii=False))
