"""Read-only diagnostics for frozen labels. No realized evidence on feature paths."""
import sys,json
from research_separation_trace import lookup as previous,load,check,connect,V
from research_sibling_proof import REPORT as PROOF,COMP,COMP_HASH,RAW,RAW_HASH,SIB,DIGEST,VOL,VOL_HASH
from research_sibling_vintage import REPORT as VINTAGE
PINS={VINTAGE:'e7c0f57502968e4ef41a4a1f41376fb2b63dae6e09fd3daceb9fe5ac91a25ec3',PROOF:'fedefca6577c422577c22df910953707acf32b868cb28202760b39b986ff03e4',COMP:COMP_HASH,RAW:RAW_HASH,SIB:DIGEST,VOL:VOL_HASH}
def lookup(purpose,snapshot,security_id,day,frequency):
    a=previous(purpose,snapshot,security_id,day,frequency)
    if purpose!='RETURN_LABELS':return a
    check(a['review_only'] and not a['eligible'] and not a['applied'],'正式资格')
    with connect() as db:
        for file,part,t in [(COMP,'旧输入对照','ed'),(COMP,'双开盘分层','b'),
         (PROOF,'交叉证据','audit'),(PROOF,'实际范围','i'),(VOL,'旧诊断替代','fix'),(VINTAGE,'实际端点','vr'),(VINTAGE,'两版影响','ch')]:
            load(db,file,PINS[file],part,t)
        c=db.execute("""select e.dt,e.role0,e.initial0,e.priority0,vr.change0,vr.open_changed,vr.close_changed,vr.ref_new,vr.ref_old,ch.old_key,ch.rename_day,ch.old_o,ch.o latest_open,ch.val0 split_ratio,ch.line0 split_line,e.open0,e.class0,e.vintage,
           b.share0,b.unit0,b.uid,b.event_line,b.old_line,b.new_line,b.old_unit_line,b.new_unit_line,b.sr,b.ur,
           b.op,b.so,b.ro,b.sh,b.sl,b.rawc,b.raw0,b.separated,b.same_bar,b.same_vol,b.bar_no,
           a.captured,a.share_report,a.unit_report,a.has_share,a.has_unit,i.previous_priority,
           i.review_state,f.old_volume,f.original volume_text,f.new_volume,f.false_zero,
           f.old_basis,f.new_basis,f.prior_day,f.new_day
           from ed e join b using(id,dt) left join audit a using(id,dt)
           left join i on (e.id,e.d,e.monthly,e.dt,e.role0)=(i.id,i.d,i.monthly,i.dt,i.role0)
           left join fix f on e.id=f.id and e.dt=f.dt
           left join vr on (e.id,e.d,e.monthly,e.dt)=(vr.id,vr.d,vr.monthly,vr.dt)
           left join ch on (e.id,e.dt)=(ch.id,ch.dt)
           where e.id=? and e.d=? and e.monthly=? order by e.dt""",
           [int(security_id.split(':')[1]),day,frequency=='month'])
        names=[x[0] for x in c.description]
        out=[dict(zip(names,v)) for v in c.fetchall()]
    if not out:return a
    check(a['state']!='OUTSIDE_OLD_PANEL' and len(set(r['role0'] for r in out))==len(out)
       and all(x['dt']>a['asof_day'] and (x['role0']=='ENTRY' or frequency=='month') for x in out),'时钟')
    conflict=any(r['review_state']=='E' for r in out)
    if conflict:
        a['state_before_sibling']=a['state'];a['state']='REVIEW'
    a.update(post_decision=True,retrospective_only=True,sibling_review=dict(
        endpoints=out,opening_conflict=conflict,eligible=False,receipts={str(k):v for k,v in PINS.items()}))
    return a

def test():
    def see(i,d,f='day',purpose='RETURN_LABELS'):
        r=lookup(purpose,V,'SHARADAR:'+str(i),d,f)
        check(not r['eligible'] and not r['applied'],'限制')
        return r
    def point(i,d,f='day'):
        r=see(i,d,f);check(r['post_decision'] and r['retrospective_only'],'标签')
        return r['sibling_review']['endpoints'][0]
    for i,d,f in [(644564,'2025-07-31','month'),(644725,'2025-07-31','month'),
                  (642017,'2024-09-11','day'),(644416,'2025-06-06','day')]:
        x=point(i,d,f)
        check(x['review_state']=='E' and x['separated'] and x['op']==x['ro'] and x['op']!=x['so']
            and x['old_unit_line'] and x['new_unit_line'] and x['captured'],'双价')
    x=point(632994,'2022-10-26')
    check(x['review_state']=='P' and x['sl']<=x['op']<=x['sh'],'弱对照')
    x=point(637487,'2022-03-25')
    check(x['false_zero'] and x['old_volume']==0 and x['new_volume']>0 and x['new_basis']=='REFERENCE_GAP','量')
    check('sibling_review' not in see(645202,'2025-10-30'),'未入池')
    for i,d,p,f in [(642017,'2024-09-11','ROC10','day'),(644416,'2025-06-06','NATR14','day'),
        (644725,'2025-07-31','GP_AT','month'),(644564,'2025-07-31','MOM12_1','month')]:
        check('sibling_review' not in see(i,d,f,p),'位置隔离')
    x=point(644951,'2025-09-30','month')
    check(x['change0']=='REVISED_OPEN' and x['ref_new'] and not x['ref_old'],'QUMS')
    return 12
if __name__=='__main__':
    if len(sys.argv)==1:print('verified',test())
    else:print(json.dumps(lookup(*sys.argv[1:]),default=str,ensure_ascii=False))
