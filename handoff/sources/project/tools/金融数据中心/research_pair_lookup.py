"""Review only. Keep feature-side queries independent of realized entry/exit evidence."""
import sys,json
from research_class_lookup import lookup as previous
from research_pair_impact import REPORT as IMP,guard,check,sha,read,PLAN,V,RULE,VERSION,connect
from research_pair_cnms import REPORT as CNMS
from research_pair_fields import REPORT as BOTH
PINS={IMP:'703e93894374cf561705594ddb8b43565358e6fcfc85a31c82901ae4a30aaef1',
      CNMS:'a2733e8817dfef6bd34f6d7fbe6169629c57284f1d1925f486821bb82b4fa625',
      BOTH:'d31d6adec68b2db8f856c2a2f032766583b429ac06597924f0ffa24d08085225'}
def load(db,doc,h,part,table):
    guard(doc);s=read(doc);p=doc.parent/(part+'.parquet')
    check(sha(doc)==h and s['manual']==VERSION and s['version']==RULE and s['plan']==sha(PLAN)
        and s['snapshot']==V and not s['eligible'] and s['applied']==0 and sha(p)==s['files'][p.name],'回执')
    db.read_parquet(str(p)).create_view(table)
def lookup(purpose,snapshot,security_id,day,frequency):
    result=previous(purpose,snapshot,security_id,day,frequency)
    check(not result['eligible'] and not result['applied'],'正式入口不可用')
    with connect() as db:
        key=[int(security_id.split(':')[1]),day]
        if purpose=='RETURN_LABELS':
            from research_pair_labels import REPORT
            h='e89eea4cbc6407c301f76d1c1ae3838c497507a2c74e0d51a49835278b0ef8ad'
            load(db,REPORT,h,'逐日标签位置','loc')
            sql="""select dt,slot,priority,side0,raw_line,source_line,open_match,close_match,
                   previous_open,old_risk,entry,exit_day from loc where id=? and d=? and monthly=? order by dt"""
            key.append(frequency=='month')
        else:
            REPORT=IMP
            load(db,IMP,PINS[IMP],'四项用途位置','loc')
            load(db,CNMS,PINS[CNMS],'报送对照','reported')
            load(db,BOTH,PINS[BOTH],'两侧价格','paired')
            sql="""select l.dt,l.pool,l.quote_role,l.raw_line,l.state0,l.numeric_old,l.side0,
                l.before_candidate,l.old_pool,l.prior_scope,r.sym,r.peer_sym,r.own_line,r.other_line,
                r.reported_own,r.reported_other,r.volume_like_other,b.source_line,b.sl,b.kl,b.open_match,b.close_match
                from loc l join reported r using(id,dt) join paired b using(id,dt)
                where l.id=? and l.d=? and l.purpose=? order by l.dt"""
            key.append(purpose)
        rows=db.execute(sql,key)
        positions=[dict(zip([c[0] for c in rows.description],r)) for r in rows.fetchall()]
        if purpose!='RETURN_LABELS':
            check(all(r['dt']<=result['asof_day'] and (not r['quote_role'] or r['dt']<=day) for r in positions),'时钟')
            check(len(positions)==db.execute('select count(*) from loc where id=? and d=? and purpose=?',key).fetchall()[0][0],'证据缺失')
        else:
            check(all(r['entry']>result['asof_day'] and (frequency=='month')==(r['exit_day'] is not None)
              for r in positions),'标签时钟')
        check(len({r['dt'] for r in positions})==len(positions),'日期重复')
        priority=any(p.get('priority',True) for p in positions)
        if priority:check(result['state']!='OUTSIDE_OLD_PANEL','不在历史观察内')
        result.update(pair_evidence=str(REPORT),pair_positions=positions,pair_priority=priority,
            state_before_pair=result['state'],post_decision=purpose=='RETURN_LABELS',
            scope='LABEL_REVIEW' if purpose=='RETURN_LABELS' else 'INPUT_REVIEW')
        if priority:result['state']='REVIEW'
    return result
def test():
    def probe(i,d,p='ROC10',f='day'):
        r=lookup(p,V,'SHARADAR:'+str(i),d,f)
        check(not r['eligible'] and not r['applied'] and r['post_decision']==(p=='RETURN_LABELS'),'只读')
        return r
    for d,role,pool in [('2025-07-30',None,True),('2025-07-31','CLOSE',False),('2025-08-14','LAG',False)]:
        r=probe(644725,d)
        check(r['pair_priority'] and r['state']=='REVIEW' and len(r['pair_positions'])==(2 if d=='2025-07-31' else 1),'命中')
        if d=='2025-07-31':check(r['pair_positions'][1]['dt']=='2025-08-01' and r['pair_positions'][1]['pool'],'次日单独判定')
        a,=[e for e in r['pair_positions'] if e['dt']=='2025-07-31']
        check(a['pool']==pool and a['quote_role']==role and a['reported_own'] and a['reported_other']
              and a['volume_like_other'] and 'entry' not in a,'归属')
    check(probe(644725,'2025-07-31','GP_AT','month')['pair_positions'][0]['state0']=='HELD','财报')
    check(probe(632412,'2020-11-04','NATR14')['pair_positions'][0]['state0']=='MISSING_SEED','种子')
    check(probe(634296,'2022-11-03')['pair_positions'][0]['side0']=='UNIT','对手')
    r=probe(632994,'2022-07-26','RETURN_LABELS')
    check(any(v['slot']=='ENTRY' and v['open_match']=='OWN' and v['close_match']=='PEER'
       and not v['priority'] and v['exit_day'] is None for v in r['pair_positions']),'收盘不替代开盘')
    check(probe(644725,'2025-07-31','RETURN_LABELS','month')['pair_priority'],'月末')
    check(probe(644971,'2025-10-01','RETURN_LABELS')['pair_priority'],'日频')
    check(not probe(644725,'2015-01-02')['pair_positions'],'范围外')
    for args in [('ROC10','bad','SHARADAR:644725','2025-07-31','day'),('GP_AT',V,'SHARADAR:644725','2025-07-31','day')]:
        try:lookup(*args)
        except ValueError:continue
        raise ValueError('参数')
    return 12
if __name__=='__main__':
    if len(sys.argv)==1:print('verified',test())
    else:print(json.dumps(lookup(*sys.argv[1:]),default=str,ensure_ascii=False))
