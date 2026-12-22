"""Read-only class audit by historical observation. No forecast, training, permission or implicit release."""
import json,re,sys
from datetime import date
from pathlib import Path
from center import V,guard,read,sha,check
from governance import PLAN,RULE
from normalize import connect
from research_panel import RESULT,VERSION
from research_unit_usage import REPORT as USAGE,WINDOW,CHECKED
PINS={USAGE:'ed1dddb3ee2449d769294d031b5070b4a278691e2c2883c5a2b96295012f0209',
      WINDOW:'d52a9e9d4d11d3440e1f260e34f12edf59117fbd7b05ffa67199295e496d7aed',
      CHECKED:'f80e75184ac7d6d924ec05993f20bf1e96266106ec2fca71b49e683ae246c893'}
FREQ={'GP_AT':'month','MOM12_1':'month','NATR14':'day','ROC10':'day'}
def data(db,purpose,year):
    guard(WINDOW)
    tables=[]
    if purpose=='RETURN_LABELS':
        tables.append((CHECKED,'收益观察股类风险','h'))
    else:
        tables.extend([(WINDOW,'用途影响','i'),(WINDOW,'窗口反查','r'),(WINDOW,'证据区间','s')])
        if purpose=='NATR14':
            tables.extend([(USAGE,'递推股类限制','u'),(USAGE,'历史分桶原行','b')])
    for file,name,view in tables:
        check(sha(file)==PINS[file],'回执漂移')
        v=read(file);p=file.parent/(name+'.parquet')
        check(v['plan']==sha(PLAN) and v['manual']==VERSION and v['version']==RULE and v['snapshot']==V and
          not v['eligible'] and not v['applied'] and sha(p)==v['files'][p.name],'审核输入')
        db.read_parquet(str(p)).create_view(view)
    check(sha(RESULT)=='2b462a339b884218810fd600a77ac97887aa18280578a21bc96c3f6efec13262','原观察')
    proof=RESULT.parent/year/'摘要.json';p=proof.parent/'输入状态.parquet'
    check(sha(proof)==read(RESULT)['parts'][year] and sha(p)==read(proof)['file'],'年度索引')
    db.read_parquet(str(p)).create_view('obs')
def lookup(purpose,snapshot,security_id,day,frequency):
    check(snapshot==V and re.fullmatch('SHARADAR:[1-9][0-9]{0,8}',security_id) and
      '2015-01-01'<=day<='2025-12-31' and date.fromisoformat(day).isoformat()==day,'观察键')
    check((purpose=='RETURN_LABELS' and frequency in ('day','month')) or
        (purpose in FREQ and frequency==FREQ[purpose]),'用途或频率')
    key=[int(security_id.split(':')[1]),day,frequency=='month']
    result=dict(version=RULE,snapshot=V,purpose=purpose,security_id=security_id,day=day,frequency=frequency,
         review_only=True,eligible=False,applied=False,class_state=None,events=[],scope='PRODUCT_ONLY')
    with connect() as db:
        data(db,purpose,day[:4])
        def rows(sql,params):
            data=db.execute(sql,params).fetchall()
            return [dict(zip([x[0] for x in db.description],r)) for r in data]
        base=rows('select asof_day,cutoff_utc from obs where id=? and d=? and monthly=?',key)
        if not base:return dict(result,state='OUTSIDE_OLD_PANEL')
        check(len(base)==1,'重复键')
        result.update(base[0])
        if purpose=='RETURN_LABELS':
            result['events']=rows('select * from h where id=? and d=? and monthly=?',key)
            result['evidence']=str(CHECKED)
        else:
            result['events']=rows('select * from i where id=? and d=? and monthly=? and purpose=?',key+[purpose])
            result['evidence']=str(WINDOW)
            col={'ROC10':'r.mask>0','MOM12_1':'r.mask>0','GP_AT':'false','NATR14':'r.prefix_count>0'}[purpose]
            result['segments']=rows("""select s.sym,s.lo,s.hi,s.event_id,s.boundary,s.status,s.product_hint,
              s.side0,r.at_decision from r join s using(id,lo,hi)
              where r.id=? and r.d=? and r.monthly=? and (r.at_decision or """+col+') order by s.lo',key)
            check(bool(result['segments'])==bool(result['events']),'股类关联')
            if purpose=='NATR14':
                extra=rows('select * from u where id=? and d=?',key[:2])
                if extra:
                    check(len(extra)==1 and result['events'] and extra[0]['cutoff_utc']==result['cutoff_utc'],'递推键')
                    result.update(class_state=extra[0]['class_state'],restriction=extra[0],restriction_receipt=str(USAGE),
                        before_common=rows("""select dt,fields_used,source_row_id from b where id=? and pre_common
                         and dt<=? order by dt""",key[:2]))
        check(len(result['events'])<=1 and not any(v['eligible'] for v in result['events']),'不可发布')
        result['state']='REVIEW' if result['events'] else 'NO_CLASS_TRIGGER'
        return result
def test():
    def probe(k,i,d,f):
        r=lookup(k,V,'SHARADAR:'+str(i),d,f)
        check(not r['eligible'] and not r['applied'],'发布')
        return r
    for d in ['2015-01-02','2017-12-29']:
        r=probe('NATR14',186486,d,'day')
        check(r['class_state']=='F' and [v['source_row_id'] for v in r['before_common']]==[30289978,30111378],'旧种子')
    check(probe('NATR14',186486,'2018-01-23','day')['state']=='NO_CLASS_TRIGGER','重置')
    check(probe('NATR14',124266,'2018-02-05','day')['class_state']=='E','年报冲突')
    check(probe('NATR14',123005,'2018-03-16','day')['class_state']=='P','前身')
    check(probe('ROC10',186486,'2015-01-02','day')['state']=='NO_CLASS_TRIGGER','用途隔离')
    check(probe('MOM12_1',108380,'2022-01-31','month')['events'][0]['used_days']==2,'月末')
    check(probe('GP_AT',171049,'2015-11-30','month')['events'][0]['used_days']==0,'毛利')
    check(probe('RETURN_LABELS',124674,'2024-12-30','day')['events'][0]['entry_hint'],'进入')
    check(probe('RETURN_LABELS',124674,'2024-11-29','month')['events'][0]['inside_hint'] is not None,'月度')
    for f in ['day','month']:
        check(probe('RETURN_LABELS',186486,'2017-01-01',f)['state']=='OUTSIDE_OLD_PANEL','非观察日')
    for version,k,f in [('other','ROC10','day'),(V,'NATR14','month'),(V,'RETURN_LABELS',''),(V,'xxx','month')]:
        try:lookup(k,version,'SHARADAR:186486','2015-01-02',f)
        except ValueError:continue
        raise ValueError('版本、用途或频率未拒绝')
    return 16
if __name__=='__main__':
    if len(sys.argv)==1:print('checks',test())
    else:print(json.dumps(lookup(*sys.argv[1:]),ensure_ascii=False))
