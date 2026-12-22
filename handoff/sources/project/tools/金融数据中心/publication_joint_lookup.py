"""Read-only lookup of the verified 261-day edition. No live or model entry points."""
import json,sys
from publication_lookup import setup as baseline,review,connect,check,V,read,sha,Path
from publication_increment import OUT as INC,TABLES
from publication_increment_check import OUT
from publication_holiday import DOC
KEY='57d8e13c46bbb7f4'
VALID=OUT/KEY/'全量独立复验.json'
HASH='e479254823a6af860a271010623ff2f1fb424cf9babc394f49495d17e9a8c21f'
DELTA=INC/KEY/'增量核对.json'
DH='9662142117f400e44330494360cd1eb80c8b8cdea5061ef99de46cf38a51ab4e'
HH='43bef654f9cd3315756ed2892a488c5c95399d74999e74a02bc26bf7ac57c3d2'
def setup(db):
    baseline(db)
    for p,h in [(VALID,HASH),(DELTA,DH),(DOC,HH)]:
        check(sha(p)==h,'版本漂移')
        meta=read(p)
        check(not meta['eligible'] and not meta['applied'] and meta['snapshot']==V,'资格')
        check(all(sha(Path(k))==v for k,v in meta['source'].items()),'输入')
    check(read(VALID)['source'][str(DELTA)]==DH,'未复核')
    for n,t,_ in TABLES:
        p=DELTA.parent/(n+'.parquet')
        check(sha(p)==read(DELTA)['files'][p.name],'增量摘要')
        db.read_parquet(str(p)).create_view(t)
    q=db.execute
    # The fixed baseline remains read-only. Supersede only keys affected by new material.
    for t,inc,keys in [('w','wd','id,d,monthly'),('l','ld','id,ref,adsh,anchor'),('f','fd','security_id,d,idx')]:
        q(f'create temp table merged_{t} as select * from {t} anti join {inc} using({keys}) union all by name select * from {inc}')
        q(f'create or replace temp view {t} as select * from merged_{t}')
    for t,inc in [('e','added_rows'),('i','added')]:
        q(f'create temp table merged_{t} as select * from {t} union all select * from {inc}')
        q(f'create or replace temp view {t} as select * from merged_{t}')
    q("""create temp table month_merged as with c as (select security_id,d,count(*) n,
        countif(finding='VERSION_BY_CUTOFF') early_n,countif(finding='OTHER_VINTAGE') refiled_n,
        countif(finding='NOT_SEEN') absent_n,countif(finding='AFTER_CUTOFF') late_n,
        max(modified) filter(finding='VERSION_BY_CUTOFF') last_index from f group by all)
        select x.security_id,x.d,x.amount_state,x.phase,x.reason,x.cutoff,c.* exclude(security_id,d),x.indexed_all old_all,
        coalesce(c.n>0 and c.early_n=c.n,false) indexed_all,false eligible from x left join c using(security_id,d)""")
    q('create or replace temp view x as select * from month_merged')
    check(q('select count(*) from repeated').fetchone()==(0,),'新重登需合并')
    check(q("select count(*),countif(indexed_all),countif(eligible) from x").fetchone()==(346942,16145,0),'财报分母')
    check(q("""select countif(not outside0 and finding='VERSION_BY_CUTOFF'),countif(eligible),
       countif(finding='VERSION_BY_CUTOFF' and latest0>cutoff) from w""").fetchone()==(1184907,0,0),'证券分母')
def lookup(db,snapshot,sid,d,freq):
    out=review(db,snapshot,sid,d,freq)
    out.update(proof=HASH,report=str(VALID),coverage_key=KEY)
    for k in ['market','fiscal','claims','legs']:
        for v in ([out[k]] if k=='market' else out[k]):
            if v is not None:
                v.pop('old_all',None)
                v.pop('old_state',None)
    adsh={t['adsh'] for t in out['legs']+out['claims']}
    out['closure_headers']=[{k:v for k,v in t.items() if k!='uses'} for t in read(DOC)['records'] if t['adsh'] in adsh]
    return out
def test():
    with connect() as db:
        setup(db)
        def see(i,d,m='day'):
            x=lookup(db,V,'SHARADAR:'+str(i),d,m)
            check(x['review_only'] and not x['eligible'] and not x['applied'] and x['proof']==HASH,'隔离')
            return x
        a=see(104914,'2025-11-12')
        check(a['market']['finding']=='AFTER_CUTOFF' and not a['claims'],'新增晚到')
        b=see(104914,'2025-12-31')
        check(b['market']['finding']=='VERSION_BY_CUTOFF' and b['archives'],'新增日')
        c=see(110518,'2025-12-31','month')
        check(c['fiscal'][0]['indexed_all'] and c['claims'][0]['finding']=='VERSION_BY_CUTOFF','新增月')
        check(see(124734,'2025-03-31','month')['market']['corrected'],'原纠偏')
        check(see(198466,'2020-07-31','month')['repeated'][0]['preserved'],'原重登')
        check(see(104914,'1900-01-01')['status']=='NO_OBSERVATION','无观察')
        records=read(DOC)['records']
        check(len(records)==12 and all(t['time_matches'] and t['date_matches'] and t['index_exact']==1 and
            t['archive'][0][0]=='2019/QTR4/master.20191226.idx' for t in records),'假期')
        expected=[]
        for r in records:
            for i,d,monthly,day,cut,outside in r['uses']:
                expected.append((i,d,monthly,day,r['adsh']))
        actual=db.execute("""select w.id,w.d,w.monthly,w.asof_day,l.adsh from w join l using(id,ref)
          where l.filed='20191224' and l.edition='2019-12-26' and ((w.asof_day<='2019-12-26' and w.finding='AFTER_CUTOFF')
          or (w.asof_day>'2019-12-26' and w.finding='VERSION_BY_CUTOFF'))""").fetchall()
        check(len(actual)==55 and sorted(actual)==sorted(expected) and sum(d<='2019-12-26' for _,_,_,d,_ in actual)==6,'逐观察')
        check(see(196719,'2019-12-23')['closure_headers'][0]['original_filed']=='20191224','头部证据')
        check(see(196719,'2019-12-26')['market']['finding']=='VERSION_BY_CUTOFF','假期后')
        return 10
if __name__=='__main__':
    if sys.argv[1:]==['test']:print(test())
    else:
        check(len(sys.argv)==5,'snapshot SHARADAR:id YYYY-MM-DD day|month')
        with connect() as db:
            setup(db)
            print(json.dumps(lookup(db,*sys.argv[1:]),default=str,ensure_ascii=False))
