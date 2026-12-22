"""Read-only retrospective review. Never use this API as a feature or release signal."""
from research_duration_documents import (guard,sha,check,read,connect,V,PLAN,RULE,VERSION,json,
    REPORT as DISPLAY,P,PROOF)
from research_notice_proof import FIELD,PERIOD
from research_notice_queue import lookup as notice
PROOFS={DISPLAY:'1a1395fdc82895e626533ed45e5aeddae7dfcad1492764ea3b9ffb0e875b171b',
        PROOF:'bf3a7f30d78754a118d47e597f5a1d6c64c35bf0f86921fff03356c50c0b079d',
        PERIOD:'9cb8dfb8c7cd5494e253baecf94bb6b65ee3ebdd1f2e36d4d76d7c672e852542',
        FIELD:'2e417472946e8460c06e7e9c21f7cdf1c1cd1678e5e8a54bd12d9466d5d0b9ae'}
def lookup(purpose,snapshot,security_id,day):
    original=notice(purpose,snapshot,security_id,day)
    guard(P)
    for p,digest in PROOFS.items():
        doc=read(p)
        check(sha(p)==digest and doc['snapshot']==V and doc['plan']==sha(PLAN) and doc['version']==RULE
          and doc['manual']==VERSION and not doc['eligible'] and not doc['applied']
          and all(sha(p.parent/k)==h for k,h in doc['files'].items()),'版本或文件')
    with connect() as db:
        for k,p in [('ledger',PROOF.parent/'合并复验.parquet'),('detail',P/'逐项引用.parquet'),
             ('fields',FIELD.parent/'实际字段.parquet'),('sources',FIELD.parent/'申报值.parquet'),
             ('scope',DISPLAY.parent/'观察影响.parquet'),('docs',DISPLAY.parent/'原件定位.parquet')]:
            db.read_parquet(str(p)).create_view(k)
        out={'purpose':purpose,'snapshot':V,'security_id':security_id,'d':day,'eligible':False,'applied':False,
            'review_only':True,'receipts':[str(k) for k in PROOFS],'notice':original}
        for key,sql in [
          ('issues','select * from ledger where security_id=? and d=?'),
          ('quarters','select * from detail where security_id=? and d=? order by idx'),
          ('duration','select * from scope join docs using(idx,ticker) where security_id=? and d=? order by idx,acc'),
          ('field_check','select * from fields where security_id=? and d=? order by idx,field'),
          ('versions',"""select f.idx,f.field,s.acc,s.filed,s.v,s.linked,s.received,s.doc,
              case when not linked then 'UNKNOWN' when s.filed>f.d or s.received::timestamptz>f.cut::timestamptz then 'AFTER_CUT'
              else 'RECEIVED_ONLY' end timing from fields f join sources s using(idx,field)
              where f.security_id=? and f.d=? order by 1,2,4,3,s.pos""")]:
            rows=db.execute(sql,[security_id,day]).fetchall()
            out[key]=[dict(zip([f[0] for f in db.description],x)) for x in rows]
        out['state']=out['issues'][0]['review'] if out['issues'] else 'NO_MATCH_IN_REVIEW_QUEUE'
        if out['duration']:
            result=out['duration'][0]['result']
            if result.startswith('DISPLAY_SUPPORTS_OLD'):out['state']='STRUCTURED_TAG_CONFLICT'
        return out
def test():
    late,early=(lookup('GP_AT',V,'SHARADAR:633408',d) for d in ('2022-11-30','2022-02-28'))
    check(late['state']==early['state']=='MIXED_ENTITY_AND_DURATION' and not late['notice']['tasks'] and
      late['duration'][0]['observed_by_cut'] and not early['duration'][0]['observed_by_cut'],'旧未命中')
    tag=lookup('GP_AT',V,'SHARADAR:639073','2022-09-30')
    check(tag['state']=='STRUCTURED_TAG_CONFLICT' and all(x['display_q']==x['old_gp'] for x in tag['duration']),'防误改')
    asset=lookup('GP_AT',V,'SHARADAR:197945','2020-02-28')
    check(asset['state']=='AMENDED_ASSET_INPUT' and any(x['acc']=='0001628280-20-002447' and x['field']=='Assets'
          and x['timing']=='RECEIVED_ONLY' and x['v']=='5837098000' for x in asset['versions']),'修订')
    miss=lookup('GP_AT',V,'SHARADAR:197945','2020-02-29')
    check(not miss['issues'] and not miss['versions'] and not miss['quarters'] and not miss['duration'],'缺键')
    check(all(not x['eligible'] and not x['applied'] for x in (late,early,tag,asset,miss)),'业务隔离')
    for kind,version in [('ROC10',V),('GP_AT','unknown')]:
        try:lookup(kind,version,'SHARADAR:197945','2020-02-28')
        except ValueError:continue
        raise AssertionError('版本隔离')
    print('查回验证完成',len(PROOFS))
if __name__=='__main__':
    import sys
    if len(sys.argv)==1:test()
    else:
        check(len(sys.argv)==5,'参数为用途、快照、永久证券编号、观察日')
        print(json.dumps(lookup(*sys.argv[1:]),ensure_ascii=False))
