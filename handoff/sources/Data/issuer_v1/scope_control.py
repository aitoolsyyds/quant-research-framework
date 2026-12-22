"""Check coverage of the two previously declared historical diagnostics. No returns or scores."""
from issuer_v1.integrity import *
DIRECTORY=DATA/'assessment/historical-101e14f2eeeea0c458f8'
ASSESSMENT='ac2dd274dccad430a111d7f28c853c3e37be1780019264322d076107c253a8dc'
def declare(con,src,h,lane,day):
    def pin(p):
        return str(src.pin(p,h['inputs']['results/'+str(p.relative_to(ROOT))]))
    fixed=pin(Z/'开发段固定名单.parquet')
    tab=pin(ROOT/'因子历史库/研究与榜单/V3.2历史诊断/51c484295f7d9f7b/2020'/('月末诊断.parquet' if lane=='long' else '每日诊断.parquet'))
    master=pin(MASTER/'master.parquet')
    con.execute('create or replace temp table base as select sid,ticker,outlier from read_parquet(?) where lane=? and d=?',[fixed,lane,day])
    members=con.execute("""select sha256(sid),ticker,outlier from base order by 1""").fetchall()
    original=con.execute("""select sha256(sid),ticker_hint from read_parquet(?) where freq=? and d=? order by 1""",[tab,lane,day]).fetchall()
    mapping=con.execute("""select sha256(security_id),ticker,permaticker from read_parquet(?)
        where security_id in (select sid from base) order by 1""",[master]).fetchall()
    known={k:t for k,t,o in members if o is False}
    outside={k for k,t,o in members if o is True}
    ids={k for k,t,o in members}
    require(None not in ids and len(known)==len(original)==len(set(known.values())) and sorted(known.items())==original,'observation mismatch')
    require(len(outside)==1 and not outside.intersection(known) and len(members)==len(ids)==len(known)+1,'scope collision')
    require(len(mapping)==len(ids) and {k for k,_,_ in mapping}==ids and all(t==known[k] for k,t,_ in mapping if k in known),'master mismatch')
    require(all(p is not None and str(p).strip() for k,t,p in mapping),'unmapped identifier')
    return known,outside,dict(frozen_owner_digest=sha(encode(members)),detail_owner_digest=sha(encode(original)),
             mapped_owner_digest=sha(encode(mapping)),declared_covered=len(known),outside_retained=len(outside),
             master_matched_keys=len(mapping),master_distinct_provider_ids=len({str(p) for k,t,p in mapping}),
             eligibility_at_decision_confirmed=False,universe_complete=None,qualified_count=None,candidate_count=None,no_candidate_decision=False)
def control(declared,exclusions,trusted,observations,detail,summary):
    ids=set(declared)|exclusions
    d={r['id_sha256']:r for r in observations}
    q={r['id_sha256']:r for r in detail}
    require(set(d)==ids==set(q) and len(ids)==len(detail)==len(observations),'missing or repeated security')
    for k,r in d.items():
        row=q[k]
        require(r['eligible'] is False and row['eligible'] is False,'eligibility')
        require(r['scope']==('outside' if k in exclusions else 'observation'),'scope')
        if k in exclusions:
            require(row['reason']==r['reason']=='outside_original_pool','lost exclusion')
        else:
            require(row['qualified_for_selection'] is False and row['prior_single']==r['input_screen'] and
                    row['prior_common']==r['old_common_pool'] and row['prior_reason']==r['reason'],'owner')
            require(row['diagnostics_row_sha256']==sha(encode(r)),'broken lineage')
        require((r,row)==trusted[k],'identity reassignment')
    require(summary['candidate_count'] is summary['qualified_universe_count'] is summary['actual_signal_at'] is None and
            summary['no_candidates_result'] is False,'false zero')
    den=summary['observations']['denominator']
    require(den['observed']==len(declared) and den['outside']==len(exclusions) and
            den['single']==sum(d[k]['input_screen'] for k in declared) and den['common']==sum(d[k]['old_common_pool'] for k in declared),'population')
def exercise(known,outside,a,b,summary):
    om={r['id_sha256']:r for r in a}
    bm={r['id_sha256']:r for r in b}
    truth={k:(om[k],bm[k]) for k in set(known)|outside}
    def run(rows,keys,view):
        return control(known,outside,truth,rows,keys,view)
    run(a,b,summary)
    run(a[::-1],b,summary)
    first=next(k for k in known if om[k]['input_screen'])
    other=next(k for k in known if not om[k]['input_screen'])
    drop=lambda arr,key:[r for r in arr if r['id_sha256']!=key]
    change=lambda arr,k,v:[v if r['id_sha256']==k else r for r in arr]
    failed={}
    def challenge(test,obs=a,det=b,s=summary):
        try: run(obs,det,s)
        except ValueError as exc: failed[test]=str(exc)
        else: raise ValueError('accepted: '+test)
    x=next(iter(outside))
    challenge('delete_both',drop(a,first),drop(b,first))
    challenge('erase_all',[],[])
    challenge('erase_exclusion',drop(a,x),drop(b,x))
    challenge('delete_detail',a,drop(b,first))
    challenge('duplicate_and_replace',change(a,first,om[other]),change(b,first,bm[other]))
    challenge('equal_size_wrong_detail',a,change(b,first,dict(bm[other],id_sha256=first)))
    # Swap BOTH sets of details, rewrite the internal linkage and preserve aggregate counts.
    aa,bb=a,b
    for k,donor in [(first,other),(other,first)]:
        new=dict(om[donor],id_sha256=k)
        aa=change(aa,k,new)
        bb=change(bb,k,dict(bm[donor],id_sha256=k,diagnostics_row_sha256=sha(encode(new))))
    challenge('coherent_owner_swap',aa,bb)
    challenge('outlier_reclassified',change(a,x,dict(om[x],scope='observation')))
    challenge('unknown_becomes_zero',s=dict(summary,candidate_count=0,qualified_universe_count=0,no_candidates_result=True))
    challenge('count_reduced',s=dict(summary,observations=dict(summary['observations'],denominator=dict(summary['observations']['denominator'],observed=len(known)-1))))
    challenge('elevate_eligibility',a,change(b,first,dict(bm[first],eligible=True)))
    return dict(ordered=True,reordered=True,rejected=failed)
def main():
    personal_checks()
    src=Sources()
    for path in ('handoff.py','source02.py','windowproof02.py','issuer_v1/scope_control.py','issuer_v1/integrity.py'):src.code(path)
    permit(src.read(DATA/'personal-scope.json',PLAN),src.read(DATA/'entitlement-personal.json',RIGHTS))
    h=src.read(DIRECTORY/'manifest.json',ASSESSMENT)
    require(h['status']=='not_issued','not a diagnostic')
    m,mp=get_parent(src,'diagnostics',DKEY)
    result={}
    con=engine()
    try:
        for lane,day in [('long','2020-10-30'),('short','2020-11-25')]:
            known,exc,record=declare(con,src,h,lane,day)
            name=lane+'.json'
            keyfile=lane+'-keys.json'
            a=src.read(mp.with_name(name),m['files'][name])
            b=src.read(DIRECTORY/keyfile,h['files'][keyfile])
            view=src.read(DIRECTORY/name,h['files'][name])
            require(b['lane']==view['lane']==lane and view['keys_sha256']==h['files'][keyfile],'link')
            result[lane]=dict(record,observation_day=day,tests=exercise(known,exc,a['keys'],b['records'],view))
    finally:con.close()
    out=BASE/'scope-tests.json'
    blob=encode(dict(schema='02-coverage-guard/1',scope='internal diagnostic denominator only, not an exchange membership source',
            tests_in_memory=True,observations=result,inputs=src.pins,signal=False,publication=False))
    verify_sources(src.pins)
    with locked(MVP,True):
        personal_checks()
        if not out.exists():put(out,blob)
        require(out.read_bytes()==blob,'immutable test')
        print(digest(out),[(k,v['declared_covered'],v['master_distinct_provider_ids'],len(v['tests']['rejected'])) for k,v in result.items()])
if __name__=='__main__':main()
