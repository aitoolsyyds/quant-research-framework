"""Independent synthetic probes of the four authorized HISTORY2 text inputs."""
import ast
import collections
from bisect import bisect_right
from datetime import date,datetime,timezone
from decimal import Decimal
from fractions import Fraction
import hashlib
import json
import os
from types import SimpleNamespace

from scoped_router import HOME,SOURCES


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def public_class(path, original, methods, env):
    source=path.read_bytes()
    assert hashlib.sha256(source).hexdigest()==SOURCES[path]
    tree=ast.parse(source)
    cls,=[a for a in tree.body if isinstance(a,ast.ClassDef) and a.name==original]
    cls.body=[m for m in cls.body if isinstance(m,ast.FunctionDef) and m.name in methods]
    assert {m.name for m in cls.body}==set(methods)
    exec(compile(ast.Module(body=[cls],type_ignores=[]),str(path),'exec'),env)
    return env[original]


def check_canonical_proposal():
    proposal,adoption=(p for p in SOURCES if p.suffix=='.json')
    a,b=(json.loads(p.read_bytes()) for p in (proposal,adoption))
    assert b['proposal']==a and b['proposal_sha256']==SOURCES[proposal]
    assert not b['actual_new_prepared_read_released'] and not b['label_ic_effect_authorized']
    assert a['population_common']['never_impute_unknown_zero']
    assert a['population_common']['never_reclassify_qual_UNKNOWN']
    assert a['population_common']['strict_result_never_overwritten']
    return dict(status='ADOPTED_SAME_CONDITIONAL_RULE', versions=a['scope']['version_names'])


def supply_probe():
    path,=[p for p in SOURCES if p.name=='history2.py']
    cls=public_class(path,'Supply',('_row','_candidate','ranks'),dict(require=require,Decimal=Decimal,collections=collections))
    seen=[]
    p=SimpleNamespace(roster=SimpleNamespace(nodes={'R':{'counts':{'ELIGIBLE':2}}}))
    def pair(rank,lag,sid):
        status='SOURCE_NULL_PROVEN_NO_ANNUAL_CARRIER' if sid=='PROVEN' else 'HELD_UNPROVED_ARY_HISTORY'
        return tuple(dict(node=k,carrier=None,cell=None,status=status) for k in (rank,lag))
    p.rank_pair=pair
    def rank_cohort(a,b,members):
        seen.append([dict(a),dict(b)])
        return {sid:{'state':'HELD'} for sid in members}
    s=cls()
    s.p=p;s.ranks_by_month={24:dict(rank='R',lag='L')};s.rank_memo={};s.qa={}
    times={24:'2020-12-01T21:00:00+00:00',12:'2019-12-01T21:00:00+00:00'}
    s.snapshot=lambda m:dict(asof_at=times[m],model_at=times[m])
    s.pool=lambda m:(('PROVEN','UNKNOWN'),None,[])
    s.math=SimpleNamespace(clock=datetime.fromisoformat,k=SimpleNamespace(rank_cohort=rank_cohort))
    s.ranks(24)
    reasons=dict(PROVEN='SOURCE_NULL_PROVEN_NO_ANNUAL_CARRIER',UNKNOWN='HELD_UNPROVED_ARY_HISTORY')
    assert seen==[[{k:(None,v) for k,v in reasons.items()}]*2]

    # Different reporting currencies/vintages pass the individual field wrapper.
    # This probe neither claims the actual provider generates this combination nor runs intensity math.
    p.roster.origin='ARTIFICIAL'; p.rows={'S':{date(2019,12,31):[]}}
    field=lambda currency,ordinal:dict(origin='ARTIFICIAL',state='VALID',scale_power10=0,value=Decimal('100'),
        currency=currency,reporting_currency=currency,version_ordinals=[ordinal],source_parts=['fixture'],
        selection_clock='2020-05-01T21:00:00+00:00',notice_locators=[],reason='FIXTURE')
    wrapped,refs=s._row('R','S',date(2019,12,31),{'revenue':field('USD',1),'rnd':field('EUR',2)})
    assert {k:v['status'] for k,v in wrapped['cells'].items()}=={'revenue':'valid_native_fact','rnd':'valid_native_fact'}
    return dict(strict_rank_assembly_preserves_distinct_none_reasons=reasons,strict_math_test_double_only=True,
                field_wrapper_does_not_enforce_cross_field_same_vintage_or_currency=[1,2],upstream_may_prevent=True)


def provider_probe():
    path,=[p for p in SOURCES if p.name=='history_provider.py']
    cls=public_class(path,'HistoryProvider',('_possible','carrier_period'),dict())
    h=cls()
    cut=datetime(2020,6,1,21,tzinfo=timezone.utc)
    h._node=lambda key:dict(asof_at=cut.isoformat())
    h.c=SimpleNamespace(h=SimpleNamespace(aware=datetime.fromisoformat,carrier_keys=lambda x,node:x))
    h.unscoped={'P':[],'U':[],'X':[dict(clock=None,filing=None)]}
    h.coverage={'P':dict(locator='ARTIFICIAL_FULL_PROOF')}
    h.possible_periods=lambda key,sid:()
    expect=[(None,'SOURCE_NULL_PROVEN_NO_ANNUAL_CARRIER'),(None,'HELD_UNPROVED_ARY_HISTORY'),(None,'HELD_UNRESOLVED_REPORT_KEY')]
    assert [h.carrier_period('K',sid) for sid in ('P','U','X')]==expect
    assert h._possible(dict(clock=cut,filing=None),cut)
    assert not h._possible(dict(clock=datetime(2020,6,2,21,tzinfo=timezone.utc),filing=None),cut)
    return dict(native_provider_no_row_states=[x[1] for x in expect],revision_at_cutoff=True,revision_after_cutoff=False)


def late_notice_reproduction():
    path,=[p for p in SOURCES if p.name=='history_provider.py']
    cls=public_class(path,'HistoryProvider',('__init__','_possible','_held','report'),dict(
        require=require,defaultdict=collections.defaultdict,Counter=collections.Counter,date=date,bisect_right=bisect_right))
    sid='SHARADAR:1';rp=date(2019,12,31);cut='2020-06-01T21:00:00+00:00'
    selected=[]
    def visible(*args):
        selected.append(args)
        return dict(state='VALID',value=Decimal(100),currency='USD',version_ordinals=[1])
    core=SimpleNamespace(d59=SimpleNamespace(generic_notices=lambda *a:[]),
                         h=SimpleNamespace(aware=datetime.fromisoformat,visible_input=visible),
                         d60=None,d51=SimpleNamespace(select_with_clearance=None))
    sessions=([date(2020,6,1),date(2020,6,2),date(2020,12,31)],[])
    roster=SimpleNamespace(positions={sid:0},nodes={'K':{'fields':{'revenueusd'}}},origin='ARTIFICIAL')
    last_day_notice=dict(snapshot_notice_native_id=sid,source_fields={'filing_date':'2020-12-31'},source_csv_record_number=7)
    results=[]
    for notices in ([],[last_day_notice]):
        obj=cls(core,roster,sessions,None,None,notices)
        obj._node=lambda key:dict(asof_at=cut)
        obj.rows[sid][rp].append(dict(clock=datetime(2020,5,29,21,tzinfo=timezone.utc),filing=None))
        obj.ordinal_part[1]='fixture'
        results.append(obj.report('K',sid,rp,'revenueusd'))
    assert len(selected)==1 and results[0]['state']=='VALID'
    assert results[1]['state']=='HELD_UNKNOWN' and results[1]['reason']=='UNRESOLVED_NONRELIANCE_FILING_DAY'
    assert results[1]['notice_locators']==['D55:NOTICE:7'] and '2020-12-31'>cut[:10]
    return dict(cutoff=cut,notice_filing_date='2020-12-31',selection_without_notice='VALID',
                selection_with_demonstrably_later_notice=results[1]['reason'],
                existing_public_provider_behavior_reproduced=True,candidate_variant_executed=False)


def independent_fixture_expectations():
    # The 8-position restriction precedes pairdrop. Two extra valid old observations
    # would create a false six-pair OLS admission if filtering came first.
    x=[1,2,3,4,None,6,None,8,None,10]
    assert sum(i is not None for i in x[-8:])==5 and len([i for i in x if i is not None][-8:])==7
    def upper_tercile(items):
        ordered=sorted(items)
        k=Fraction(2*(len(ordered)-1),3)
        i=k.numerator//k.denominator
        p=k-i
        edge=ordered[i]+p*(ordered[min(i+1,len(ordered)-1)]-ordered[i])
        return [i for i in ordered if i>edge]
    intensities=[Fraction(i,10) for i in (1,2,3,4)]
    assert upper_tercile(intensities)==[Fraction(4,10)]
    assert upper_tercile(intensities[:-1])==[Fraction(3,10)]
    assert upper_tercile([Fraction(1,10)]*3)==[]
    return dict(qcut_keep_missing_usd_peer_top_intensity='0.4',qcut_with_wrong_usd_filter_top='0.3',
                tied_must_not_force_bin3=True,latest_eight_valid_pairs=5,incorrect_pairdrop_first=7,
                implementation_claim='fixture expectations only, not a candidate variant run')


def main():
    out=dict(status='PUBLIC_TEXT_AND_ARTIFICIAL_METHOD_PROBES',pid=os.getpid(),proposal=check_canonical_proposal(),
             strict_supply=supply_probe(),provider=provider_probe(),late_notice=late_notice_reproduction(),independent_fixture=independent_fixture_expectations(),
             paid_or_real_rows_read=0,production_or_oracle_result_opens=0,labels_or_effects=0)
    with (HOME/'local_probes.json').open('x') as f:
        json.dump(out,f,ensure_ascii=False,indent=2);f.write('\n')
    print(json.dumps(out,ensure_ascii=False))


if __name__=='__main__':
    main()
