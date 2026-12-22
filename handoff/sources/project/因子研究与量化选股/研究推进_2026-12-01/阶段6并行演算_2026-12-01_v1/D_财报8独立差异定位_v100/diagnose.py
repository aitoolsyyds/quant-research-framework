"""Recompute only the eight disputed quantities from pinned sampled physical rows."""
from datetime import date
from fractions import Fraction
import hashlib
import json
from pathlib import Path

H=Path(__file__).resolve().parent
BASE=H.parent
V9=BASE/'D_OSAP季度混合算子_v9'
PEER=BASE/'B_财报8年季混合事前独立预期_v99'
B36=BASE/'B_REAL财报162共享接入_v36'


def pin(p):
    raw=p.read_bytes()
    return raw,dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())


def month(day):
    d=date.fromisoformat(day)
    return 12*d.year+d.month-1


def label(m):
    y,n=divmod(m,12)
    return f'{y:04d}{n+1:02d}'


def candidates(reports,field,wanted):
    cutoff=date(2021,1,4)
    scores=[]
    for rp,versions in sorted(reports.items()):
        visible=[v for v in versions if v['clock'] is not None and v['clock']<='2021-01-04T21:00:01+00:00']
        if not visible:continue
        per=sorted(visible,key=lambda r:r['date'])
        v=per[-1]
        assert len(per)==1 or per[-2]['date']<v['date']
        filing=date.fromisoformat(v['date'])
        assert filing<=cutoff
        delta=month(v['date'])-month(rp)
        start=month(rp)+max(3,delta)
        if delta>6 or not start<=wanted<=start+2:continue
        assert v['quality'][field]==[0,0] and v[field] is not None
        scores.append(dict(reportperiod=rp,filing_date=v['date'],native_modeled_clock=v['clock'],
            physical_ordinal=v['parquet_physical_ordinal'],source_key_locator=v['key_locator'],amount=v[field],
            parse_domain=v['quality'][field],field=field,carry=[label(start),label(start+2)],
            requested_month=label(wanted),same_report_visible_ordinals=[x['parquet_physical_ordinal'] for x in per]))
    assert scores
    return scores


def formula(name,values):
    operands={
      'AssetGrowth_q':lambda:(values['assets',0]-values['assets',12])/values['assets',12],
      'OPLeverage_q':lambda:(values['sgna',0]+values['cor',0])/values['assets',0],
      'sgr_q':lambda:values['revenue',0]/values['revenue',12]-1,
      'CapTurnover_q':lambda:values['revenue',0]/values['assets',3],
      'GPlag_q':lambda:(values['revenue',0]-values['cor',0])/values['assets',3],
      'OperProfRDLagAT_q':lambda:(values['revenue',0]-values['cor',0]-values['sgna',0]+values['rnd',0])/values['assets',3],
    }
    return operands[name]()


def main():
    raw_data,raw_pin=pin(H/'candidate_source_coordinates.json')
    raw=json.loads(raw_data)
    read,compare_pin=pin(H/'bound_differences.json')
    bound=json.loads(read)
    contract_raw,model_pin=pin(V9/'batch_contract_v9_2.json')
    contract=json.loads(contract_raw)
    prep_raw,prep_pin=pin(Path(contract['quarterly_preparer']['path']))
    assert prep_pin==contract['quarterly_preparer']
    lines=prep_raw.decode().splitlines()
    assert lines[189]=='# Prefer the latest report where quarterly availability windows overlap.'
    assert ".sort(['gvkey', 'time_avail_m', 'datadate'])" in lines[192]
    assert '.last()' in lines[194]
    bridge_bytes,bridge=pin(B36/'bridge.py')
    oracle_bytes,oracle=pin(PEER/'mixed_oracle.py')
    oracle_text=oracle_bytes.decode().splitlines()
    assert 'sorted(groups.items())' in oracle_text[219]
    assert 'grid.setdefault(m,{}).setdefault(f,cell)' in oracle_text[275]
    assert "grid.setdefault(mm,{})[field]=mod.Cell(c['value'],c['state'],c['refs'])" in bridge_bytes.decode()
    rules={q['source_id']:q for q in contract['sources']}
    result=[]
    for a in bound:
        compiled=a['row']
        case=raw['records'][compiled['security_id'].split(':')[-1]]
        operands=[]
        choices={x:{} for x in ('latest','earliest')}
        for leaf in compiled['used']:
            name,lag=leaf['requested_field'],leaf['requested_calendar_lag']
            options=candidates(case,name,month('2020-12-01')-lag)
            newer,older=options[-1],options[0]
            assert leaf['reportperiod']==newer['reportperiod']
            assert leaf['native_assumed_available_at']==newer['native_modeled_clock']
            o=leaf['source_ref']['used_versions']
            assert [v['parquet_physical_ordinal'] for v in o]==[newer['physical_ordinal']]
            assert o[0]['source_key_locator']==newer['source_key_locator']
            for key,choice in [('latest',newer),('earliest',older)]:
                choices[key][name,lag]=Fraction(choice['amount'])
            operands.append(dict(field=name,lag=lag,candidates=options,chosen_by_production=newer,oracle_rule_candidate=older))
        name=compiled['source_id'].rsplit(':',1)[1]
        outputs={k:str(formula(name,data)) for k,data in choices.items()}
        receipt=a['central_difference']
        assert outputs=={'latest':receipt['producer'],'earliest':receipt['expected']}
        rule=rules[compiled['source_id']]
        result.append(dict(key=receipt['key'],official_formula=rule['original_formula'],
                           predictor_pin=rule['source_file'],operands=operands,exact_reconstruction=outputs))
    assert len(result)==8 and sum(any(len(x['candidates'])>1 for x in z['operands']) for z in result)==8
    out=dict(status='ALL_8_EXPLAINED_BY_OVERLAP_PRIORITY_IN_PUBLIC_B99_ORACLE',rows=result,
       calculation_differences=0,model_contract=model_pin,official_quarterly_preparer=prep_pin,
       official_source_lines={'same_start':[116,122],'after_expand':[190,196]},
       production_overlap={'code':bridge,'lines':[132,153],'order':'ascending report day, overwrite'},
       oracle_overlap={'code':oracle,'lines':[220,236,250,276],'order':'ascending report day, first assignment only'},
       pinned_inputs=dict(own_output_subset=compare_pin,own_diagnostic_checkpoint_subset=raw_pin,
           shared_prepared_sample=raw['input']),
       independent_expected_values_body_reads=0,original_table_reads=0,full_producer_recomputations=0)
    with (H/'diagnosis.json').open('x') as f:
        json.dump(out,f,ensure_ascii=False,indent=2)
        f.write('\n')
    print('D100_EXACT_SCOPE',len(result),len({x['key'][1] for x in result}),flush=True)

if __name__=='__main__':
    main()
