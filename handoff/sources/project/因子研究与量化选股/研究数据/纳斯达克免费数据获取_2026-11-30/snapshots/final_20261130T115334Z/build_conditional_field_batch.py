"""An evidence-linked price field batch, with use-specific conditions."""
import json
from pathlib import Path
from bs4 import BeautifulSoup
from acquire import ROOT,sha


def run():
    comparison=json.loads((ROOT/'derived/independent_close_comparison.json').read_text())[0]
    filing=json.loads((ROOT/'derived/AAPL_2020_listing_filing.json').read_text())
    source=next((ROOT/'raw/identity').glob('AAPL*.html'))
    soup=BeautifulSoup(source.read_bytes(),'lxml')
    classrows=[tr.get_text(' ',strip=True) for tr in soup.find_all('tr')
               if 'Common Stock' in tr.get_text() and 'AAPL' in tr.get_text() and 'Nasdaq' in tr.get_text()]
    assert classrows
    days={'2020-07-30','2020-08-27','2020-08-28','2020-08-31','2020-09-01','2020-09-02'}
    rows=[r for r in comparison['details'] if r['date'] in days]
    anchor=next(r for r in rows if r['date']=='2020-08-27')
    difference=abs(anchor['kibot_raw_close']-anchor['yahoo_split_close']*4)
    assert difference<.005  # nominal cents rounding; not an experiment return threshold.
    result=dict(case_id='AAPL_2020_close_and_split_field_batch',issuer_cik='0000320193',
        security_class='Common Stock $0.00001 par; AAPL',case_security_key='SEC:0000320193:common:2020',
        class_key_scope='event-local common-class evidence, not lifetime identifier',
        listing_evidence=dict(filing=filing,source_path=str(source),source_sha256=sha(source),
            table_rows=classrows,scope='Section12(b) AAPL/common/Nasdaq registration observation at2020-07-30; not a continuous historical membership interval'),
        split_evidence_path=str(ROOT.parent/'免费数据缺口攻关_第3轮/evidence/Apple_split_release.html'),
        independent_source_manifest=str(ROOT.parent.parent/'核查/OSAP_High52_2026-11-30/manifest.json'),
        dated_close_records=rows,
        value_conventions=dict(kibot='vendor daily regular-session last print under its documented convention',
                               yahoo='observed chart Close in split basis; distinct auction/official-close convention may differ',
                               scope='convention difference is a documented possible cause, not adjudication of every discrepancy'),
        split_scale_anchor=dict(date='2020-08-27',ratio=4,vendor_requested_raw_close=anchor['kibot_raw_close'],
            yahoo_split_close=anchor['yahoo_split_close'],reconstructed_nominal_close=anchor['yahoo_split_close']*4,
            absolute_difference=difference,status='PASS_SELECTED_DATE_SPLIT_SCALE_AND_CENT_ROUNDING_CROSSCHECK',
            limitation='Not an exchange trade-tape certification, not all dates, not volume or full adjustment certification'),
        feature_use=dict(close_only='Source close values and adjustment-scale anchor available for reader/feature-engineering work in this stated case; adopt an explicit source/convention/quality policy before any signal experiment',
            unnecessary_gates=['all early nominal prices verified','all OHL fields valid','future actual cash settlement evidenced'],
            required_remaining=['same class through each chosen lookback','selected period adjustment and discrepancy policy','formation-date qualification evidence for chosen sample'],
            no_formal_factor_or_label_run=True),
        volume_use='WAIT independent share/adjustment units. No inference of exact4x volume or identical consolidated trade coverage.',
        opening_execution_use='WAIT nominal opening/auction convention and units for the execution date; no use of adjusted price as nominal order price',
        selection='Retrospective diagnostic dates; no random-cohort/full-Nasdaq inference')
    (ROOT/'derived/AAPL_close_action_conditional_batch.json').write_text(json.dumps(result,indent=2))
    print('PASS bounded class observation and20200827 scale anchor; six date-level close comparisons retained',flush=True)


if __name__=='__main__':run()
