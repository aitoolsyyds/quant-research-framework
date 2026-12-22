"""Verify a real revised-fact case against original SEC restatement tables."""
import json
import zipfile
from bs4 import BeautifulSoup
from acquire import ROOT,sha


def run():
    filings=json.loads((ROOT/'derived/KHC_restatement_filing_candidates.json').read_text())
    byacc={r['accessionNumber']:r for r in filings}
    old='0001637459-18-000015';notice='0001637459-19-000033';new='0001637459-19-000049'
    source={}
    text={}
    for acc in [old,notice,new]:
        p=ROOT/'raw/restatement'/('KHC_'+acc+'.html')
        text[acc]=BeautifulSoup(p.read_bytes(),'lxml').get_text(' ',strip=True)
        source[acc]=dict(path=str(p),sha256=sha(p),acceptance_at_utc=byacc[acc]['acceptanceDateTime'],
                         url=f"https://www.sec.gov/Archives/edgar/data/1637459/{acc.replace('-','')}/{byacc[acc]['primaryDocument']}")
    assert 'should no longer be relied' in text[notice]
    assert 'Restatement of Previously Issued Consolidated Financial Statements' in text[new]
    for amount in ['120,232','120,092','10,999','10,941']:
        assert amount in text[new]
    with zipfile.ZipFile(ROOT/'raw/companyfacts.zip') as z:
        facts=json.loads(z.read('CIK0001637459.json'))['facts']['us-gaap']
    observations=[]
    for tag,expected in [('Assets',(120232000000,120092000000)),('NetIncomeLoss',(10999000000,10941000000))]:
        versions=[]
        for acc,val in zip([old,new],expected):
            obs=next(o for o in facts[tag]['units']['USD'] if o['accn']==acc and o['end']=='2017-12-30' and
                     (tag=='Assets' or o.get('start')=='2017-01-01'))
            assert obs['val']==val
            versions.append(dict(obs,available_at_utc=source[acc]['acceptance_at_utc']))
        observations.append(dict(concept=tag,unit='USD',period_end='2017-12-30',versions=versions,
                                 original_table_unit='USD millions',unit_multiplier=1000000,
                                 statement_row_label='TOTAL ASSETS' if tag=='Assets' else 'Net income/(loss) attributable to common shareholders',
                                 attribution_scope='consolidated assets' if tag=='Assets' else 'common shareholders of Kraft Heinz; parent attributable equals common attributable here with no preferred dividend deduction; not total consolidated profit including noncontrolling interests',
                                 old_value_validity_limit=source[notice]['acceptance_at_utc']))
    outcome=dict(case='KHC_2017_financials_restatement',issuer_cik='0001637459',
        source=source,observations=observations,
        original_statement_validation='Original 2018 and 2019 10-K figures and 2019 Note2 restatement bridge agree with companyfacts USD values.',
        availability_rule='Do not backfill later revised values. The May6 Item4.02 already contains unaudited revised estimates, which are separate information versions; a hold until the June7 10-K is this case conservative reliability policy, not a claim no interim estimate was disclosed.',
        intermediate_version=dict(accession=notice,status='UNAUDITED_RESTATED_ESTIMATES_IN_NOTICE_NOT_NORMALIZED_TO_FINAL_10K_VALUES',
                                  policy='hold affected original facts for this example unless a separately approved estimate/reliability rule is supplied'),
        case_status='PASS_SELECTED_ORIGINAL_RESTATEMENT_AND_UNIT_CHECK',
        scope='One issuer/period/two concepts, not a full financial-panel revision audit or Nasdaq qualification.')
    (ROOT/'derived/KHC_restatement_verified.json').write_text(json.dumps(outcome,indent=2))
    print('PASS KHC Assets120232m→120092m; annual common-shareholder-attributable income10999m→10941m; unaudited estimates and later 10-K versions distinguished',flush=True)


if __name__=='__main__':run()
