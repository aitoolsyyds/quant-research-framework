"""Prepare annual-form Assets vintages,not an AssetGrowth score or monthly imputation."""
import csv,gzip,hashlib,json,math
from collections import Counter
from pathlib import Path
ROOT=Path(__file__).resolve().parent
OLD=ROOT.parent/'纳斯达克免费数据获取_2026-11-30'

def main():
    source=OLD/'derived/companyfacts_selected_vintages.csv.gz'
    stats=Counter();taxonomies=Counter();units=Counter();ciks=set();forms=Counter()
    dest=ROOT/'derived/Assets_annual_form_vintages.csv.gz';quar=ROOT/'derived/Assets_annual_form_quarantine.csv.gz'
    with gzip.open(source,'rt') as f,gzip.open(dest,'wt',newline='') as good,gzip.open(quar,'wt',newline='') as bad:
        rd=csv.DictReader(f)
        fields=rd.fieldnames+['data_role','measurement_qualification','source_vintage_policy']
        wg=csv.DictWriter(good,fieldnames=fields);wb=csv.DictWriter(bad,fieldnames=fields+['quarantine_reason']);wg.writeheader();wb.writeheader()
        for r in rd:
            stats['input_rows_scanned']+=1
            if r['concept']!='Assets' or r['form'] not in ['10-K','10-K/A','20-F','20-F/A','40-F','40-F/A']:continue
            if not '2008-01-01'<=r['end']<='2025-12-31':continue
            stats['assets_annual_form_observations']+=1
            r.update(data_role='Raw filing-version observation;not factor/score;no latest-value backfill',
              measurement_qualification='Annual filing form does not by itself certify the fact is the current-year consolidated fiscal-end balance;comparatives retained.',
              source_vintage_policy='Select only versions publicly available by chosen signal time;late2026 versions retained as history,never used earlier.')
            reasons=[]
            if not r['acceptance_at_utc']:reasons.append('missing_exact_acceptance')
            if r['end']>r['filed']:reasons.append('future_period_end')
            try:
                val=float(r['val'])
                if not math.isfinite(val) or val<0:reasons.append('nonfinite_or_negative_assets')
            except (ValueError,TypeError):reasons.append('unparseable_value')
            if r['unit']!='USD':reasons.append('non_USD_needs_separate_currency_mapping')
            if r['taxonomy'] not in ['us-gaap','ifrs-full']:reasons.append('taxonomy_semantics_unreviewed')
            if reasons:
                wb.writerow(dict(r,quarantine_reason=';'.join(reasons)));stats['quarantined']+=1
                continue
            wg.writerow(r);stats['prepared_vintage_observations']+=1;ciks.add(r['cik']);taxonomies[r['taxonomy']]+=1;units[r['unit']]+=1;forms[r['form']]+=1
    report=dict(counts=dict(stats),unique_ciks=len(ciks),taxonomies=dict(taxonomies),units=dict(units),forms=dict(forms),
      source_path=str(source.resolve()),source_hash_basis='Inherited F1 frozen manifest;no repeated full content hash',
      output_sha256=hashlib.sha256(dest.read_bytes()).hexdigest(),quarantine_sha256=hashlib.sha256(quar.read_bytes()).hexdigest(),
      not_equivalent_to_author_AT='Author CompustatAnnual.py uses fiscal data+6calendar-month lag and12month carry. SEC actual-acceptance mapping is a different timing policy until separately bound;no silent replacement.',
      remaining=['consolidated annual fiscal-end/context semantics','security-class issuer bridge','PIT version selection and Item4.02 reliability state','explicit raw-recalculation contract if replacing ready OSAP characteristic'],
      score_rows_computed=0)
    (ROOT/'derived/Assets_input_preparation_summary.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(report,ensure_ascii=False,indent=2))

if __name__=='__main__':main()
