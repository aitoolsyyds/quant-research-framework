"""Offline case joins: bounded issuer/security evidence, never a production universe."""
import csv, hashlib, io, json, re
from html import unescape
from pathlib import Path
import xml.etree.ElementTree as ET
R=Path(__file__).resolve().parent; E=R/'evidence'; O=R/'derived'; D=R.parent

def htmltext(p):return ' '.join(unescape(re.sub('<[^>]+>',' ',p.read_text())).split())
def bars(name):
 b=(E/name).read_text(); a=list(csv.reader(io.StringIO(b)));assert a and all(len(x)==6 for x in a),name
 assert len({x[0] for x in a})==len(a)
 for x in a:assert float(x[3])<=min(float(x[1]),float(x[4]))<=max(float(x[1]),float(x[4]))<=float(x[2])
 return a

def main():
 for n in ['request_manifest.json','case_request_manifest.json']:
  for x in json.loads((R/n).read_text()):
   if x.get('path'):assert hashlib.sha256(Path(x['path']).read_bytes()).hexdigest()==x['sha256']
 gs=bars('Kibot_GOOG_2015.csv');ga=bars('Kibot_GOOGL_2015.csv');tw=bars('Kibot_TWTR_exit.csv');bb=bars('Kibot_BBBY_exit.csv');ap=bars('Kibot_AAPL_filing.csv')
 reorg=htmltext(E/'Alphabet_2015_reorg8K.html');assert all(t in reorg for t in ['GOOGL','GOOG','02079K 107','02079K 305'])
 terminal=htmltext(E/'TWTR_terminal_8K.html');assert '$54.20' in terminal and 'canceled and converted' in terminal
 oldterm=htmltext(D/'免费数据缺口攻关_第2轮/evidence/BBBY_terminal_8K.html');assert 'cancelled on the Effective Date without consideration and have no value' in oldterm
 disclosure=htmltext(E/'AAPL_earnings_exhibit.html');assert '359,241' in disclosure
 sec=json.loads((E/'SEC_AAPL.json').read_text())['filings']['recent'];i=sec['accessionNumber'].index('0000320193-25-000077');available=sec['acceptanceDateTime'][i]
 facts=json.loads((E/'AAPL_2025_assets.json').read_text())['units']['USD'];observations=[x for x in facts if x['end']=='2025-09-27' and x['form']=='10-K'];assert observations[0]['val']==359241000000
 # Two vintage references are retained even though their values agree. This is not a restatement case.
 (O/'AAPL_assets_observed_vintages.json').write_text(json.dumps(observations,indent=2)+'\n')
 joins=[{'case':'AAPL_split','source_price':str(D/'A150预算与免费验证补核_2026-11-30/guest_probe_manifest.json'),'source_event':str(D/'免费数据缺口攻关_第3轮/evidence/Apple_split_release.html'),'key':'case-specific AAPL common stock,2020-08-31','status':'PARTIAL_REAL_PRICE_AND_ISSUER_EVENT','detail':'reuse actual raw/split/full windows and issuer4for1; no exact4x adjacentprice/volume assertion'},
 {'case':'Alphabet_classes_reorg','source_price':['Kibot_GOOG_2015.csv','Kibot_GOOGL_2015.csv'],'source_event':'Alphabet_2015_reorg8K.html','key':'2015-10-02 ClassC GOOG CUSIP02079K107 versus ClassA GOOGL CUSIP02079K305','status':'CASE_JOIN_SUPPORTED_KEEP_TWO_SECURITIES','price_rows':[len(gs),len(ga)],'detail':'original8-K12B corroborates distinctclasses and uninterrupted symbols withnewCUSIPs; CIK alone is many-to-one, not securitykey'},
 {'case':'TWTR_cash_acquisition','source_price':'Kibot_TWTR_exit.csv','source_event':'TWTR_terminal_8K.html','key':'CIK1418091 selected commonstock,2022-10-27','status':'CASE_JOIN_SUPPORTED_CASH_ENTITLEMENT','price_rows':len(tw),'last_observed_date':tw[-1][0],'last_close':float(tw[-1][4]),'cash_entitlement_per_share_USD':54.2,'detail':'entitlement from completed merger, not April proposal; settlementtime and actualreceipt not verified; no portfolio return computed'},
 {'case':'old_BBBY_bankruptcy','source_price':'Kibot_BBBY_exit.csv','source_event':str(D/'免费数据缺口攻关_第2轮/evidence/BBBY_terminal_8K.html'),'key':'oldissuerCIK886158; rawtickerquery notaccepted','status':'REJECT_PRICE_JOIN_AMBIGUOUS_ID_OR_SCALE','price_rows':len(bb),'first_close':float(bb[0][4]),'terminal_entitlement_per_share_USD':0,'terminal_effective_date':'2023-09-29','detail':'guestprice around30 versus older0.3 evidence; mismatch doesnot prove newissuer; do not connect oldandnewCIKs or set blanketbankruptcy-100%'},
 {'case':'AAPL_first_verified_disclosure','source_price':'Kibot_AAPL_filing.csv','source_event':['AAPL_earnings8K.html','AAPL_earnings_exhibit.html','AAPL_2025_assets.json'],'key':'CIK320193 Assets periodend2025-09-27; exactoriginal8Kacceptance','status':'CASE_JOIN_SUPPORTED_AVAILABLE_AT_ANCHOR','price_rows':len(ap),'assets_USD':359241000000,'earliest_verified_public_evidence_UTC':available,'detail':'SEC8Kpublic2025-10-30T20:30:35Z afterNYclose; cannot useperiodend or same-dayopen; possibleearlierpressrelease unverified; two10Kvintages samevalue, not actualrestatement'}]
 (O/'case_join_results.json').write_text(json.dumps(joins,ensure_ascii=False,indent=2)+'\n')
 # Original fund holding is a disclosed cohort, never the whole market or an index membership truth.
 tree=ET.fromstring((E/'SPY_NPORT_original.xml').read_bytes());holdings=[]
 for el in tree.iter():
  if el.tag.split('}')[-1]=='invstOrSec':
   vals={c.tag.split('}')[-1]:(c.text or '').strip() for c in el}
   holdings.append({k:vals.get(k) for k in ['name','title','cusip','balance','units','valUSD','pctVal']})
 assert holdings
 meta=json.loads((E/'NPORT_selection.json').read_text());sample=[x for x in holdings if any(t in (x.get('name') or '').lower() for t in ['apple','alphabet'])]
 (O/'NPORT_selected_holdings.json').write_text(json.dumps({'filing':meta,'all_holding_count':len(holdings),'selected':sample,'usage':'cohort only afterpublicacceptance, not periodend; CUSIP inholdings needsdatedsecuritybridge','all_market_or_SP500_truth':False},ensure_ascii=False,indent=2)+'\n')
 gleif=json.loads((E/'GLEIF_example.json').read_text())['data'];g=[{'LEI':x['id'],'name':x['attributes']['entity']['legalName']['name']} for x in gleif]
 (O/'GLEIF_name_ambiguity.json').write_text(json.dumps({'rows':g,'accepted_security_mappings':0,'detail':'AppleInc namefilter also returnsAppleFord; LEI entity-level not shareclass'},indent=2)+'\n')
 fin=json.loads((E/'FINRA_day5.json').read_text());assert len(fin)<=5
 result={'case_count':len(joins),'formal_global_identity_bridges':0,'accepted_production_labels':0,'NPORT_holding_count':len(holdings),'NPORT_selected_count':len(sample),'FINRA_actual_records':len(fin),'case_rows':{n:len(x) for n,x in [('GOOG',gs),('GOOGL',ga),('TWTR',tw),('BBBY_rejected',bb),('AAPL_filing',ap)]},'restatement_case_verified':False,'IC_computed':False}
 (R/'results.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result,indent=2))
if __name__=='__main__':main()
