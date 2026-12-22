"""Only document/AST/token provenance checks,not factor unit tests or efficacy tests."""
from pathlib import Path
from collections import Counter
import json,re,hashlib
import build_formula_cards as B
ROOT=Path(__file__).resolve().parent

def roundtrip(a):
 k=a['kind']
 if k=='number':return a['literal']
 if k=='input':return a['name']
 if k=='unary':return '('+a['op']+roundtrip(a['x'])+')'
 if k=='binary':return '('+roundtrip(a['left'])+a['op']+roundtrip(a['right'])+')'
 if k=='conditional':return '('+roundtrip(a['condition'])+'?'+roundtrip(a['yes'])+':'+roundtrip(a['no'])+')'
 if k=='call':return a['name']+'('+','.join(roundtrip(x) for x in a['args'])+')'
 raise ValueError(k)
def main():
 cards=json.loads((ROOT/'formulaic101_complete.json').read_text());assert [x['alpha_number'] for x in cards]==list(range(1,102))
 matches=list(re.finditer(r'Alpha#(\d+):',B.TEXT));proof=[]
 for j,(m,c) in enumerate(zip(matches,cards)):
  end=matches[j+1].start() if j+1<len(matches) else B.TEXT.index('A.1. Functions',m.end())
  raw=' '.join(l.strip() for l in B.TEXT[m.end():end].splitlines() if l.strip() and not re.fullmatch(r'\d+',l.strip()))
  parser=B.Parser(raw);ast=parser.parse();assert ast==c['mathematical_definition']['expression_tree'];assert B.Parser(roundtrip(ast)).parse()==ast
  source_nums=Counter(t for t in parser.ts if re.fullmatch(r'(\d+(\.\d*)?|\.\d+)',t))
  ast_nums=Counter(n['literal'] for n in B.nodes(ast) if n['kind']=='number');assert source_nums==ast_nums
  assert B.notation(ast)==c['mathematical_definition']['own_notation']
  assert c['source']['printed_page']==B.page_at(m.start()) and 8<=c['source']['printed_page']<=15
  assert c['inputs'] and c['specialized_tests_proposed_not_run'] and c['unit'] and not c['formal_test_executed']
  for n in B.nodes(ast):
   if n['kind']=='call':
    arity=len(n['args']);name=n['name']
    if name in ['rank','abs','log','sign']:assert arity==1
    elif name in ['correlation','covariance']:assert arity==3
    elif name=='scale':assert arity in [1,2]
    else:assert arity==2,(name,arity)
  proof.append(dict(alpha_number=c['alpha_number'],printed_page=c['source']['printed_page'],source_numeric_token_count=sum(source_nums.values()),all_numeric_literals_exact=True,parentheses_balanced=raw.count('(')==raw.count(')'),ast_roundtrip_exact=True,source_formula_sha256=hashlib.sha256(raw.encode()).hexdigest()))
 for lo,hi in [(1,20),(21,40),(41,60),(61,80),(81,101)]:assert json.loads((ROOT/f'formulaic101_batch_{lo:03d}_{hi:03d}.json').read_text())==cards[lo-1:hi]
 receipt=json.loads((ROOT/'source_receipt.json').read_text());assert hashlib.sha256((ROOT/'paper_1601.00991v3.pdf').read_bytes()).hexdigest()==receipt['sha256']
 stats=dict(status='PASS_DOCUMENT_NUMBERING_TOKENS_AST_ROUNDTRIP_SOURCE_HASH_AND_BATCH_PARTITION_ONLY',cards=101,source_version='1601.00991v3',all_source_numeric_literals_preserved=True,all101_structurally_parsed=True,source_pages=sorted({x['source']['printed_page'] for x in cards}),industry_ids=[x['alpha_number'] for x in cards if any(i['symbol'].startswith('g_') for i in x['inputs'])],cap_ids=[x['alpha_number'] for x in cards if any(i['symbol']=='K' for i in x['inputs'])],delay0_explicit=[42,48,53,54],minmax_overload_unresolved=[x['alpha_number'] for x in cards if x['ambiguous_minmax_calls']],fractional_parameter_cards=[x['alpha_number'] for x in cards if x['fractional_windows']],output_unit_counts=dict(Counter(x['unit'] for x in cards)),operator_semantics_or_factor_values_pass=False,market_data_downloaded=False,alpha_values_computed=False,visual_checks=[{'page':15,'scope':'98–101 and first operator definitions,explicit signedpower=x^a and ts floor'}, {'page':16,'scope':'remaining operators,ADV dollar turnover,industry inputs,AppendixB heading'}],limitations='AST self-consistency and PDF extraction are not independent mathematical execution. Raw PDF and layout text are local audit evidence,not text to paste into Notion.')
 (ROOT/'transcription_checks.json').write_text(json.dumps(proof,ensure_ascii=False,indent=2)+'\n');(ROOT/'quality_receipt.json').write_text(json.dumps(stats,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in stats.items() if k!='output_unit_counts'},ensure_ascii=False))
if __name__=='__main__':main()
