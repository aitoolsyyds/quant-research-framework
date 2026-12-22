from pathlib import Path
import importlib.util,json,sys,copy
sys.dont_write_bytecode=True
A=Path(__file__).resolve().parent;D=A.parent/'D_有符号角色七项共享上下文_v32';sp=importlib.util.spec_from_file_location('A36_supp_public',D/'operating_context.py');m=importlib.util.module_from_spec(sp);sys.modules[sp.name]=m;sp.loader.exec_module(m)
x=json.loads((A/'own_artificial/fixture.json').read_text());facts=x['facts'];meta=x['meta'];meta['model_clocks']={(r['policy'],r['month']):r['at']for r in meta['model_clocks']};sid='ARTIFICIAL:AUDIT_A';outputs=[];checks=[]
def run(label,calls,mt,ff):
 count=[];r,c=m.calculate_batch(calls,mt,lambda:(count.append(1)or ff));assert len(count)==1==c['payload_loader_calls'];outputs.append(dict(case=label,rows=r,receipt=c));return r
mq=copy.deepcopy(meta);mq['report_catalog']=[r for r in mq['report_catalog']if r['dimension']=='ARQ'];fq=[copy.deepcopy(r)for r in facts if r['dimension']=='ARQ']
for r in fq:
 if r['security_id']==sid and r['reportperiod']=='2020-12-31':r['values']['rnd']=None;r['quality']['rnd']='SOURCE_MISSING'
call=m.request('ownQ4','JKP153:op_at',sid,'202104','2021-05-03T22:00:00Z');r=run('Q4_unbound_notzero',[call],mq,fq)[0];assert r['state']=='HELD'and 'Q4' in str(r['details']);checks.append('Q4_RD_missing_notzero')
ma=copy.deepcopy(meta);ma['report_catalog']=[r for r in ma['report_catalog']if r['dimension']=='ARY'];fa=[copy.deepcopy(r)for r in facts if r['dimension']=='ARY'];calls=[m.request('sup:'+s,s,sid,'202012','2021-01-04T22:00:00Z')for s in m.SPECS]
zero=copy.deepcopy(fa)
for r in zero:
 if r['security_id']==sid and r['reportperiod']=='2018-12-31':r['values']['cor']=str(-int(r['values']['opex']))
r=run('zeroLagTOTALCOST',calls,ma,zero);assert next(x for x in r if x['source_id']=='JKP-EXT251:opex_gr1')['state']=='SOURCE_NULL';checks.append('exactzero_oldcost_NULL')
old=next(r for r in fa if r['security_id']==sid and r['reportperiod']=='2019-12-31');rev=copy.deepcopy(old);rev.update(filing_day='2020-12-01',assumed_available_at='2020-12-03T22:00:00Z',locator='OWN:LATEST_BAD_EBITDA');rev['values']['ebitda']=None;rev['quality']['ebitda']='REJECTED_NONRELIANCE';r=run('latestBadRevision',calls,ma,fa+[rev]);by={x['source_id']:x for x in r};assert all(by[s]['state']=='HELD'for s in ['JKP153:op_at','JKP153:op_atl1','JKP-EXT251:ope_gr1a','JKP-EXT251:ope_gr3a']);assert all(by[s]['state']=='FINITE'for s in ['JKP153:opex_at','JKP-EXT251:opex_gr1','JKP-EXT251:opex_gr3']);assert any(ref['source_ref']['locator']=='OWN:LATEST_BAD_EBITDA'for ref in by['JKP153:op_at']['used']);checks.append('latestbad_requiredEBITDA_no_oldgoodfallback_purpose_scoped')
fm=copy.deepcopy(ma);fm['model_clocks']['MONTH_END','2020-04']='2022-01-01T22:00:00Z';r=run('futureModelClock',calls,fm,fa);assert all(x['state']=='HELD'for x in r);checks.append('all_required_futuremodel_clock_HELD')
(A/'supplement_results.json').write_text(json.dumps(dict(status='PASS',checks=checks,cases=outputs,REAL_reads=0),ensure_ascii=False,indent=2,default=str)+'\n');print('PASS',len(checks),'supplemental boundaries')
