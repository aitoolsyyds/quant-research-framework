from pathlib import Path
import importlib.util,json,datetime,copy,sys
HERE=Path(__file__).resolve().parent;sys.path.insert(0,str(HERE))
import oracle_adapter as oracle
p=HERE.parent/'other6_native_27_2024_v1/entry.py';s=importlib.util.spec_from_file_location('_real_special_binding',p);entry=importlib.util.module_from_spec(s);s.loader.exec_module(entry);runner,_=entry.bind();passed=[]
def row(n,ns):return dict(date=datetime.date(2024,12,31),source_row_id=1024,native_security_id=n,source_namespace_id=ns,published_at=None,available_at=None)
def rejects(label,fn):
 try:fn()
 except (ValueError,AssertionError):passed.append(label);return
 raise AssertionError('INVALID_NAMESPACE_CASE_ACCEPTED:'+label)
for n in [641563,641950,123456]:
 ns=2 if n in {641563,641950} else 1;q=row(n,ns);assert runner.raw_by_date([q],n,{'mode':'prepared_real'},{});passed.append('producer_valid_'+str(n));rejects('producer_wrong_namespace_'+str(n),lambda n=n,ns=ns:runner.raw_by_date([row(n,3-ns)],n,{'mode':'prepared_real'},{}))
rejects('producer_wrong_native',lambda:runner.raw_by_date([row(641950,2)],641563,{'mode':'prepared_real'},{}));rejects('producer_duplicate',lambda:runner.raw_by_date([row(641563,2),row(641563,2)],641563,{'mode':'prepared_real'},{}));q=row(641563,2);q['available_at']=datetime.datetime.now(datetime.timezone.utc);rejects('producer_actual_clock',lambda:runner.raw_by_date([q],641563,{'mode':'prepared_real'},{}))
proj=json.loads((HERE.parent/'other6_full_history_preparation_v1/other39-daily6.27.2024/execution_v1/PROJECTION.json').read_bytes());physical=proj['physical']['641563'];day=next(iter(physical['rows']));pos=next(i for i,c in enumerate(proj['calendar']) if c['date']==day)
for n in [641563,641950,123456]:
 ns=2 if n in {641563,641950} else 1;rows=copy.deepcopy(physical['rows']);rows[day]['native_security_id']=n;rows[day]['source_namespace_id']=ns;leaf=oracle.Leaves(n,proj['calendar'],rows,True,'2026-01-01T00:00:00+00:00',physical['input_manifest_sha256']);leaf.get(pos,'open');passed.append('oracle_valid_'+str(n));rows[day]['source_namespace_id']=3-ns;leaf=oracle.Leaves(n,proj['calendar'],rows,True,'2026-01-01T00:00:00+00:00',physical['input_manifest_sha256']);rejects('oracle_wrong_namespace_'+str(n),lambda leaf=leaf:leaf.get(pos,'open'))
(HERE/'NAMESPACE_TEST.json').write_text(json.dumps(dict(status='EXACT_TWO_NATIVE_NAMESPACE_POSITIVE_AND_NEGATIVE_CASES_PASSED',cases=passed,count=len(passed),production_formula_changed=False,oracle_formula_changed=False,effects=False),indent=2)+'\n');print(len(passed))
