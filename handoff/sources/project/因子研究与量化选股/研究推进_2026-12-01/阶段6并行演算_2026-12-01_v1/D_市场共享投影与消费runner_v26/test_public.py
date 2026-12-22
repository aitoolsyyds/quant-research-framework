"""Only generated/public fixtures. No actual Parquet body or target pool opens."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import datetime,date,timezone
from fractions import Fraction
import tempfile,json,copy,hashlib,unittest
import pyarrow as pa,pyarrow.parquet as pq
from footer_only import inspect
from gate import check_receipt,GateError
from projection import Counted,Meter,BudgetError,retain_monthly
from spool import Spool,UncertainRead,atomic_json
from status_policy import classify,STRICT,FINITE_PROPOSAL,policy_document
from consumers import monthly_outputs,tail_rows,beta_endpoint,K
HERE=Path(__file__).resolve().parent
CLOCK=datetime(2021,1,4,21,tzinfo=timezone.utc)
NOW=datetime(2020,12,31,21,tzinfo=timezone.utc)

def row(native=1,month='2020-12',age=20,ret=.01):
    return {'permaticker':native,'month':month,'vendor_observed_month_count':age,'vendor_history_origin':date(2010,1,4),'vendor_left_censored':False,'last_observed_date':date(2020,12,31),'last_observed_closeunadj':10.,'nominal_price_quality_ready':True,'monthly_price_index_return_last_observed':ret,'monthly_return_status':0,'endpoint_source_row_id':7,'previous_month_endpoint_source_row_id':6,'endpoint_typed_bucket_physical_ordinal':9,'endpoint_field_issue_mask':0,'assumed_available_at':NOW,'v16_bucket':0,'v16_file_ordinal':native}
def daily(v=-.1,code=0,ordinal=0):return {'price_index_return':v,'return_status':code,'assumed_available_at':NOW,'field_issue_mask':0,'v16_bucket':0,'v16_file_ordinal':ordinal}
class Public(unittest.TestCase):
    def test_footer_exact(self):
        with tempfile.TemporaryDirectory(dir=HERE)as d:
            p=Path(d)/'x.parquet';pq.write_table(pa.table({'a':range(100),'b':['x'*500]*100}),p,row_group_size=25)
            x=inspect(p,['a']);self.assertEqual(x['rows'],100);self.assertEqual(len(x['row_groups']),4)
            self.assertEqual(x['source_footer_bytes_read'],sum(b-a for a,b in x['source_metadata_read_ranges']))
            for a,b in x['source_metadata_read_ranges']:self.assertTrue(b<=4 or a>=x['footer_start'])
            self.assertEqual(x['column_page_bytes_read'],0)
    def receipt(self):
        c=json.loads((HERE/'run_contract.json').read_text());r={k:copy.deepcopy(c[k])for k in ['source_ids','versions','purpose','target','columns','budgets']}
        r.update(status='CONTROLLER_ADOPT_D26_SHARED_PROJECTION_AND_NATIVE_CONSUMPTION',contract_sha256='fixture',policy=STRICT,effective_versions=c['effective_versions_by_policy'][STRICT],math_adoption=True,budget_adoption=True,native_roles_adoption=True,implementation_pins=[{'path':x}for x in c['implementation_files']]);return c,r
    def test_gate_each_boundary(self):
        c,r=self.receipt();self.assertEqual(check_receipt(r,c,'fixture'),STRICT)
        for field,bad in [('status','PREPARATION_ONLY'),('purpose','effects'),('policy','UNKNOWN'),('budget_adoption',False),('math_adoption',False),('native_roles_adoption',False),('effective_versions',{}),('implementation_pins',[]),('contract_sha256','bad')]:
            with self.subTest(field=field):
                rr=copy.deepcopy(r);rr[field]=bad
                with self.assertRaises(GateError):check_receipt(rr,c,'fixture')
    def test_actual_old_receipt_denied_before_payload(self):
        from gate import preflight,sha
        from unittest.mock import patch
        c=json.loads((HERE/'run_contract.json').read_text());old=json.loads(Path(c['v16_contract']).read_text());r=old['authority']['path']
        real_open=Path.open;calls=[]
        def guarded_open(path,*args,**kwargs):
            if str(path).endswith('.parquet'):calls.append(str(path));raise AssertionError('PAYLOAD_OPEN_FORBIDDEN')
            return real_open(path,*args,**kwargs)
        with patch.object(Path,'open',guarded_open),patch('pyarrow.parquet.read_table',side_effect=AssertionError('PAYLOAD_DECODE_FORBIDDEN')):
            with self.assertRaisesRegex(GateError,'NOT_EXPLICIT_D26'):preflight(r,sha(r))
        self.assertEqual(calls,[])
    def test_counted_projection(self):
        with tempfile.TemporaryDirectory(dir=HERE)as d:
            p=Path(d)/'x.parquet';pq.write_table(pa.table({'a':range(20),'b':[float(x)for x in range(20)]}),p,row_group_size=10)
            m=Meter(100000,{'x':100000})
            with Counted(p,m,'x')as f:t=pq.ParquetFile(f,pre_buffer=False).read_row_group(1,columns=['a'],use_threads=False)
            self.assertEqual(t['a'].to_pylist(),list(range(10,20)));self.assertEqual(m.total,sum(e[2]for e in m.events));self.assertEqual(t.column_names,['a'])
            small=Meter(2,{'x':2})
            with Counted(p,small,'x')as f:
                with self.assertRaises(BudgetError):f.read(3)
                self.assertEqual(f.tell(),0)
    def test_atomic_recovery(self):
        with tempfile.TemporaryDirectory(dir=HERE)as d:
            s=Spool(d);source={'path':'fixture','RG':0};stage=s.begin('a',source);(stage/'x').write_bytes(b'correct')
            with self.assertRaises(UncertainRead):s.existing('a',source)
            r=s.commit('a',source,{'read':1});self.assertEqual(s.existing('a',source),r)
            (Path(d)/'a/x').write_bytes(b'changed')
            with self.assertRaises(ValueError):s.existing('a',source)
        with tempfile.TemporaryDirectory(dir=HERE)as d:
            s=Spool(d);source={'RG':1};stage=s.begin('b',source);f=stage/'x';f.write_bytes(b'ok')
            from spool import pin
            atomic_json(stage/'receipt.json',{'source':source,'files':[pin(f)],'details':{'read':1}})
            self.assertEqual(s.existing('b',source)['details']['read'],1);self.assertTrue((Path(d)/'b').is_dir())
    def test_all_state_codes(self):
        for kind,n in [('daily',8),('monthly',7)]:
            for code in range(n):
                value=.1 if code==0 else None
                self.assertEqual(classify(value,code,NOW,CLOCK,kind,STRICT).state,'VALID'if code==0 else'HELD')
                self.assertEqual(classify(value,code,NOW,CLOCK,kind,FINITE_PROPOSAL).state,'VALID'if code==0 else'EXCLUDED_NATIVE_DOMAIN')
        self.assertEqual(classify(None,0,NOW,CLOCK,'daily').state,'HELD')
        self.assertEqual(classify(.1,1,NOW,CLOCK,'daily',FINITE_PROPOSAL).reason,'REJECTED_CODE_VALUE_CONTRADICTION')
        self.assertEqual(classify(None,99,NOW,CLOCK,'daily',FINITE_PROPOSAL).state,'HELD')
        self.assertEqual(classify(.1,0,None,CLOCK,'daily').state,'HELD')
        self.assertEqual(classify(.1,0,NOW,CLOCK,'daily',quality_mask=64).state,'VALID')
        self.assertEqual(classify(.1,0,NOW,CLOCK,'daily',quality_mask=800).state,'HELD')
    def test_full_fam_reference(self):
        rows=[row(n,f'2020-{m:02}',20+n,.01)for n in range(1,21)for m in range(6,13)];targets=list(range(1,21))
        age,diag,fam=monthly_outputs(rows,targets,'2020-12',CLOCK,STRICT)
        self.assertEqual(len(age),20);self.assertEqual(len(diag),3);self.assertEqual({z['rank_reference_n']for z in fam if 'rank_reference_n'in z},{20})
        finite=[z for z in fam if z['value']is not None];self.assertEqual(len(finite),4)
        for z in finite:self.assertAlmostEqual(z['value'],float(Fraction(101,100)**5-1),places=14)
        rows[1]['monthly_return_status']=1;rows[1]['monthly_price_index_return_last_observed']=None
        _,_,f=monthly_outputs(rows,targets,'2020-12',CLOCK,STRICT)
        self.assertEqual(next(z for z in f if z['permaticker']==1)['status'],'LAG_MISSING_FILTERED_OR_UNKNOWN_RETURN')
        self.assertEqual(next(z for z in f if z['permaticker']==1)['return_states'][0]['state'],'VALID')
        self.assertEqual(next(z for z in f if z['permaticker']==1)['rank_reference_n'],20)
        rows[6]['nominal_price_quality_ready']=False
        _,_,f=monthly_outputs(rows,targets,'2020-12',CLOCK,STRICT)
        self.assertTrue(any(z['status']=='HELD_INCOMPLETE_ENDPOINT_RANK_REFERENCE'for z in f))
    def test_age_and_clock(self):
        r=row();r['vendor_history_origin']=date(1997,12,31);r['vendor_left_censored']=True
        age,_,_=monthly_outputs([r],[1],'2020-12',CLOCK,STRICT);self.assertIsNone(age[0]['value'])
        r['vendor_observed_month_count']=True
        with self.assertRaises(ValueError):monthly_outputs([r],[1],'2020-12',CLOCK,STRICT)
        r=row();r['assumed_available_at']=datetime(2022,1,1,tzinfo=timezone.utc)
        with self.assertRaises(ValueError):monthly_outputs([r],[1],'2020-12',CLOCK,STRICT)
    def test_market_scope_no_target_filter(self):
        rows=[daily(-2,ordinal=1),daily(-1,ordinal=2),daily(None,code=1,ordinal=3)]
        a=tail_rows(rows,CLOCK,STRICT);self.assertEqual(a['population_rows'],3);self.assertEqual(a['held_count'],1);self.assertEqual(a['status'],'HELD_INCOMPLETE_REFERENCE')
        b=tail_rows(rows,CLOCK,FINITE_PROPOSAL);self.assertEqual(b['population_rows'],3);self.assertEqual(b['cutoff'],-2);self.assertEqual(float(b['value']),0);self.assertEqual(b['counts']['EXCLUDED_NATIVE_DOMAIN:FIRST_OBSERVATION_OR_NO_PREVIOUS_CLASS_ROW'],1)
        c=tail_rows([daily(-2),daily(-2)],CLOCK,STRICT);self.assertEqual(c['n'],2)
        self.assertEqual(tail_rows([daily(0)],CLOCK,STRICT)['status'],'HELD_SOURCE_LOG_ZERO_CUTOFF')
        self.assertEqual(tail_rows([daily(.1)],CLOCK,STRICT)['status'],'FINITE_DECIMAL_MATHEMATICAL_TAIL')
        with self.assertRaises(ValueError):tail_rows(rows,CLOCK,STRICT,max_rows=2)
    def test_beta_observed_window(self):
        rows=[];tail={}
        for i in range(121):
            year=2010+i//12;month=f'{year}-{i%12+1:02}'
            rows.append(row(month=month,ret=2.*i+1));tail[month]={'value':str(i),'status':'FINITE_FIXTURE','latest_input_assumed_available_at':NOW.isoformat()}
        z=beta_endpoint(rows,tail,CLOCK,STRICT);self.assertEqual(z['value'],2.);self.assertEqual(z['intercept'],1.);self.assertEqual(z['window_observed_rows'],120)
        # Unknown in discarded oldest row must not contaminate last120.
        rows[0]['monthly_return_status']=1;rows[0]['monthly_price_index_return_last_observed']=None
        self.assertEqual(beta_endpoint(rows,tail,CLOCK,STRICT)['value'],2.)
        rows[-1]['monthly_return_status']=1;rows[-1]['monthly_price_index_return_last_observed']=None
        self.assertEqual(beta_endpoint(rows,tail,CLOCK,STRICT)['status'],'HELD_WINDOW_DEPENDENCY')
        z=beta_endpoint(rows,tail,CLOCK,FINITE_PROPOSAL);self.assertEqual(z['valid_pairs'],119);self.assertEqual(z['window_observed_rows'],120);self.assertEqual(z['value'],2.)
        self.assertTrue(z['definition_version'].endswith('_v2'))
    def test_ledger_and_daily_denial(self):
        from io_ledger import Ledger,TransferLimit
        with tempfile.TemporaryDirectory(dir=HERE)as d:
            d=Path(d);payload=d/'ok.parquet';dailyfile=d/'daily.parquet'
            pq.write_table(pa.table({'a':range(10)}),payload);dailyfile.write_bytes(b'fake')
            ledger=Ledger(100000,d,[payload],d/'run')
            with ledger:
                with self.assertRaises(TransferLimit):payload.open('rb')
                ledger.authorized=True
                with self.assertRaises(TransferLimit):dailyfile.open('rb')
                with payload.open('rb')as f:t=pq.read_table(f,columns=['a'],use_threads=False)
                self.assertEqual(t.num_rows,10)
                with (d/'x.json').open('w')as f:f.write('123')
            self.assertEqual(ledger.total,sum(ledger.counts.values()));self.assertGreater(ledger.total,payload.stat().st_size)
    def test_projected_schema_commit_and_resume(self):
        from projection import project_all
        from unittest.mock import patch
        with tempfile.TemporaryDirectory(dir=HERE)as d:
            d=Path(d);source=d/'source.parquet';contract=json.loads((HERE/'run_contract.json').read_text());columns=contract['columns']['monthly']
            schema=pa.schema([('permaticker',pa.int64()),('month',pa.string()),('vendor_observed_month_count',pa.int16()),('vendor_history_origin',pa.date32()),('vendor_left_censored',pa.bool_()),('last_observed_date',pa.date32()),('last_observed_closeunadj',pa.float64()),('nominal_price_quality_ready',pa.bool_()),('monthly_price_index_return_last_observed',pa.float64()),('monthly_return_status',pa.uint8()),('endpoint_source_row_id',pa.int64()),('previous_month_endpoint_source_row_id',pa.int64()),('endpoint_typed_bucket_physical_ordinal',pa.int64()),('endpoint_field_issue_mask',pa.uint16()),('assumed_available_at',pa.timestamp('ns',tz='UTC'))])
            pq.write_table(pa.Table.from_pylist([row(month=f'2020-{m:02}')for m in [10,11,12]],schema=schema),source,row_group_size=2)
            part=inspect(source,columns);part.update(kind='monthly',bucket=0,columns=columns,existing_checksum='artificial')
            result=project_all({'parts':[part]},d/'run',[1],contract)
            self.assertEqual(result['physical_rows'],3);self.assertEqual(result['source_RG_reads'],2)
            ordinals=[]
            for item in result['parts']:
                t=pq.read_table(d/'run/spool'/item['key']/'data.parquet');ordinals+=t['v16_file_ordinal'].to_pylist()
                self.assertEqual(str(t.schema.field('v16_bucket').type),'uint8');self.assertEqual(str(t.schema.field('v16_file_ordinal').type),'uint64')
                self.assertEqual(len(item['column_transfer_bytes']),15)
            self.assertEqual(ordinals,[0,1,2])
            with patch('projection.Counted',side_effect=AssertionError('NO_SOURCE_REOPEN_ON_RESUME')):
                again=project_all({'parts':[part]},d/'run',[1],contract)
            self.assertEqual(again['actual_read_bytes'],result['actual_read_bytes'])
    def test_monthly_native_status(self):
        r=row();r.update(vendor_history_origin=date(1997,12,31),vendor_left_censored=True)
        a,_,_=monthly_outputs([r],[1],'2020-12',CLOCK,STRICT)
        self.assertEqual(a[0]['status'],'NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED')
        self.assertNotIn('SOURCE_STYLE',a[0]['status'])
    def test_retention_locator(self):
        rows=[row(n,f'{2000+i//12}-{i%12+1:02}')for n in [1,107345,999]for i in range(150)]
        t=retain_monthly(pa.Table.from_pylist(rows),[1],'2012-06');out=t.to_pylist();self.assertEqual(len(out),121)
        self.assertEqual(sum(r['permaticker']==1 for r in out),120);self.assertEqual(sum(r['permaticker']==107345 for r in out),1)
        self.assertTrue(all(r['v16_file_ordinal']in [1,107345]for r in out))
if __name__=='__main__':
    suite=unittest.defaultTestLoader.loadTestsFromTestCase(Public);result=unittest.TextTestRunner(verbosity=2).run(suite)
    atomic_json(HERE/'public_test_result.json',{'status':'PASS'if result.wasSuccessful()else'FAIL','tests':result.testsRun,'failures':len(result.failures),'errors':len(result.errors),'real_source_body_reads':0,'real_source_column_pages':0,'notes':'All source/data opens in this test target generated TemporaryDirectory fixtures. Pure receipt object probes are not actual Stage5 allow proof.'})
    sys.exit(0 if result.wasSuccessful()else 1)
