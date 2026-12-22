"""Artificial contract fixtures only. No actual security, issuer, price or source row."""
import unittest
from copy import deepcopy
from action_adapter import verified_cash_case,fixed_cash_wealth
from component_units import convert_component,basis_at
SID='SHARADAR:999999991';RECV='SHARADAR:999999992';SNAP='synthetic-only'
D={a:dict(source_unit_mode=u,allowed_route=r,official_unittype=o) for a,u,r,o in [
 ('acquisitioncash','CASH','CONVERT','USD/share'),('acquisitionstock','STOCK','CONVERT','ratio'),
 ('dividend','SNAPSHOT_CASH','DIVIDEND','USD/share'),('delisted','CAP','META','USD millions'),('acquisitionby','CAP','META','USD millions'),('spinoff','RATIO','REVIEW','ratio')]}
def row(a,value='100',sid=SID):
 return dict(security_id=sid,date='2020-02-03',action=a,value=value,receiver_security_id=RECV,contra_permaticker=999999992,source_record_ordinal=10,**D[a])
def quote(sid=SID):
 return dict(security_id=sid,date='2020-02-03',snapshot_id=SNAP,close='10',closeunadj='20')
def evidence(cash=100):
 return dict(security_id=SID,economic_event_date='2020-02-04',right_components={'cash_USD':cash,'type':'cash_right'},
    nominal_cash_USD_per_event_target_share=cash,target_quote_date='2020-02-03',target_future_split_factor='2',target_close='10',target_closeunadj='20',
    cash_USD_per_snapshot_target_unit=str(cash/2),unit_check_status='PASS_SAME_SOURCE_QUOTE_FACTOR_STANDARD_SPLIT_PRODUCT_AND_NOMINAL_COMPONENT_MAPPING_ONLY',
    source_primary=dict(source_path='/synthetic/primary',source_sha256='a'*64))
def verify(e=None,**override):
 args=dict(security_id=SID,entry_date='2020-01-02',exit_date='2020-07-01',
    entry_quote=dict(security_id=SID,date='2020-01-02',open='40',snapshot_id=SNAP,price_basis='single_snapshot_split_adjusted_share_units'),
    evidence=evidence() if e is None else e,dividends=[],source_binding=dict(path='/synthetic/primary',sha256='a'*64,snapshot_id=SNAP,native_terminal=dict(security_id=SID,action='acquisitionby',date='2020-02-03',economic_event_date='2020-02-04',source_record_ordinal=10,link_status='PRIMARY_AND_NATIVE_RELATION_MATCHED')),
    target_quote=quote(),action_rows=[row('acquisitionby'),row('acquisitioncash')],dictionary=D,exceptions=[])
 args.update(override);return verified_cash_case(**args)
class Tests(unittest.TestCase):
 def test_dividends_reconcile(self):
  r=row('dividend','2');r['date']='2020-01-15'
  rows=[row('acquisitionby'),row('acquisitioncash'),r]
  with self.assertRaises(ValueError):verify(action_rows=rows)
  self.assertEqual(verify(action_rows=rows,dividends=[('2020-01-15','2')])['wealth'],'52')
  with self.assertRaises(ValueError):verify(dividends=[('2020-01-15','999')])
  r['date']='2020-02-04'
  with self.assertRaises(ValueError):verify(action_rows=rows,dividends=[('2020-02-04','2')])
 def test_actual_target_anchor_and_terminal_binding(self):
  q=quote();q['snapshot_id']='wrong'
  with self.assertRaises(ValueError):verify(target_quote=q)
  q=quote();q['date']='2020-03-01'
  with self.assertRaises(ValueError):verify(target_quote=q)
  e=evidence();e['unit_check_status']+='FAILED'
  with self.assertRaises(ValueError):verify(e)
  r=row('delisted');r['date']='2020-03-01'
  with self.assertRaises(ValueError):verify(action_rows=[row('acquisitionby'),row('acquisitioncash'),r])
 def test_native_terminal_link_and_late_dividend(self):
  e=evidence();e['economic_event_date']='2020-06-30'
  with self.assertRaises(ValueError):verify(e)
  r=row('dividend','2');r['date']='2020-02-04'
  with self.assertRaises(ValueError):verify(action_rows=[row('acquisitionby'),row('acquisitioncash'),r],dividends=[('2020-02-04','2')])
 def test_receiver_must_match_source_class(self):
  r=row('spinoff','0.5');r['receiver_security_id']=SID
  with self.assertRaises(ValueError):convert_component(r,D,quote(),quote(SID),[],[],snapshot_id=SNAP)
  r['contra_permaticker']=999999991
  with self.assertRaises(ValueError):convert_component(r,D,quote(),quote(SID),[],[],snapshot_id=SNAP)
 def test_bound_cash(self):
  r=verify();self.assertEqual(r['wealth'],'50');self.assertEqual(r['exit_date'],'2020-07-01')
 def test_primary_cash_absent_from_typed_rows(self):
  self.assertEqual(verify(action_rows=[row('acquisitionby')])['wealth'],'50')
 def test_unknown_cannot_use_default_boolean(self):
  with self.assertRaises(TypeError):fixed_cash_wealth(80,'2020-01-02','2020-03-02','2020-02-03',0,complete_cash_only=True)
 def test_explicit_evidenced_zero(self):
  self.assertEqual(verify(e=evidence(0),action_rows=[row('acquisitionby'),row('acquisitioncash','0')])['wealth'],'0')
 def test_wrong_security_or_source_or_basis(self):
  e=evidence();e['security_id']=RECV
  with self.assertRaises(ValueError):verify(e)
  with self.assertRaises(ValueError):verify(source_binding=dict(path='/synthetic/primary',sha256='b'*64,snapshot_id=SNAP))
  e=evidence();e['target_future_split_factor']='4'
  with self.assertRaises(ValueError):verify(e)
 def test_cvr_and_adjacent_rights_sticky(self):
  e=evidence();e['right_components']['CVR']='unknown'
  with self.assertRaises(ValueError):verify(e)
  with self.assertRaises(ValueError):verify(action_rows=[row('acquisitionby'),row('acquisitioncash'),row('spinoff')])
  with self.assertRaises(ValueError):verify(exceptions=[dict(security_id=SID,event_date='2020-01-02')])
 def test_component_units(self):
  r=convert_component(row('acquisitioncash'),D,quote(),None,[],[],snapshot_id=SNAP)
  self.assertEqual(r['component_value'],'50');self.assertEqual(r['full_wealth_status'],'WAIT_COMPLETE_RIGHTS_AND_FIXED_HORIZON')
  r=convert_component(row('acquisitionstock','0.5'),D,quote(),quote(RECV),[],[],snapshot_id=SNAP)
  self.assertEqual(r['component_value'],'0.5')
 def test_spinoff_is_stock_component(self):
  r=convert_component(row('spinoff','0.5'),D,quote(),quote(RECV),[],[],snapshot_id=SNAP)
  self.assertEqual(r['component_kind'],'distributed_stock_entitlement');self.assertEqual(r['component_value'],'0.5')
 def test_no_future_or_split_crossing_basis(self):
  q=quote();q['date']='2020-02-04'
  with self.assertRaises(ValueError):basis_at(SID,'2020-02-03',q,[],SNAP)
  q['date']='2020-01-31'
  with self.assertRaises(ValueError):basis_at(SID,'2020-02-03',q,[dict(date='2020-02-03',action='split')],SNAP)
if __name__=='__main__':unittest.main(verbosity=2)
