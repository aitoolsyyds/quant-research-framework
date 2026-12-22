"""Q17 regression controls with synthetic records, no live fetch."""
from center import guard
from insider_price_filings import OwnershipXML,match,shape,parse,decode,PK
from insider_price_raw_audit import xml_day
from insider_nature_pattern import scan
from decimal import Decimal
import io,zipfile
def run():
    guard()
    if not __debug__:raise RuntimeError("run without -O")
    class Buffer:
        def __init__(self,buf):self.buf=buf
        def read_bytes(self):return self.buf
    def reject(fn):
        try:fn()
        except ValueError:return
        raise AssertionError('did not reject')
    acc='0000000001-22-000001'
    header=f'ACCESSION NUMBER: {acc}\nFILED AS OF DATE: 20220202\n<ACCEPTANCE-DATETIME>20220202155600\n'
    node="""<derivativeTransaction><securityTitle><value>Option</value></securityTitle>
    <transactionCoding><transactionCode>P</transactionCode></transactionCoding>
    <transactionDate><value>2022-01-31</value></transactionDate>
    <conversionOrExercisePrice><value>11</value></conversionOrExercisePrice>
    <transactionAmounts><transactionPricePerShare><value>0</value><footnoteId id="F1"/></transactionPricePerShare>
    <transactionShares><value>10</value></transactionShares><transactionAcquiredDisposedCode><value>A</value></transactionAcquiredDisposedCode></transactionAmounts>
    <postTransactionAmounts><sharesOwnedFollowingTransaction><value>20</value></sharesOwnedFollowingTransaction></postTransactionAmounts>
    <ownershipNature><directOrIndirectOwnership><value>D</value></directOrIndirectOwnership></ownershipNature></derivativeTransaction>"""
    def sample(nodes):
        return Buffer((header+"""<ownershipDocument><documentType>4</documentType><issuer><issuerCik>01</issuerCik>
    <issuerTradingSymbol>ABC</issuerTradingSymbol></issuer><reportingOwner><reportingOwnerId><rptOwnerCik>02</rptOwnerCik>
    </reportingOwnerId></reportingOwner><derivativeTable>"""+nodes+"""</derivativeTable><footnotes><footnote id="F1">Note</footnote>
    </footnotes></ownershipDocument><!DOCTYPE html>""").encode())
    r=dict(formtype='4',ticker='ABC',rownum='1',issuer='01',reporter='02',acc=acc,branch='DERIV_TRANS',title='Option',ownername='a',
           code='P',kind='DA',qty=Decimal('10'),balance='20',directness='D',tnote='F1',enote='',vendor_value='110',vendor_qty='10',
           vendor_day='2022-01-31',trade_day='2022-01-31',date='2022-02-02',q='2022q1',sk='99',category='TRADE',reason='EXERCISE_EXACT',
           price_state='ZERO',price='0.0',exercise='11.0',vendor_price='11',vendor_exercise='11',nature='Trust',vendor_nature='',vendor_title='Option',sec_total='')
    def exercise(nodes,row=r):
        src=sample(nodes);xml=OwnershipXML(src)
        return match(row,*parse(src,acc),*decode(xml,acc))
    x=exercise(node)
    assert x['vendor_trade']=='UNEXPLAINED' and x['vendor_vs_exercise']=='EXACT' and x['transaction_note']['same']
    assert x['nature_equal']==False and x['product_exercise']=='EQUAL_ABS' and x['product_trade']=='OTHER'
    assert exercise(node.replace('<value>0</value>',''))['vendor_trade']=='SOURCE_EMPTY'
    assert exercise(node.replace('<value>0</value>','<value>0.0125</value>'),dict(r,vendor_price='0.013'))['vendor_trade']=='COMPATIBLE'
    assert exercise(node.replace('id="F1"','id="F3"'))['unresolved']==['F3']
    reject(lambda:exercise(node+node.replace('<value>0</value>','<value>12</value>')))
    reject(lambda:exercise(node,dict(r,reporter='03')))
    reject(lambda:exercise(node,dict(r,qty=Decimal('3'))))
    reject(lambda:OwnershipXML(sample('<!ENTITY bad>')))
    reject(lambda:OwnershipXML(sample('<!DOCTYPE sample>')))
    reject(lambda:OwnershipXML(Buffer(sample(node).buf*2)))
    for a,b,label in [(['','X'],['X',''],'PACKED_PATTERN_ONLY'),(['Y','X'],['X','Y'],'SAME_MULTISET'),(['','X'],['','X'],'EXACT'),(['','X'],['Y',''],'OTHER_DIFFERENCE')]:
        assert shape([dict(xml_nature=x,sec_nature=y) for x,y in zip(a,b)],'nature')==label
    assert shape([dict(xml_price='0',sec_price='')],'price')=='OTHER_DIFFERENCE'
    
    assert xml_day('2018-06-18-06:00')=='2018-06-18' and xml_day('2018-09-10Z')=='2018-09-10'
    reject(lambda:xml_day('2018-06-18+14:01'))
    reject(lambda:xml_day('2018-02-30'))
    buf=io.BytesIO()
    with zipfile.ZipFile(buf,'w') as z:
     z.writestr('DERIV_TRANS.tsv','ACCESSION_NUMBER\tDERIV_TRANS_SK\tDIRECT_INDIRECT_OWNERSHIP\tNATURE_OF_OWNERSHIP\n'+
              'a\t10\tI\t\na\t9\tD\tTrust\nb\t10\tI\tTrust\nb\t9\tD\t\nc\t1\tD\t\nd\t2\tZ\t\n')
    with zipfile.ZipFile(buf) as z:
     assert scan(z,'DERIV_TRANS')=={'a':(2,1,1,0,True),'b':(2,0,0,0,False),'c':(1,0,0,0,False),'d':(1,0,0,1,False)}
    print('passed XML, date, price and ordering controls')
if __name__=='__main__':run()
