"""Field-only public issuer material. Independent of vendor rights and market data."""
from issuer_v1.payments import *
from issuer_v1.view import page
from html.parser import HTMLParser
from urllib.parse import urlparse
from leaf02 import release,checked,SCOPES
import argparse
PUBLIC='issuer_v1'
MATCH='issuer_pair_v1'
for name,permitted in ((PUBLIC,('filing_class_observation','issuer_action_dates','filing_timestamp_reconciliation')),
                       (MATCH,('personal_action_date_reconciliation','historical_data_quality'))):
    require(SCOPES.setdefault(name,permitted)==permitted,'scope collision')
LIMITS=dict(historical_signal=False,current_signal=False,rank=False,holdings=False,orders=False,automated_update=False,
    redistribution=False,entitlement_confirmed=False,signal_available_at=None,complete_exit_register=None)
def fixed(src):
    for name in ('issuer_v1/publish.py','issuer_v1/view.py','issuer_v1/payments.py','issuer_v1/covers.py','issuer_v1/notes.py',
                 'issuer_v1/capture.py','edgar02.py','source02.py','leaf02.py','handoff.py'):
        src.code(name)
    folder=PROJECT/'05_数据与运行支撑/项目地图'
    src.pin(folder/'MVP执行清单.md','b0d660e37cbf491e583b1eb47542429da518756c4d18a7222d40d14f21bbeb2f')
    src.pin(folder/'MVP需求与验收.md','9c8ab1399ae2034995f382a0985a4a51ead96eb4ab519b43d4b18ed36fb7e632')
    src.pin(MVP/'Framework/01-scope-v1.md','7e4d4c9d53c273c3e95dece92952bbd9590350e05e3a9d12581205b122494fe6')
class CheckHTML(HTMLParser):
    def __init__(self):
        super().__init__()
        self.links=[]
        self.tags=Counter()
        self.ids=set()
    def handle_starttag(self,tag,attrs):
        self.tags[tag]+=1
        a=dict(attrs)
        require(not set(a).intersection(('src','srcset','action','background','ping')) and not any(k.startswith('on') for k in a),'active content')
        require(tag not in ('script','object','form','embed','iframe','link','audio','video','base','svg'),'active document')
        if 'id' in a:
            require(a['id'] not in self.ids,'duplicate HTML id')
            self.ids.add(a['id'])
        if tag=='a':
            dest=a['href']
            if not dest.startswith('#') and dest not in ('manifest.json','filings.json','actions.json'):
                parsed=urlparse(dest)
                require(parsed.scheme=='https' and parsed.netloc in ('www.sec.gov','news.microsoft.com','investor.apple.com')
                    and a['referrerpolicy']=='no-referrer' and a['rel']=='noopener noreferrer','unapproved link')
            self.links.append(dest)
def validate(f,e):
    require(len(f)==10 and len(e)==11 and len({r['accession'] for r in f})==10,'page selection')
    require(Counter(r['symbol'] for r in f)=={'MSFT':5,'AAPL':5} and sum(r['other_note_contexts'] for r in f)==63
        and sum(r['same_symbol_notes'] for r in f)==15 and sum(r['original_check']['scope']=='local_inline_xbrl' for r in f)==4,'title counts')
    require(all(r['symbol']=='AAPL' if r['archive_period_differs'] else r['symbol']=='MSFT' for r in f),'period boundaries')
    require([r['accession'] for r in f if r['filing_date_conflict']]==['0001564590-20-034944'],'filing difference')
    diffs=[abs(r['archive_minus_acceptance_seconds']) for r in f]
    require((min(diffs),max(diffs))==(2,25),'archive precision')
    require(all(r['first_public_at'] is r['first_local_at'] is r['signal_available_at'] is None and not r['eligible'] and
             r['security_membership_interval'] is None and r['independent_listing_id'] is None for r in f),'unproven eligibility')
    require(all(r['execution_confirmed'] is r['first_historical_receipt'] is r['first_public_at'] is r['signal_available_at'] is None for r in e),'cash purpose')
    require(Counter((r['symbol'],r['kind'],bool(r.get('issuer_ex_date'))) for r in e)=={('MSFT','cash',True):5,('AAPL','cash',False):5,('AAPL','split',False):1},'event count')
    apple,ms=[only((r for r in e if r['symbol']==s and r['declared']<'2020-10-31' and r['record']>'2020-10-30'),'pending plan') for s in ('AAPL','MSFT')]
    require((apple['record'],apple['payable'],ms['issuer_ex_date'],ms['record'],ms['payable'])==
            ('2020-11-09','2020-11-12','2020-11-18','2020-11-19','2020-12-10'),'window explanation')
    html=page(f,e)
    check=CheckHTML()
    check.feed(html.decode())
    check.close()
    require(check.tags['table']==3 and check.tags['tr']==23 and check.tags['td']==150 and not (set(s[1:] for s in check.links if s.startswith('#'))-check.ids),'page rows')
    require(all(r['index'] in check.links and r['source'] in check.links for r in f) and all(r['source'] in check.links for r in e),'source links')
    return html
def material():
    src=Sources()
    fixed(src)
    f=covers(src)
    e=public_events(src)
    html=validate(f,e)
    files={'filings.json':encode(dict(schema='02-issuer-filings/1',records=f,limits=LIMITS)),
           'actions.json':encode(dict(schema='02-issuer-announcements/1',records=e,limits=LIMITS)),
           'index.html':html}
    info=dict(version='02-public-issuer-20261222-v1',scope='Two predeclared issuers. SEC submissions from 2019Q4 to 2020Q4 and scheduled events through the November review. No stock eligibility.',
        rights='Local inspection of public factual fields only. No redistribution or account access.',grade='C',
        archive_only=True,cutoff_for_research='2020-11-27',future_dates_are_schedule_only=True,independent_performance_evidence=False,
        original_documents_local=4,rendered_covers_only=6,sec_index_checks=10,other_note_contexts=63,same_symbol_notes=15,
        filing_date_differences=1,period_end_differences=5,cash=10,issuer_ex_dates=5,split=1,limits=LIMITS,
        unverified=['historical full eligibility','permanent security crosswalk','issuer ex date AAPL','actual receipt of cash',
               'entitlement or exit proceeds','public time','historical local receipt','point-in-time event version','method utility'])
    return src,files,info
def main():
    storage()
    parser=argparse.ArgumentParser()
    parser.add_argument('--publish',action='store_true')
    args=parser.parse_args()
    src,files,summary=material()
    if args.publish:
        ptr,state=release(PUBLIC,src,files,summary)
        print(state,ptr)
    else: print('offline check',summary['sec_index_checks'],summary['cash'],summary['split'],len(src.pins),{k:len(v) for k,v in files.items()})
if __name__=='__main__':main()
