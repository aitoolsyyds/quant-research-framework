"""Use the project's launcher, deny network in both stages and deny old roots during restoration."""
import argparse
from offline_rebuild import launch
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('action',choices=['build','verify','faults'])
    action=p.parse_args().action
    if action=='build':launch('offline_search.py',True)
    elif action=='verify':launch('offline_search_check.py',False)
    else:launch('offline_search_faults.py',True)
