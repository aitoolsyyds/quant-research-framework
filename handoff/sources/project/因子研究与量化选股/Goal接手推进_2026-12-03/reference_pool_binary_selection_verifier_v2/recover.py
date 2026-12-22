import sys
phase,task=sys.argv[1:]
if (phase,task)==('tests','reference_pool.binary_selection.tests_v2'):
 from tests import main
 main()
else:
 assert(phase,task)==('check','reference_pool.binary_selection.verify_v2')
 from verify import main
 import json
 r=main();print(json.dumps(dict(status=r['status'],csv=r['whole_csv_sources'],scanned=r['full_csv_records_scanned'],raw_actions=r['all_raw_nine_ticker_actions'],qualification_changes=0)))
