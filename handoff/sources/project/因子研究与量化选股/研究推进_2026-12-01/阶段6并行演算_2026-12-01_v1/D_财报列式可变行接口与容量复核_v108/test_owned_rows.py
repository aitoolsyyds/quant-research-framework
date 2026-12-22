"""Check ownership using the frozen public D107 Parquet fixture."""

import hashlib
import json
import os
from pathlib import Path
import sys

from owned_rows import iter_owned_rows

HERE = Path(__file__).resolve().parent
D107 = HERE.parent / 'D_财报共享依赖列式存储校准_v107'
sys.path.insert(0, str(D107))
from fiscal_codec import Decoder, read_tables, wire


def main():
    manifest = json.loads((D107 / 'execution_code_manifest.json').read_bytes())
    members = manifest['members']
    fixture = D107 / 'artificial_v1' / 'bucket=00'
    inputs = []

    def checked(path):
        expected = members[str(path.relative_to(D107))]
        data = path.read_bytes()
        assert len(data) == expected['bytes']
        assert hashlib.sha256(data).hexdigest() == expected['sha256']
        inputs.append(expected)
        return data

    checked(D107 / 'fiscal_codec.py')
    decoder = Decoder(read_tables(fixture, checked))
    view = list(decoder.rows())

    def leaf(row, i):
        return row['used'][i]

    def version(row, i):
        return leaf(row, i)['source_ref']['used_versions'][0]

    assert leaf(view[0], 0) is leaf(view[3], 1)
    assert version(view[0], 0) is version(view[3], 1)
    baseline = [wire(row) for row in view]
    rows = iter_owned_rows(decoder)
    first = next(rows)
    assert wire(first) == baseline[0]
    assert leaf(first, 0) is not leaf(view[0], 0)
    assert leaf(first, 0) is leaf(first, 2)
    first['used'][0]['path'] = 'changed-by-caller'
    version(first, 0)['data']['empty'].append('new')
    first['details']['branches']['ARY']['used'].append({'path': 'new'})
    later = list(rows)
    assert [wire(row) for row in later] == baseline[1:]
    assert [wire(row) for row in decoder.rows()] == baseline
    assert later[0]['used'] is None and 'used' not in later[1]
    assert 'raw_numerator' not in later[0]
    second_pass = list(iter_owned_rows(decoder))
    assert [wire(row) for row in second_pass] == baseline
    assert leaf(later[2], 1) is not leaf(second_pass[3], 1)

    # A disposable decoder demonstrates the original shared-view hazard.
    unsafe = view
    version(unsafe[0], 0)['data']['empty'].append('unowned-mutation')
    assert version(unsafe[3], 1)['data']['empty'] == ['unowned-mutation']
    assert version(later[2], 1)['data']['empty'] == []
    assert version(second_pass[3], 1)['data']['empty'] == []

    result = {'status': 'PASS_ARTIFICIAL_MUTABLE_ROWS', 'pid': os.getpid(),
              'checks': ['shared_leaf_and_nested_version_reproduced', 'canonical_value_preserved',
                         'per_row_deep_isolation', 'repeat_identity_preserved_within_row',
                         'later_yields_unchanged', 'decoder_view_unchanged_by_owned_edit',
                         'null_and_missing_unchanged', 'separate_iteration_independent',
                         'unowned_mutation_reproduces_cross_row_pollution',
                         'owned_rows_survive_unowned_mutation'],
              'frozen_artificial_inputs_and_codec': inputs, 'real_parquet_payload_opens': 0,
              'old_baseline_payload_opens': 0}
    with (HERE / 'artificial_result.json').open('x') as fp:
        json.dump(result, fp, ensure_ascii=False, indent=2)
    print('D108_OWNED_ROWS', os.getpid(), len(result['checks']))


if __name__ == '__main__':
    main()
