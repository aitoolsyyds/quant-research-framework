"""Independent standard-library check of saved internal batches, without importing framework."""
import argparse
import csv
import hashlib
from itertools import groupby
import json
import math
from pathlib import Path


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main(run):
    summary = json.loads((run / 'summary.json').read_text())
    seen = set()
    result = []
    for path in sorted(run.glob('*/manifest.json')):
        meta = json.loads(path.read_text())
        assert meta['batch_id'] not in seen
        seen.add(meta['batch_id'])
        assert not meta['production_deliverable'] and meta['signal_available_at'] is None
        assert meta['eligible_count'] is None and meta['universe_version'] is None
        for name, value in meta['files'].items():
            assert digest(path.parent / name) == value
        with (path.parent / 'internal_scores.csv').open() as f:
            reader = csv.DictReader(f)
            assert reader.fieldnames == ['security_id', 'yyyymm', 'score']
            scores = list(reader)
        with (path.parent / 'factor_quality.csv').open() as f:
            quality = list(csv.DictReader(f))
        eligible_for_internal_rank = [r for r in quality if r['quality_valid'] == 'True']
        assert len(quality) == meta['input_row_count']
        assert len(scores) == len(eligible_for_internal_rank) == meta['quality_valid_count']
        assert len(quality) - len(scores) == meta['excluded_count']
        expected = {}
        n = len(eligible_for_internal_rank)
        rank = 1
        for value, group in groupby(sorted(eligible_for_internal_rank, key=lambda r:float(r['oriented_value'])),
                                    key=lambda r:float(r['oriented_value'])):
            tied = list(group)
            average_percentile = (rank + (rank + len(tied) - 1)) / (2 * n)
            for row in tied:
                expected[row['security_id']] = average_percentile
                assert math.isclose(float(row['oriented_value']), float(row['raw_value']) * meta['definition']['direction'],
                                    rel_tol=1e-14, abs_tol=1e-14)
            rank += len(tied)
        assert len(expected) == len(scores)
        for row in scores:
            assert int(row['yyyymm']) == meta['yyyymm']
            assert math.isclose(float(row['score']), expected.pop(row['security_id']), rel_tol=0, abs_tol=1e-14)
        assert not expected
        result.append({'batch_id':meta['batch_id'], 'source_rows':len(quality), 'independently_checked_scores':n})
    assert len(result) == len(summary['batches'])
    report = {'status':'PASS_internal_export_only', 'run':str(run.resolve()),
              'framework_matches_run':digest(Path(__file__).with_name('framework.py')) == summary['provenance']['framework_sha256'],
              'batches':result}
    assert report['framework_matches_run']
    (run / 'independent_readback.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({'batches':len(result),'scores':sum(v['independently_checked_scores'] for v in result)},ensure_ascii=False))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('run',type=Path)
    main(parser.parse_args().run)
