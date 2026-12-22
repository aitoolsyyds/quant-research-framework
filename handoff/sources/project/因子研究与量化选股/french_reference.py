"""Summarize French's published U.S. momentum portfolios, 2000–2024."""
import argparse
import csv
import hashlib
from pathlib import Path
from statistics import mean
from zipfile import ZipFile

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("archive", type=Path)
args = parser.parse_args()

with ZipFile(args.archive) as archive:
    [member] = archive.namelist()
    lines = archive.read(member).decode("utf-8-sig").splitlines()

heading = next(i for i, line in enumerate(lines) if line.strip() == "Value Weight Returns -- Monthly")
header, *data = csv.reader(lines[heading + 1:])
assert header[1].strip() == "Lo PRIOR" and header[-1].strip() == "Hi PRIOR"
monthly = {}
for row in data:
    if not row or len(row[0].strip()) != 6 or not row[0].strip().isdigit():
        break
    period = int(row[0])
    if 200001 <= period <= 202412:
        assert period not in monthly
        values = [float(value) for value in row[1:]]
        assert len(values) == 10 and not {-99.99, -999}.intersection(values)
        monthly[period] = values

assert sorted(monthly) == [year * 100 + month for year in range(2000, 2025) for month in range(1, 13)]
average_low = mean(values[0] for values in monthly.values())
average_high = mean(values[-1] for values in monthly.values())
positive = mean(values[-1] > values[0] for values in monthly.values())
print(f"source_sha256={hashlib.sha256(args.archive.read_bytes()).hexdigest()}")
print(lines[0].strip())
print(f"2000-01..2024-12: {len(monthly)} published U.S. value-weighted monthly observations per group")
print(f"Low={average_low:.4f}%  High={average_high:.4f}%  High-Low={average_high - average_low:.4f} pp/month")
print(f"Share of months with High > Low: {positive:.2%}")
