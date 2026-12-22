"""Rebind the accepted day03/month36 native adapter to the next frozen pair."""
from hashlib import sha256
from pathlib import Path
import ast

HERE = Path(__file__).resolve().parent
DONOR = HERE.parents[1] / "daily_month_next_after_cross032_040_candidate/managed_pair_candidate"
PINS = {
    "borrow.py": "c1c7a66f4ca90325d5928e14c1dea890816b236beb062056237f51872bab8d82",
    "contract.py": "b666828adeeec3020f74a30138205ef3addac05113f5133d62f20ec3cb9e732d",
    "controller.py": "8f3a78074b8b3d3c92563f72b1ca2751a37c68f9458fe69867399dce3021524a",
    "month_adapter.py": "fb798409a57e8adcec51a76d5cfc6e98c3f9b8b65348167a3b6ee8114b370262",
    "native.py": "14ba796b0ffe84bc880b09998802c9c0080dd636e020a616ab6d546adc1208b0",
    "preflight_candidate.py": "02495105ec996e0aa312f8ae9354c964f95385185ce3eaf9d38f322d3520c3a3",
    "prepare_pair.py": "5ce463ff84a54814eab0ad5335db3caaa2452fb20da3ae9906f587fa80949437",
    "release.py": "2c7b45f26b2453f75c027a2e3891a51400929fd56675df68ae18402bdb9e21ac",
}
PAIR_REPLACEMENTS = (
    ("other39-daily6.03.2024", "other39-daily6.04.2024"),
    ("month61.36.2018", "month61.43.2018"),
    ("fiscal162.202010.202011", "fiscal162.202101.202102"),
    ('["202010", "202011"]', '["202101", "202102"]'),
    ("wave28_next_frozen_candidate/managed_candidate", "wave29_next_frozen_candidate/managed_candidate"),
    ("daily6_after_cross032_03_2024_run_001", "daily6_after_cross048_04_2024_run_001"),
    ("FISCAL132", "FISCAL134"), ("fiscal132", "fiscal134"),
    ("DAILY03", "DAILY04"), ("DAY03", "DAY04"), ("MONTH36", "MONTH43"),
    ("DAILY02_MONTH33", "DAILY04_MONTH43"),
    ("62856", "61818"), ("27999", "25010"), ("1497", "1298"),
    ("YEAR=2018, BUCKET=36", "YEAR=2018, BUCKET=43"),
    ('== 200', '== 201'),
)


def main():
    for name, digest in PINS.items():
        path = DONOR / name
        raw = path.read_bytes()
        if path.resolve() != path or sha256(raw).hexdigest() != digest:
            raise ValueError("Prior accepted adapter changed: " + name)
        source = raw.decode()
        for before, after in PAIR_REPLACEMENTS:
            source = source.replace(before, after)
        if name == "prepare_pair.py":
            source = source.replace('PREVIEW = MONTHLY / "after_day905_month663_original_queue_readback/HANDOFF.json"\n'
                                    'PREVIEW_SHA = "6ea253f3f642fd7815a3e69e82ee8735a616de451ac64e2da523fd82ef70faea"\n', "")
        ast.parse(source, filename=name)
        with (HERE / name).open("x", encoding="utf8") as target:
            target.write(source)


if __name__ == "__main__":
    main()
