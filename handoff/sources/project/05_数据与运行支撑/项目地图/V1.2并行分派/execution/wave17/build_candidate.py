"""Package the validated option ledger as an isolated, fixed-input 03 research entry."""
from difflib import unified_diff
from hashlib import sha256
from pathlib import Path

HERE = Path(__file__).resolve().parent
NATIVE = Path("03_风控与交易执行/V1.2自有模拟/historical_spx_research.py")
WAVE16 = HERE.parent / "wave16"
INPUT_SHA = "e50317b894a7b16b29f7060b5c95e88f07625a6c70f838df6b830442ecfd0960"
TARGET_ID = "37447433a9f5e09900a5a44610a8da4a455a2b8a5c2a907ea65a50111f86028e"
EXPECTED_FIXTURES = {
    "target": "75c6f40c9259d7fbeb9e79744a9f14ec39d5338faaa909ebc98aa25f225bcdaf",
    "open": "bced85b5ed79cb2d85ff71d20aed2ef7542307b12ffad5ff283a4ba4b324aadd",
    "mark": "aaffc7fa172618d58b4b88c734c447dde82a976e80da8bb63c3bf1fdd65edbef",
    "expiry": "e09b0eca359443490b77382adccfaf5f887ca99848b36579e5df504d9308ec24",
    "cash_delivery": "998150804f7643cc2f309fa47055753c3c4672427c8a1b28162e2393d52b9498",
}


def generate():
    raw = (WAVE16 / "spx_native.py").read_bytes()
    assert sha256(raw).hexdigest() == INPUT_SHA
    text = raw.decode()

    def amend(before, after):
        nonlocal text
        assert text.count(before) == 1, before
        text = text.replace(before, after)

    amend('"""03-native-style isolated admission and ledger for the single accepted SPX research contract."""',
          '"""Opt-in 03 replay of the single verified SPX research fixture."""')
    amend('PROJECT = HERE.parents[4]\nLANES = HERE.parents[1]',
          'PROJECT = HERE.parents[1]\nLANES = PROJECT / "05_数据与运行支撑/项目地图/V1.2并行分派"\n'
          'ISOLATION = LANES / "execution/wave17"\nVALIDATED_FIXTURE = LANES / "execution/wave16"')
    amend('POLICY = HERE / "policy.json"', 'POLICY = VALIDATED_FIXTURE / "policy.json"\n'
          'FIXTURES = VALIDATED_FIXTURE / "moderator_recheck/fixtures"\n'
          'FIXTURE_SHA = {\n'
          + ''.join(f'    "{name}": "{expected}",\n' for name, expected in EXPECTED_FIXTURES.items())
          + f'}}\nFIXED_TARGET_ID = "{TARGET_ID}"')
    amend('sys.path[:0] = [str(PROJECT / "03_风控与交易执行/V1.2自有模拟"), str(RESEARCH), str(LANES / "portal")]',
          'sys.path.insert(0, str(RESEARCH))')
    amend('from performance import BASIS, SCHEMA, build_report, document\n', '')
    amend('    require(resolved != HERE and resolved.is_relative_to(HERE) and not path.is_symlink(), "OUTPUT_MUST_BE_IN_WAVE16")',
          '    require(resolved != ISOLATION and resolved.is_relative_to(ISOLATION) and not path.is_symlink(),\n'
          '            "RESEARCH_OUTPUT_MUST_BE_IN_ISOLATION")')
    amend('            "OUTPUT_MUST_HAVE_SINGLE_LOCAL_OWNER")',
          '            "OUTPUT_MUST_HAVE_SINGLE_LOCAL_OWNER")\n'
          '    require(resolved.name != "policies.sqlite3", "FORMAL_POLICY_DB_UNAVAILABLE_TO_RESEARCH_FIXTURE")')
    amend('            and envelope["target_id"] == hash_body(target), "HISTORICAL_TARGET_HASH_MISMATCH")',
          '            and envelope["target_id"] == hash_body(target), "HISTORICAL_TARGET_HASH_MISMATCH")\n'
          '    require(envelope["target_id"] == FIXED_TARGET_ID, "RESEARCH_FIXTURE_TARGET_ID_MISMATCH")')
    amend('"run_id": config["run_id"], "scope": config["scope"], "config": config, "events": events}',
          '"run_id": config["run_id"], "scope": config["scope"], "config": config, "events": events,\n'
          '            "formal_admission": False, "actual_historical_intake_at_utc": None}')
    text = text[:text.index("\ndef project_04")]
    text += '''
def sealed_fixture():
    fixtures = {}
    for name, expected in FIXTURE_SHA.items():
        path = FIXTURES / (name + ".json")
        require(digest(path) == expected, "RESEARCH_FIXTURE_HASH_MISMATCH:" + name)
        fixtures[name] = read_json(path)
    return fixtures


def run_research(path, through):
    fixtures = sealed_fixture()
    seed = admit(path, fixtures["target"], read_json(POLICY))
    receipts = [seed]
    for stage in STEPS[1:]:
        request = fixtures[stage]
        if stage == "cash_delivery":
            request = {**request, "reference_sha256": receipts[-1]["event"]["ledger_id"]}
        receipts.append(advance(path, request))
        if stage == through:
            break
    return {"mode": "local_research_fixture_replay", "formal_admission": False, "requested_stage": through,
            "actions": [{"kind": row["event"]["kind"], "status": row["status"]} for row in receipts],
            "book": load_book(path)}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--db", type=Path, required=True, help="Isolated research SQLite under execution/wave17.")
    commands = cli.add_subparsers(dest="action", required=True)
    run = commands.add_parser("run")
    run.add_argument("--through", choices=STEPS[1:], default="cash_delivery")
    commands.add_parser("read")
    args = cli.parse_args()
    try:
        result = run_research(args.db, args.through) if args.action == "run" else load_book(args.db)
        print(json.dumps(result, ensure_ascii=False))
    except (OSError, ValueError, ArithmeticError, KeyError, sqlite3.Error) as error:
        print(json.dumps({"error": str(error)}, ensure_ascii=False), file=sys.stderr)
        raise SystemExit(1) from error


if __name__ == "__main__":
    main()
'''
    (HERE / "historical_spx_research.py").write_text(text)
    patch = unified_diff([], text.splitlines(keepends=True), "/dev/null", f"b/{NATIVE}")
    (HERE / "03_spx_research_entry.patch").write_text("".join(patch))


if __name__ == "__main__":
    generate()
