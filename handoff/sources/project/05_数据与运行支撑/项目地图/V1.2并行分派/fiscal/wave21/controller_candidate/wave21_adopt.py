"""Rebind the reviewed Wave20 three-book transaction to the exact Wave21 scope."""

from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path


DRIVER = Path(__file__).resolve()
FISCAL = DRIVER.parents[2]
PREVIOUS = FISCAL / "wave20/adoption_candidate/wave20_adopt.py"
PREVIOUS_SHA = "e6575785a46f8d7982fd8af818309040cca75fa9fcf96dfe7b4e3bd5f6922ff7"


def previous_adoption():
    assert sha256(PREVIOUS.read_bytes()).hexdigest() == PREVIOUS_SHA
    spec = spec_from_file_location("_accepted_wave20_adoption", PREVIOUS)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


source = previous_adoption().source


def bind_once(before, after):
    global source
    assert source.count(before) == 1, before
    source = source.replace(before, after)


for old, new in (
    ('PROD = HOME.parent / "production_candidate"', 'PROD = HOME / "production_candidate_resume_002"'),
    ("import wave20_run as w", "import wave21_run as w"),
    ("prior = w.previous.previous.source.previous", "prior = w.previous.previous.previous.source.previous"),
    ("BASELINE = (114, 43_845_462)", "BASELINE = (116, 44_623_548)"),
    ("EXPECTED = (116, 44_623_548)", "EXPECTED = (118, 45_401_796)"),
    ('KEYS = {"201906": 389_286, "201907": 388_800}', 'KEYS = {"201908": 388_800, "201909": 389_448}'),
    ('STAGE_SHA = w.A.read(w.BOARD / "LAUNCH.json")["staged"]["sha256"]',
     'STAGE_SHA = w.A.read(w.BOARD / "LAUNCH.json")["staged"]["sha256"] if (w.BOARD / "LAUNCH.json").is_file() else None'),
    ('ORDER_SHA = w.A.read(w.BOARD / "LAUNCH.json")["order"]["sha256"]',
     'ORDER_SHA = w.A.read(w.BOARD / "LAUNCH.json")["order"]["sha256"] if STAGE_SHA else None'),
    ('    w.previous.PRIOR_SCOPE: FISCAL / "wave18/adoption_candidate/FORMAL_ACCEPTANCE.json",\n'
     '    w.previous.SCOPE: PREVIOUS.parent / "FORMAL_ACCEPTANCE.json",',
     '    "fiscal162.201902.201903": FISCAL / "wave18/adoption_candidate/FORMAL_ACCEPTANCE.json",\n'
     '    "fiscal162.201904.201905": FISCAL / "wave19/adoption_candidate/FORMAL_ACCEPTANCE.json",\n'
     '    w.previous.SCOPE: PREVIOUS.parent / "FORMAL_ACCEPTANCE.json",'),
    ('compute["argv"] == [str(A.PYTHON), "-B", "-u", str(w.CODE), "child", "compute", "3", STAGE_SHA]',
     'len(compute["argv"]) == 8 and compute["argv"][6].isdigit() and int(compute["argv"][6]) >= 3\n'
     '            and compute["argv"] == [str(A.PYTHON), "-B", "-u", str(w.CODE), "child", "compute",\n'
     '                                    compute["argv"][6], STAGE_SHA]'),
    ('event["added_keys"] == 773_226', 'event["added_keys"] == 778_086'),
    ('"cross_release": stage["predecessors"]["cross_exclusive_release"],',
     '"cross_release": stage["predecessors"]["cross_exclusive_release"],\n'
     '               "joint_daily_monthly_release": stage["predecessors"]["pair"]["pair_exclusive_release"],'),
    ('if __name__ == "__main__":', 'if False:'),
):
    bind_once(old, new)

source = (source.replace("201906_201907", "201908_201909")
          .replace("WAVE20", "WAVE21")
          .replace("private_114_month", "private_116_month"))
exec(compile(source, str(DRIVER), "exec"), globals())


original_review = review


def review():
    terminal()
    state = read_baseline(load_context()["base"])
    frozen = FIXTURE / "admission-baseline" / "control"
    if not frozen.exists():
        copy_to(frozen.parent, state["raw"])
    require(raw_book(frozen) == state["raw"], "PRIVATE_ADMISSION_BASELINE_MISMATCH")
    return original_review()


if __name__ == "__main__":
    try:
        print(json.dumps(main(sys.argv[1:]), ensure_ascii=False))
    except (ValueError, AssertionError, OSError, KeyError) as error:
        print(f"{type(error).__name__}: {error}", file=sys.stderr)
        raise SystemExit(75)
