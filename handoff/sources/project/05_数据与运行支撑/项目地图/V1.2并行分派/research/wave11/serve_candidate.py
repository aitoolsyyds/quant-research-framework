"""Run native Portal HTTP with candidate modules and a Wave 11 state directory."""
import argparse
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
PORTAL = PROJECT / '05_数据与运行支撑/Investment_OS_2.0'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-dir', type=Path, required=True)
    parser.add_argument('--port', type=int, default=0)
    args = parser.parse_args()
    state = args.state_dir.resolve()
    if not state.is_relative_to(HERE) or state == HERE:
        parser.error('Use a state subdirectory inside wave11')
    sys.path.insert(0,str(PORTAL))
    from domains import opportunities
    import serve

    for name in ('citi_intake', 'routes'):
        qualified = f'domains.opportunities.{name}'
        spec = spec_from_file_location(qualified,HERE/'candidate'/f'{name}.py')
        module = module_from_spec(spec)
        sys.modules[qualified] = module
        spec.loader.exec_module(module)
        setattr(opportunities,name,module)
    sys.argv = [str(PORTAL/'serve.py'),'--port',str(args.port),'--state-dir',str(state)]
    serve.main()


if __name__ == '__main__':
    main()
