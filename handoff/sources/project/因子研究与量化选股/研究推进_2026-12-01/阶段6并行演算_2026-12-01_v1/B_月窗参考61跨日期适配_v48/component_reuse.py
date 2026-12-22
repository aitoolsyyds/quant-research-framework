"""Pinned public bootstrap and narrow scheduling hooks for the frozen components."""
import ast
import calendar
from collections import Counter, defaultdict
from datetime import date, datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import re
import sys
from types import ModuleType

H = Path(__file__).resolve().parent


class Components:
    def __init__(self):
        self.pins = json.loads((H/'public_pins.json').read_bytes())
        self.buffers = {}
        self.modules = {}
        for key, pin in self.pins.items():
            body = Path(pin['path']).read_bytes()
            if len(body) != pin['bytes'] or hashlib.sha256(body).hexdigest() != pin['sha256']:
                raise ValueError('PUBLIC_PIN_DRIFT:'+key)
            self.buffers[key] = body
        self.month_plan = self.data('month_plan')
        self.month_units = self.load('month_boundary').Boundary(self.data('month_units'))
        self.month = self.load('month_context', skip={'SPECS'}, bindings={'SPECS': self.data('month_specs')['records']})
        kernels = {pin['path']: self.load(key) for key, pin in self.pins.items() if key.startswith('kernel_')}
        self.month.kernel = lambda spec: kernels[spec['kernel']['path']]
        self.hl = self.load('hl')
        self.month_moments = self.load('moments')
        self.rf = self.load('rf_context', skip={'BINDINGS','SPECS','MATH','CLOCK'},
                            bindings={'BINDINGS': self.data('rf_bindings'),
                                      'SPECS': {x['source_id']: x for x in self.data('rf_specs')},
                                      'MATH': self.load('daily_math'), 'CLOCK': self.load('clock_validator').clock})
        self.rf.module = self.load
        self.rf.verified = lambda name: (Path(self.pins[name]['path']), self.buffers[name])
        self._split_hl()
        self._month_methods()
        self._reuse_month_panel()
        self._reuse_high_aux()

    def data(self, name):
        return json.loads(self.buffers[name])

    def tree(self, name):
        return ast.parse(self.buffers[name], filename=self.pins[name]['path'])

    def execute(self, name, nodes, namespace):
        tree = ast.fix_missing_locations(ast.Module(body=nodes, type_ignores=[]))
        exec(compile(tree, self.pins[name]['path'], 'exec'), namespace)

    def load(self, name, *, skip=(), bindings=None):
        if name not in self.modules:
            mod = ModuleType('_b48_'+name)
            mod.__file__ = self.pins[name]['path']
            mod.__dict__.update(bindings or {})
            nodes = []
            for node in self.tree(name).body:
                targets = node.targets if isinstance(node, ast.Assign) else []
                if any(isinstance(target, ast.Name) and target.id in skip for target in targets):
                    continue
                nodes.append(node)
            self.execute(name, nodes, vars(mod))
            self.modules[name] = mod
        return self.modules[name]

    def _split_hl(self):
        # Extract the existing two halves without changing a numeric expression.
        fn = next(n for n in self.tree('hl').body if isinstance(n, ast.FunctionDef) and n.name == 'cs_hl')
        pivot, = [i for i,n in enumerate(fn.body) if isinstance(n, ast.Assign)
                  and any(isinstance(x, ast.Name) and x.id == 'current' for x in n.targets)]
        daily = ast.parse('def hl_daily(rows):\n    return daily').body[0]
        daily.body = fn.body[:pivot] + daily.body
        summary = ast.parse('def hl_summary(daily, target):\n    pass').body[0]
        summary.body = fn.body[pivot:]
        self.execute('hl', [daily, summary], vars(self.hl))

    def _month_methods(self):
        # Legacy calendar/ID constants are removed only in the new scoped instance.
        bridge = next(n for n in self.tree('month_bridge').body if isinstance(n, ast.ClassDef) and n.name == 'Engine')
        methods = {n.name: n for n in bridge.body if isinstance(n, ast.FunctionDef)}
        for name in ('emit','result','good','dep','calculate'):
            fn = methods[name]
            if name == 'calculate':
                if ast.unparse(fn.body[0]) != "security_id = 'SHARADAR:' + str(native)":
                    raise ValueError('C45_ID_BOUNDARY_DRIFT')
                fn.body[0] = ast.parse('security_id = native').body[0]
                guards = [n for n in fn.body if isinstance(n,ast.If) and 'ALXN_ONLY_SIGNED_LONG11' in ast.unparse(n)]
                if len(guards) != 1:
                    raise ValueError('C45_LONG_BOUNDARY_DRIFT')
                fn.body.remove(guards[0])

            class ScopeOnly(ast.NodeTransformer):
                def visit_Subscript(self, node):
                    if isinstance(node.value,ast.Name) and node.value.id == 'PLAN' and isinstance(node.slice,ast.Constant) and node.slice.value in {'period','signal','month'}:
                        return ast.copy_location(ast.Attribute(ast.Name('self',ast.Load()),node.slice.value,ast.Load()),node)
                    return self.generic_visit(node)

                def visit_Dict(self, node):
                    for index, key in enumerate(node.keys):
                        if isinstance(key,ast.Constant) and key.value == 'origin':
                            node.values[index] = ast.Constant('ARTIFICIAL')
                    return self.generic_visit(node)

                def visit_Call(self, node):
                    ref = ast.unparse(node.func)
                    if name == 'emit' and ref == 'dict':
                        for keyword in node.keywords:
                            if keyword.arg == 'origin':
                                keyword.value = ast.Constant('ARTIFICIAL')
                            elif keyword.arg == 'native_security_id':
                                keyword.value = ast.Constant(None)
                    if name == 'calculate' and ref == 'self.hl.cs_hl':
                        return ast.parse('self.hl_for(security_id)',mode='eval').body
                    return self.generic_visit(node)
            methods[name] = ScopeOnly().visit(fn)
        namespace = dict(PLAN=self.month_plan, math=math, defaultdict=defaultdict,
                         aware=aware, security=self.month.security, VERSION='B48_SCOPED_MONTH_COMPONENT_V1')
        self.execute('month_bridge', [methods[n] for n in ('emit','result','good','dep','calculate')], namespace)
        self.month_methods = namespace

    def _reuse_month_panel(self):
        # D29 already selects the required indices. Replace only its repeated
        # full-calendar materialization with a view over one prepared panel.
        tree=self.tree('month_context')
        cls=next(n for n in tree.body if isinstance(n,ast.ClassDef) and n.name=='MonthlyContext')
        fn=next(n for n in cls.body if isinstance(n,ast.FunctionDef) and n.name=='calculate')
        pivot, = [i for i,n in enumerate(fn.body) if isinstance(n,ast.Assign)
                  and any(isinstance(x,ast.Name) and x.id=='months' for x in n.targets)]
        if not isinstance(fn.body[pivot+1],ast.For) or 'operator_state' not in ast.unparse(fn.body[pivot+1]):
            raise ValueError('D29_CALENDAR_ASSEMBLY_CHANGED')
        fn.body[pivot:pivot+2]=ast.parse('months = self.panels[sid][:n]').body
        self.execute('month_context',[fn],vars(self.month))

    def _reuse_high_aux(self):
        # Keep C37's min-count, frame construction and public operator computation.
        # Only its repeated setup is lifted into a single lazy in-process binding.
        fn = next(n for n in self.tree('rf_context').body if isinstance(n,ast.FunctionDef) and n.name=='price_to_high')
        pivot, = [i for i,n in enumerate(fn.body) if isinstance(n,ast.Assign)
                  and any(isinstance(x,ast.Name) and x.id=='usable' for x in n.targets)]
        fn.body = [ast.parse('pl, env = high_environment()').body[0]] + fn.body[pivot:]
        cached = None
        def high_environment():
            nonlocal cached
            if cached is None:
                runtime = H.parent.parent/'阶段5顺序数据验收/B_全局清洗底座/engine_comparison_v1/runtime'
                sys.path.insert(0,str(runtime))
                try:
                    import polars as pl
                finally:
                    sys.path.pop(0)
                env = {'pl':pl,'col':pl.col,'CONSTANT_MAX_ZERO_FRAC':.9}
                nodes = [n for n in self.tree('public_aux').body if isinstance(n,ast.FunctionDef)
                         and n.name in {'_guard_constant','prc_to_high'}]
                if len(nodes)!=2:
                    raise ValueError('PUBLIC_PRICE_HIGH_BINDING')
                self.execute('public_aux',nodes,env)
                cached = pl,env
            return cached
        self.rf.high_environment = high_environment
        self.execute('rf_context',[fn],vars(self.rf))


def aware(v):
    t = datetime.fromisoformat(v) if isinstance(v,str) else v
    if not isinstance(t,datetime) or t.utcoffset() is None:
        raise ValueError('AWARE_ISO_CLOCK_REQUIRED')
    return t
