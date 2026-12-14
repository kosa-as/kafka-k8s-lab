"""Exact symbolic reachability for the straight-line, interleaved CSP# fragment used here.

Every leaf is a guarded atomic event returning to the very same control location.
Reject syntax outside this fragment. No evaluation of input code as Python.
"""
import ast
import hashlib
import operator
import re
from pathlib import Path

from biodivine_aeon import BddVariableSet


def require(ok, message):
    if not ok:
        raise ValueError(message)


def expand(path, files):
    path = path.resolve()
    require(path not in files, f"duplicate include: {path}")
    source = path.read_text(encoding="utf-8-sig").replace("\r\n", "\n")
    files[path] = hashlib.sha256(source.encode()).hexdigest()
    source = re.sub(r"//[^\n]*", "", source)
    return re.sub(r'#include\s+"([^"]+)"\s*;', lambda m: expand(
        path.parent / m[1].replace("\\", "/"), files), source)


def parse(path, system):
    files = {}
    src = expand(path, files)
    defs, initial, procs, formulas = {}, {}, {}, []
    while src.strip():
        src = src.lstrip()
        m = re.match(r"(#define|var)\s+(\w+)\s+([^;]+);", src)
        if m:
            target = defs if m[1] == "#define" else initial
            require(m[2] not in defs and m[2] not in initial, m[2])
            if m[1] == "var":
                require(m[3].startswith("="), m[3])
            target[m[2]] = m[3].lstrip("= ").strip()
        elif m := re.match(r"#assert\s+([^;]+);", src):
            formulas.append(m[1])
        else:
            m = re.match(r"(\w+)\(\)\s*=\s*(.+?)(?:\(\));", src, re.S)
            require(m and m[1] not in procs, src[:150])
            procs[m[1]] = m[2] + "()"
        src = src[m.end():]
    events = {}

    def visit(name):
        body = procs.pop(name)
        if re.fullmatch(r"\w+\(\)(?:\s*\|\|\|\s*\w+\(\))*", body):
            for child in re.findall(r"(\w+)\(\)", body):
                visit(child)
            return
        for clause in body.split("[]"):
            m = re.fullmatch(r"\s*(?:\[([^\]]+)\]\s*)?(\w+)\s*\{(.*)\}\s*->\s*(\w+)\(\)\s*", clause, re.S)
            require(m and m[4] == name and m[2] not in events, clause)
            events[m[2]] = (m[1] or "1", m[3])

    visit(system)
    require(not procs, f"unused processes: {list(procs)}")
    return files, defs, initial, events, formulas


# Encoding widths are not assumptions. Each reachable image must be total,
# including for assignments whose RHS could exceed its encoding.
WIDTH = dict(fault=4, fault_budget=2, life=3, bp=3, client=3, rx=3, response=3,
             error_seen=3, rp_result=2, lp_result=2, fresh_rp=2, fresh_lp=2,
             sp_fail=5, rp_fail=3, lp_fail=2, sc_pending=2, sc_recover=2)
ORDER = """fault_budget fault client_net replica_net exec_ok disk_ok probe_net
restart_count life started sp_fail local_leader isr1 isr2 ack1 ack2 lag1 lag2 tail_advanced
bp append_done hw hw_all hw_min success_authorized data_available broker_expired
response rx retry error_seen client client_expired
ready rp_fail rp_result fresh_rp lp_fail lp_result fresh_lp
sc_started sc_ready sc_recover sc_pending sc_valid sc_exec_valid sc_disk_valid sc_isr_valid
sc_exec sc_disk sc_isr sc_exec_fail sc_disk_fail sc_isr_fail sc_exec_unknown
sc_disk_unknown sc_isr_unknown""".split()
OPS = {ast.Add: operator.add, ast.Sub: operator.sub, ast.Mult: operator.mul,
       ast.Eq: operator.eq, ast.NotEq: operator.ne, ast.GtE: operator.ge, ast.LtE: operator.le,
       ast.Gt: operator.gt, ast.Lt: operator.lt, ast.And: lambda x, y: bool(x and y),
       ast.Or: lambda x, y: bool(x or y)}


class Model:
    def __init__(self, path, system="M1"):
        self.files, self.defs, init, events, self.formulas = parse(path, system)
        require(set(init) == {n for n in ORDER if system == "M1" or not n.startswith("sc_")},
                "unexpected state vector")
        self.bits = {}
        for n in ORDER:
            if n in init:
                width = WIDTH.get(n, 2 if n.startswith("sc_") and n.endswith(("_unknown", "_fail")) else 1)
                self.bits[n] = [f"{n}_{i}" for i in range(width)]
        self.current = [x for bits in self.bits.values() for x in bits]
        self.ctx = BddVariableSet([v for x in self.current for v in (x, x + "_next")])
        self.zero, self.one = self.ctx.mk_false(), self.ctx.mk_true()
        self.variables = {n: {i: self.encode(n, i) for i in range(1 << len(self.bits[n]))}
                          for n in init}
        self.start = self.one
        for n, rhs in init.items():
            value = self.expr(rhs, {})
            require(len(value) == 1 and next(iter(value.values())).is_true(), rhs)
            self.start = self.start.l_and(self.encode(n, next(iter(value))))
        require(self.count(self.start) == 1, "bad initial encoding")
        self.edges = {}
        for event, (guard, body) in events.items():
            enabled = self.truth(self.expr(guard, self.variables))
            env = self.variables.copy()
            self.block(body + "}", env, self.one, outer=True)
            rel, writes, overflow = enabled, [], self.zero
            for name, values in env.items():
                if values is self.variables[name]:
                    continue
                rhs = self.zero
                for i, pred in values.items():
                    if 0 <= i < len(self.variables[name]):
                        rhs = rhs.l_or(pred.l_and(self.encode(name, i, post=True)))
                    else:
                        overflow = overflow.l_or(pred)
                rel = rel.l_and(rhs)
                writes.extend(self.bits[name])
            pairs = [(x + "_next", x) for x in writes]
            self.edges[event] = (enabled, rel, writes, pairs, enabled.l_and(overflow))

    def encode(self, name, value, post=False):
        bits = self.bits[name]
        require(0 <= value < 1 << len(bits), name)
        return self.ctx.mk_conjunctive_clause({
            bit + ("_next" if post else ""): bool(value & (1 << i)) for i, bit in enumerate(bits)})

    def count(self, states):
        require(all(int(v) % 2 == 0 for v in states.support_set()), "residual next variable")
        return states.cardinality() >> len(self.current)

    def truth(self, values):
        require(set(values) <= {0, 1}, "non-Boolean guard")
        return values.get(1, self.zero)

    def combine(self, left, op, right):
        result = {}
        for a, x in left.items():
            for b, y in right.items():
                overlap = x.l_and(y)
                if not overlap.is_false():
                    val = int(OPS[op](a, b))
                    result[val] = result.get(val, self.zero).l_or(overlap)
        return result

    def expr(self, text, env):
        def visit(x):
            if isinstance(x, ast.Name):
                return env[x.id] if x.id in env else self.expr(self.defs[x.id], env)
            if isinstance(x, ast.Constant) and type(x.value) is int:
                return {x.value: self.one}
            if isinstance(x, ast.UnaryOp):
                v = visit(x.operand)
                if isinstance(x.op, ast.USub):
                    return {-i: f for i, f in v.items()}
                require(isinstance(x.op, ast.Not), text)
                cond = self.truth(v)
                return {0: cond, 1: cond.l_not()}
            if isinstance(x, ast.Compare) and len(x.ops) == 1:
                return self.combine(visit(x.left), type(x.ops[0]), visit(x.comparators[0]))
            if isinstance(x, ast.BinOp):
                return self.combine(visit(x.left), type(x.op), visit(x.right))
            if isinstance(x, ast.BoolOp):
                value = visit(x.values[0])
                for y in x.values[1:]:
                    value = self.combine(value, type(x.op), visit(y))
                return value
            raise ValueError(text)
        text = re.sub(r"!(?!=)", " not ", text.replace("&&", " and ").replace("||", " or "))
        return visit(ast.parse("(" + text + ")", mode="eval").body)

    def block(self, text, env, mask, outer=False):
        # Sequential assignment inside an atomic action. Freeze the condition
        # before the then branch so that its writes cannot enable the else.
        while True:
            text = text.lstrip()
            if text.startswith("}"):
                if outer:
                    require(not text[1:].strip(), "trailing tokens in action")
                return text[1:].lstrip()
            if m := re.match(r"if\s*\(([^{};]+)\)\s*\{", text):
                cond = self.truth(self.expr(m[1], env))
                text = self.block(text[m.end():], env, mask.l_and(cond))
                if m := re.match(r"else\s*\{", text):
                    text = self.block(text[m.end():], env, mask.l_and_not(cond))
            else:
                m = re.match(r"(\w+)\s*(?:=\s*([^;{}]+)|\+\+);", text)
                require(m is not None, text[:120])
                name = m[1]
                prev = env[name]
                new = self.expr(m[2] or name + "+1", env)
                updated = {}
                for k in prev.keys() | new.keys():
                    pred = prev.get(k, self.zero).l_and_not(mask).l_or(new.get(k, self.zero).l_and(mask))
                    if not pred.is_false():
                        updated[k] = pred
                env[name] = updated
                text = text[m.end():]

    def pred(self, name):
        return self.truth(self.expr(name, self.variables))

    def image(self, states, event):
        _, rel, writes, pairs, _ = self.edges[event]
        return states.l_and(rel).r_exists(writes).rename(pairs)

    def reach(self):
        reached, rounds = self.start, 0
        while True:
            old = reached
            rounds += 1
            for e in self.edges:
                reached = reached.l_or(self.image(reached, e))
            if old.semantic_eq(reached):
                break
        # A second pass checks closure, enabled-domain totality, and absence
        # of deadlock. No edge can be silently dropped by the bit encoding.
        live = self.zero
        transitions = {}
        for e, (guard, rel, _, pairs, overflow) in self.edges.items():
            require(reached.l_and(overflow).is_false(), f"out of range at {e}")
            require(reached.l_and(guard).l_and_not(rel.r_exists([x for x, _ in pairs])).is_false(), e)
            require(self.image(reached, e).l_and_not(reached).is_false(), e)
            live = live.l_or(guard)
            transitions[e] = self.count(reached.l_and(guard))
        require(reached.l_and_not(live).is_false(), "deadlock")
        return reached, rounds, transitions
