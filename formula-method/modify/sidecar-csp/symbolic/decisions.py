"""Exact post-sample safety for the original nine-role Decision entries."""
import argparse
from hashlib import sha256
from importlib.metadata import version
import json
from pathlib import Path
import shutil
import tempfile

from engine import Model, require
from verify import ROOT, OUT, DEFAULT_PAT, labelled_projection, run_pat

# The first two properties in each entry are reachability witnesses. The third
# uses the incoming sample event and the resulting state, not an old mailbox.
CASES = {
    "ExecutionDecision": (3, "lp_sample", "ExecConfirmed", "ExecutionAction", "LpFailure", "sc_exec_fail"),
    "ReplicaDecision": (5, "rp_sample", "ReplicaConfirmed", "ReplicaNotReady", "RpFailure", "sc_isr_fail"),
    "StorageDecision": (4, "rp_sample", "StorageConfirmed", "StorageNotReady", "RpFailure", "sc_disk_fail"),
}
CONFIG = dict(COLD=0, KIND=1, HAS_DATA=0, RECOVER=0, ISSUE=1, BACKGROUND=1, N=2, R=2, LOSS=0)


def check_sample(m, reached, sample, confirmed, failure):
    """Count source valuations on deterministic event edges, before merging destinations."""
    guard, relation, _, pairs, _ = m.edges[sample]
    confirm = m.pred(confirmed)
    # Check both event endpoints, even if a later model changes this event.
    def predecessors(target):
        post = target.rename([(x, y) for y, x in pairs])
        return reached.l_and(relation).l_and(post).r_exists([y for y, _ in pairs])

    sources = predecessors(confirm)
    require(sources.semantic_eq(reached.l_and(guard).l_and(confirm)), "confirmation changed in sample")
    bad = predecessors(confirm.l_and_not(m.pred(failure)))
    bad_targets = m.image(reached, sample).l_and(confirm).l_and_not(m.pred(failure))
    require(bad.is_false() == bad_targets.is_false(), "forward/backward mismatch")
    require(not sources.is_false(), "no confirmed sampling event")
    return dict(samples=m.count(reached.l_and(guard)), confirmed_samples=m.count(sources),
                violations=m.count(bad))


def check_entry(path, name, pat, mutant=False):
    fault, sample, confirmed, action, failure, counter = CASES[name]
    m = Model(path)
    result = sample[:2] + "_result"
    config = CONFIG | {"FAULT": fault}
    require(all(m.defs[k] == str(v) for k, v in config.items()), "configuration mismatch")
    require(m.defs[confirmed] == counter + " == N" and m.defs[failure] == result + " == 2",
            "changed confirmation threshold or probe result")
    require(m.formulas == [f"M1() reaches {confirmed}", f"M1() reaches {action}",
                           f"M1() |= [] (({sample} && {confirmed}) -> {failure})"], "formula mismatch")
    reached, rounds, edges = m.reach()
    witnesses = {a: m.count(reached.l_and(m.pred(a))) for a in (confirmed, action)}
    require(witnesses[confirmed] > 0 and (mutant or witnesses[action] > 0), "missing reachable state")
    direct = check_sample(m, reached, sample, confirmed, failure)
    require((direct["violations"] > 0) == mutant, str(direct))
    code, classes, arcs = labelled_projection(m, reached, name, [confirmed, action, failure],
                                               m.formulas, generator="decisions.py")
    verdicts, log = run_pat(pat, code)
    require(len(verdicts) == 3 and verdicts[2] == ("NOT valid" if mutant else "VALID"), log)
    if mutant:
        return dict(**direct, pat_safety=verdicts[2])
    require(verdicts == ["VALID"] * 3, log)
    archived = json.loads((ROOT / "results" / (name + ".run.json")).read_text(encoding="utf-8"))
    # Archived hashes were taken on Windows. Accept normalized LF or CRLF checkouts.
    for p in m.files:
        relative = str(p.relative_to(ROOT.parents[1])).replace("/", "\\")
        expected = archived["input_sha256"] if p == path else archived["model_hashes"][relative]
        data = p.read_bytes().replace(b"\r\n", b"\n")
        require(expected in {sha256(data).hexdigest(), sha256(data.replace(b"\n", b"\r\n")).hexdigest()},
                f"input differs from original PAT run: {p}")
    (OUT / (name + ".csp")).write_text(code, encoding="utf-8")
    (OUT / (name + ".txt")).write_text(log, encoding="utf-8")
    return dict(config=config, formulas=m.formulas, variables=len(m.variables),
                source_sha256_lf={p.relative_to(ROOT.parents[1]).as_posix(): h for p, h in m.files.items()},
                rounds=rounds, valuations=m.count(reached), steps=sum(edges.values()), per_event=edges,
                witnesses=witnesses, direct=direct, classes=classes, projected_edges=arcs,
                pat_verdicts=verdicts)


def negative_control(name, pat):
    # Leave confirmation, the event guard, and normal sampling in place. Only
    # change the output for a confirmed sample, in a private copy of the model.
    _, sample, _, _, _, counter = CASES[name]
    with tempfile.TemporaryDirectory() as td:
        root = Path(td)
        for folder in ("design/M0/model", "modify/sidecar-csp/model"):
            shutil.copytree(ROOT.parents[1] / folder, root / folder)
        base = root / "modify/sidecar-csp"
        (base / "checks").mkdir()
        entry = base / "checks" / (name + ".csp")
        shutil.copyfile(ROOT / "checks" / entry.name, entry)
        probe = base / "model" / ("LivenessProbe.csp" if sample == "lp_sample" else "ReadinessProbe.csp")
        text = probe.read_text(encoding="utf-8")
        marker = "  } -> "
        require(text.count(marker) == 1, "unexpected probe body")
        extra = f"    if ({counter} == N) {{ {sample[:2]}_result = 1; }}\n"
        probe.write_text(text.replace(marker, extra + marker), encoding="utf-8")
        return check_entry(entry, name, pat, mutant=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--pat", type=Path, default=DEFAULT_PAT)
    args = ap.parse_args()
    report = dict(engine=version("biodivine-aeon"), pat_sha256=sha256(args.pat.read_bytes()).hexdigest())
    for name in CASES:
        record = check_entry(ROOT / "checks" / (name + ".csp"), name, args.pat)
        record["forced_success_control"] = negative_control(name, args.pat)
        report[name] = record
        print(name, record["valuations"], record["steps"], record["direct"], record["pat_verdicts"],
              record["forced_success_control"], flush=True)
    (OUT / "decisions.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
