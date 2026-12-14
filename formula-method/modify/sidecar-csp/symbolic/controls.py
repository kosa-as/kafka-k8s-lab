"""Negative controls. Never mutate the original CSP sources or its archived PAT runs."""
from pathlib import Path
import argparse
import json
import shutil
import tempfile

from engine import Model, require
from verify import ROOT, OUT, DEFAULT_PAT, run_pat, project, safety, progress

# Keep the actual entry and its fairness assumptions. Change a single action.
CASES = [
    ("S00", "one_ack", "ClusterContext", " && (isr2 == 0 || ack2 == 1)]", "]"),
    ("S00", "success_reversal", "ClientWorkload", "c_poll{", "c_poll{if(client==2){client=3;}"),
    ("P01", "timeout_blocked", "FaultEnvironment",
     "time_client{if (client == 1)", "time_client{if (client == 1 && bp == 0)"),
]


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--pat", type=Path, default=DEFAULT_PAT)
    args = ap.parse_args()
    results = {}
    for name, mutation, component, orig, new in CASES:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            for d in ["design/M0/model", "modify/sidecar-csp/model"]:
                shutil.copytree(ROOT.parents[1] / d, root / d)
            path = root / "design/M0/model" / (component + ".csp")
            source = path.read_text(encoding="utf-8-sig")
            require(source.count(orig) == 1, mutation)
            path.write_text(source.replace(orig, new), encoding="utf-8")
            entry = root / "modify/sidecar-csp/checks" / (name + ".csp")
            entry.parent.mkdir()
            shutil.copyfile(ROOT / "checks" / entry.name, entry)
            m = Model(entry)
            reached, _, _ = m.reach()
            result = (safety if name == "S00" else progress)(m, reached)
            code, _, _ = project(m, reached, name)
            verdicts, _ = run_pat(args.pat, code)
            require(not result["valid"] and verdicts[0] == "NOT valid", mutation)
            if mutation == "one_ack":
                require(result["violations"]["SafeHW"] > 0, mutation)
            elif mutation == "success_reversal":
                require("c_poll" in result["success_exit_events"], mutation)
            else:
                require(result["fair_bad_pending"] > 0, mutation)
            results[mutation] = dict(entry=name, direct=result, pat=verdicts[0])
            print(mutation, results[mutation], flush=True)
    (OUT / "controls.json").write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
