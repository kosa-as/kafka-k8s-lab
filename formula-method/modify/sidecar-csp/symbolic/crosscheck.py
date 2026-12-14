"""Cross-check global-value and labelled-step counts with PAT 3.5.1 (.NET Framework)."""
from pathlib import Path
import argparse
import json
import os
import shutil
import subprocess
import tempfile

from engine import Model, require

ROOT = Path(__file__).resolve().parents[1]
PAT = Path(r"C:\Program Files\Process Analysis Toolkit\Process Analysis Toolkit 3.5.1")
CASES = [("M0", "WholeSafety"), ("M0", "WholeProgress"), ("M1", "H03"),
         ("M1", "B02"), ("M1", "StorageDecision")]


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--pat-dir", type=Path, default=PAT)
    args = ap.parse_args()
    csc = Path(os.environ["WINDIR"]) / "Microsoft.NET/Framework64/v4.0.30319/csc.exe"
    lib = args.pat_dir
    results = {}
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        for dll in [*lib.glob("*.dll"), lib / "Modules/CSP/PAT.Module.CSP.dll"]:
            shutil.copyfile(dll, tmp / dll.name)
        shutil.copyfile(Path(__file__).with_name("CountPat.cs"), tmp / "CountPat.cs")
        subprocess.run([csc, "/nologo", "/r:PAT.Common.dll", "/r:PAT.Module.CSP.dll",
                        "CountPat.cs"], cwd=tmp, check=True)
        for system, name in CASES:
            base = ROOT if system == "M1" else ROOT.parents[1] / "design/M0"
            entry = base / "checks" / (name + ".csp")
            m = Model(entry, system)
            states, _, edges = m.reach()
            raw = subprocess.check_output([tmp / "CountPat.exe", entry, system], cwd=tmp)
            ns, ne, ids, total = map(int, raw.split())
            require((ns, ne) == (m.count(states), sum(edges.values())), f"mismatch: {name}")
            results[name] = dict(system=system, pat_ids=ids, pat_steps=total,
                                 distinct_valuations=ns, distinct_source_steps=ne,
                                 symbolic_valuations=m.count(states), symbolic_steps=sum(edges.values()))
            print(name, results[name], flush=True)
    (ROOT / "symbolic/crosscheck.json").write_text(
        json.dumps(results, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
