"""Independently check the original sampling edges through PAT's CSP module."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

from decisions import CASES
from engine import require
from verify import DEFAULT_PAT, OUT, ROOT


def check(name, counts, report, tmp, entry):
    fields = ("valuations", "steps", "samples", "confirmed_samples", "violations")
    reference = report[name] | report[name]["direct"]
    actual = dict(zip(fields + ("pat_ids", "pat_steps"), map(int, counts.split()), strict=True))
    require(all(actual[k] == reference[k] for k in fields), (name, actual))
    require(actual["confirmed_samples"] > 0 and actual["violations"] == 0, name)
    # PAT may assign distinct control IDs to identical reset-state valuations.
    # Revisit the matching IDs, then compare all labelled successor valuations.
    extra = actual["pat_ids"] - actual["valuations"]
    extra_edges = actual["pat_steps"] - actual["steps"]
    if extra:
        audit = subprocess.check_output([tmp / "CheckRepetitions.exe", entry, str(extra)], cwd=tmp)
        require(tuple(map(int, audit.split())) == (extra, extra_edges), "successor mismatch")
    else:
        require(extra_edges == 0, "unexpected extra transitions")
    actual.update(duplicate_reset_ids_checked=extra, duplicate_edges_checked=extra_edges)
    return actual


def verify_all(tmp, lib, collect):
    report = json.loads((OUT / "decisions.json").read_text(encoding="utf-8"))
    dlls = [lib / "PAT.Common.dll", lib / "Modules/CSP/PAT.Module.CSP.dll"]
    results = {"pat_sha256": {p.name: sha256(p.read_bytes()).hexdigest() for p in dlls}}
    for name, (_, sample, _, _, _, counter) in CASES.items():
        for f, digest in report[name]["source_sha256_lf"].items():
            data = (ROOT.parents[1] / f).read_text(encoding="utf-8-sig")
            require(sha256(data.encode()).hexdigest() == digest, f"stale symbolic result: {f}")
        entry = ROOT / "checks" / (name + ".csp")
        args = [tmp / "CheckSamples.exe", entry, sample, counter,
                sample[:2] + "_result", str(report[name]["config"]["N"])]
        results[name] = check(name, collect(args, cwd=tmp), report, tmp, entry)
        print(name, results[name], flush=True)
    (OUT / "native_samples.json").write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--pat-dir", type=Path, default=DEFAULT_PAT.parent)
    lib = ap.parse_args().pat_dir
    csc = Path(os.environ["WINDIR"]) / "Microsoft.NET/Framework64/v4.0.30319/csc.exe"
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        for dll in [*lib.glob("*.dll"), lib / "Modules/CSP/PAT.Module.CSP.dll"]:
            shutil.copyfile(dll, tmp / dll.name)
        for source in ["CheckSamples.cs", "CheckRepetitions.cs"]:
            shutil.copyfile(OUT / source, tmp / source)
            subprocess.run([csc, "/nologo", "/optimize+", "/r:PAT.Common.dll",
                            "/r:PAT.Module.CSP.dll", source], cwd=tmp, check=True)
        verify_all(tmp, lib, subprocess.check_output)


if __name__ == "__main__":
    main()
