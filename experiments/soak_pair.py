"""Schedule two alternating Kafka soak pairs and restore the starting deployment."""

import argparse
import base64
import hashlib
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

import soak
import validate_health as lab

sys.path.insert(0, str(lab.ROOT))
from m1 import deploy

SCHEDULE = [("P01", "M0"), ("P01", "M1"), ("P02", "M1"), ("P02", "M0")]


def deployment_command(action, state, *extra):
    return lab.command([sys.executable, str(lab.ROOT / "m1" / "deploy.py"),
                        action, str(state), *map(str, extra)], timeout=440)


def batch(args):
    soak.validate(args)
    original_state = args.m1_state.resolve(strict=True)
    original = soak.read_json(original_state / "original.json")
    overlay = soak.read_json(original_state / "overlay.json")
    live = deploy.spec_fields(deploy.get("sts", deploy.STS))
    cm = deploy.get("cm", deploy.CM)
    if live != overlay or cm["data"].get("mode") != "enforce" or set(cm["binaryData"]) != {"m1.jar"}:
        raise RuntimeError("Expected the archived M1 enforce deployment with the regular agent.")
    if lab.command([*deploy.K, "exec", deploy.POD, "-c", "kafka", "--", "sh", "-ec",
                    'test ! -e /var/run/kafka-health/trial-lock; '
                    'cat /var/run/kafka-health/target 2>/dev/null || echo health-validation-m1-b2']
                   ).strip() != "health-validation-m1-b2":
        raise RuntimeError("The active M1 deployment has a different observation target.")
    jar_bytes = base64.b64decode(cm["binaryData"]["m1.jar"], validate=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S-%f")
    folder = args.output / ("soak-batch-" + stamp)
    folder.mkdir(parents=True)
    jar = folder / "starting-m1.jar"
    jar.write_bytes(jar_bytes)
    starting = folder / "starting-m1"
    shutil.copytree(original_state, starting, ignore=shutil.ignore_patterns("add-fixture*", "stall.jar"))
    args.context, args.namespace, args.group = "docker-desktop", "kafka", "M1"
    soak.archive_deployment(args, folder)
    manifest = {"schedule": SCHEDULE, "parameters":soak.configuration(args),
                "starting_m1_jar_sha256":hashlib.sha256(jar_bytes).hexdigest(),
                "starting_state":str(starting),"status":"running","runs":[]}
    receipt = folder / "batch.json"
    lab.save(receipt, manifest)
    current = "M1"
    installed_state = starting
    args.output = folder / "trials"

    def install_m1(state):
        deployment_command("install", state, "--jar", jar)
        if soak.read_json(state / "overlay.json") != overlay:
            raise RuntimeError("The new M1 overlay differs from the saved starting deployment.")
        deployment_command("enforce", state)

    try:
        for number, (args.pair_id,args.group) in enumerate(SCHEDULE, start=1):
            if current != args.group:
                if args.group == "M0":
                    deployment_command("restore", installed_state)
                else:
                    installed_state = folder / f"m1-install-{number}"
                    install_m1(installed_state)
                current = args.group
            result = soak.run(args)
            manifest["runs"].append({"order":number,"pair_id":args.pair_id,"group":args.group,"directory":result.name})
            lab.save(receipt, manifest)
        for pair, a, b in (("P01",0,1),("P02",3,2)):
            m0 = args.output / manifest["runs"][a]["directory"]
            m1 = args.output / manifest["runs"][b]["directory"]
            lab.save(folder / (pair + ".json"), soak.compare(m0, m1))
        manifest["status"] = "complete"
    except (Exception, KeyboardInterrupt) as exc:
        manifest.update(status="incomplete", error=str(exc) or type(exc).__name__)
        raise
    finally:
        try:
            live_now = deploy.spec_fields(deploy.get("sts",deploy.STS))
            if live_now == original:
                if lab.command([*deploy.K, "get", "cm", deploy.CM, "--ignore-not-found", "-o", "name"]).strip():
                    # Finish a partial install or restore using the matching archived state.
                    if not (installed_state / "original.json").exists():
                        raise RuntimeError("Unexpected M1 ConfigMap on the original template. Inspect the batch state.")
                    active_cm = deploy.get("cm", deploy.CM)
                    if base64.b64decode(active_cm.get("binaryData", {}).get("m1.jar", "")) != jar_bytes:
                        raise RuntimeError("The remaining ConfigMap contains a different agent.")
                    deployment_command("restore", installed_state)
                installed_state = folder / "restored-m1"
                install_m1(installed_state)
            elif live_now == overlay:
                deployment_command("enforce", installed_state)
            else:
                raise RuntimeError("Unexpected template drift. Use the archived state to inspect before restoring.")
            restored = folder / "restored-deployment"
            restored.mkdir()
            soak.archive_deployment(argparse.Namespace(context="docker-desktop", namespace="kafka", group="M1"), restored)
            # Retain the restored observation state along with the initial configuration evidence.
            manifest["restored"] = True
        except Exception as exc:
            manifest.update(restored=False, restore_error=str(exc))
            raise
        finally:
            lab.save(receipt, manifest)
    print(receipt)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    soak.run_options(parser)
    parser.add_argument("--m1-state", type=Path, required=True,
                        help="Directory holding original.json and overlay.json for the live M1 installation.")
    batch(parser.parse_args())


if __name__ == "__main__":
    main()
