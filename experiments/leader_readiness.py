"""Run the matched cold-start and role-transition regression on the disposable lab cluster."""
import argparse
import base64
import hashlib
import json
import re
import shutil
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from validate_health import save, command, now_ms
import cold_start

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from m1 import deploy


def metadata(topic):
    desc = deploy.kafka_tool("kafka-topics", "--describe", "--topic", topic)
    match = re.search(r"Leader:\s*(\d+)\s+Replicas:\s*([0-9,]+)\s+Isr:\s*([0-9,]+)", desc)
    if not match:
        raise RuntimeError("Target partition metadata is missing")
    return {"at_ms": now_ms(), "leader": int(match[1]), "replicas": list(map(int, match[2].split(","))),
            "isr": sorted(map(int, match[3].split(",")))}


def wait(check, limit=65):
    deadline = time.monotonic() + limit
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except RuntimeError:
            pass
        time.sleep(1)
    raise RuntimeError("Timed out waiting for the required observation")


def sample_decision():
    out = command([*deploy.K, "exec", deploy.POD, "-c", "kafka", "--",
                   "cat", "/var/run/kafka-health/decision"])
    return dict(line.split("=", 1) for line in out.splitlines() if "=" in line)


def decision(topic, role, ready):
    result = sample_decision()
    if (result.get("topic") == topic and result.get("writeRole") == role
            and result.get("ready") == str(ready).lower()
            and 0 <= now_ms() - int(result["time"]) <= 8000):
        if not ready or cold_start.pod_status()["ready"]:
            return result
    return None


def target(topic):
    command([*deploy.K, "exec", deploy.POD, "-c", "kafka", "--", "sh", "-ec",
             'd=/var/run/kafka-health; test ! -e "$d/trial-lock"; '
             'printf "%s" "$1" > "$d/target.new"; mv "$d/target.new" "$d/target"', "sh", topic])


def migrate(topic, leader):
    order = [leader] + [b for b in (0, 1, 2) if b != leader]
    payload = json.dumps({"version": 1, "partitions": [{"topic": topic, "partition": 0, "replicas": order}]},
                         separators=(",", ":"))
    command([*deploy.K, "exec", deploy.STS + "-0", "-c", "kafka", "--", "sh", "-ec",
             'f=$(mktemp); trap \'rm -f "$f"\' EXIT; printf "%s" "$1" > "$f"; '
             'unset JMX_PORT KAFKA_JMX_OPTS; '
             '/opt/bitnami/kafka/bin/kafka-reassign-partitions.sh --bootstrap-server localhost:9092 '
             '--reassignment-json-file "$f" --execute', "sh", payload], timeout=25)

    def stable(required):
        current = metadata(topic)
        return current if current["replicas"] == order and current["isr"] == [0, 1, 2] and (
            required is None or current["leader"] == required) else None

    wait(lambda: stable(None))
    deploy.kafka_tool("kafka-leader-election", "--election-type", "preferred", "--topic", topic, "--partition", "0")
    return wait(lambda: stable(leader))


def matched_cold_start(root, group, topic):
    observations = []
    stop = threading.Event()

    def sample():
        while not stop.is_set():
            try:
                observations.append(metadata(topic))
            except Exception as exc:
                observations.append({"at_ms": now_ms(), "error": str(exc)})
            stop.wait(1)

    first = metadata(topic)
    assert first["leader"] == 0 and first["isr"] == [0, 1, 2]
    thread = threading.Thread(target=sample)
    thread.start()
    try:
        cold_start.run(argparse.Namespace(output=root / group, pair_id="remote-leader", group=group, timeout=65))
    finally:
        stop.set()
        thread.join()
        save(root / (group + "-metadata.json"), [first, *observations, metadata(topic)])
    result = json.loads((root / group / "summary.json").read_text())
    assert result["complete"] and len(observations) >= 2
    # An ISR change is expected during a container restart. The Leader must remain on Broker 0.
    assert all(x.get("leader") == 0 for x in (first, *observations, metadata(topic)))
    print(group, result, flush=True)
    return result


def run(root, input_state, jar):
    root = root.resolve()
    initial = root / "starting"
    shutil.copytree(input_state, initial)
    cm = deploy.get("cm", deploy.CM)
    assert cm["data"]["mode"] == "enforce" and set(cm["binaryData"]) == {"m1.jar"}
    assert deploy.spec_fields(deploy.get("sts", deploy.STS)) == json.loads((initial / "overlay.json").read_text())
    old_jar = root / "starting-m1.jar"
    old_jar.write_bytes(base64.b64decode(cm["binaryData"]["m1.jar"], validate=True))
    assert all(p["status"]["readyReplicas"] == 3 for p in [deploy.get("sts", deploy.STS)])
    topic = "health-validation-role-" + datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    revised = root / "deployed"
    result = {"topic": topic, "new_jar_sha256": hashlib.sha256(jar.read_bytes()).hexdigest()}
    try:
        deploy.kafka_tool("kafka-topics", "--create", "--topic", topic, "--replica-assignment", "0:1:2",
                          "--config", "min.insync.replicas=2", "--config", "retention.ms=3600000")
        wait(lambda: metadata(topic)["isr"] == [0, 1, 2])
        command([sys.executable, "m1/deploy.py", "restore", str(initial)], timeout=420)
        print("M0 restored, starting cold boot", flush=True)
        result["M0"] = matched_cold_start(root, "M0", topic)
        command([sys.executable, "m1/deploy.py", "install", str(revised), "--jar", str(jar)], timeout=420)
        command([sys.executable, "m1/deploy.py", "enforce", str(revised)], timeout=180)
        target(topic)
        result["remote_before_restart"] = wait(lambda: decision(topic, "REMOTE_LEADER", True))
        print("Revised M1 ready with remote Leader, starting cold boot", flush=True)
        result["M1"] = matched_cold_start(root, "M1", topic)
        result["local_before_migration"] = migrate(topic, 2)
        result["local_before_decision"] = wait(lambda: decision(topic, "LOCAL_LEADER", True))
        result["remote"] = migrate(topic, 0)
        result["remote_decision"] = wait(lambda: decision(topic, "REMOTE_LEADER", True))
        result["returned"] = migrate(topic, 2)
        result["returned_decision"] = wait(lambda: decision(topic, "LOCAL_LEADER", True))
        missing = topic + "-absent"
        target(missing)
        def unknown_after_two_rounds():
            state = decision(missing, "UNKNOWN", False)
            return state if state and state["diskMissing"] == "2" else None

        result["unknown_decision"] = wait(unknown_after_two_rounds)
        assert result["unknown_decision"]["disk"] == "UNKNOWN"
        target(topic)
        result["after_missing"] = wait(lambda: decision(topic, "LOCAL_LEADER", True))
        target("health-validation-m1-b2")
        deploy.default_target()
        result["restored_target"] = wait(lambda: decision("health-validation-m1-b2", "LOCAL_LEADER", True))
        result["status"] = "complete"
    except (Exception, KeyboardInterrupt) as exc:
        result.update(status="incomplete", error=str(exc))
        save(root / "result.json", result)
        try:
            live = deploy.spec_fields(deploy.get("sts", deploy.STS))
            native = json.loads((initial / "original.json").read_text())
            if live != native:
                state = revised if revised.exists() else initial
                command([sys.executable, "m1/deploy.py", "restore", str(state)], timeout=420)
            rollback = root / "rollback"
            command([sys.executable, "m1/deploy.py", "install", str(rollback), "--jar", str(old_jar)], timeout=420)
            command([sys.executable, "m1/deploy.py", "enforce", str(rollback)], timeout=180)
        finally:
            raise
    finally:
        save(root / "result.json", result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--m1-state", type=Path, required=True)
    parser.add_argument("--jar", type=Path, required=True)
    args = parser.parse_args()
    run(args.output, args.m1_state.resolve(), args.jar.resolve())
