"""Stream a healthy Kafka soak trial and compare matched native and enhanced runs."""

import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
from statistics import median
import sys
import tempfile
import threading
import time
import uuid

import validate_health as lab
import soak_stall

POD = "bitnami-kafka-controller-2"
STATEFULSET = "bitnami-kafka-controller"
DIAGNOSTIC = re.compile(r"m[0-9a-f]{7}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
ACKS = "all"
MIN_ISR = 2


def archive_deployment(args, folder):
    sts = json.loads(lab.kubectl(args, "get", "sts", STATEFULSET, "-o", "json"))
    pods = [json.loads(lab.kubectl(args, "get", "pod", f"{STATEFULSET}-{i}", "-o", "json"))
            for i in range(3)]
    if sts["spec"]["replicas"] != 3 or any(
        not any(c["type"] == "Ready" and c["status"] == "True" for c in p["status"]["conditions"])
        for p in pods
    ):
        raise RuntimeError("The three Kafka Pods must be Ready before a soak trial.")
    kafka = [next(c for c in p["spec"]["containers"] if c["name"] == "kafka") for p in pods]
    native = [c["readinessProbe"].get("tcpSocket", {}).get("port") == "controller"
              and c["livenessProbe"].get("exec", {}).get("command") == ["pgrep", "-f", "kafka"]
              for c in kafka]
    if native != [True, True, args.group == "M0"]:
        raise RuntimeError("Unexpected native/enhanced probe placement.")
    target = kafka[2]
    sidecar = next(c for c in pods[2]["spec"]["containers"] if c["name"] == "health-sidecar")
    deployment = {"kafka": {k: target[k] for k in ("image", "resources")},
                  "sidecar": {k: sidecar[k] for k in ("image", "resources")},
                  "pod_uids": [p["metadata"]["uid"] for p in pods],
                  "kafka_images": [c["image"] for c in kafka],
                  "kafka_resources": [c["resources"] for c in kafka]}
    fixture = ("/opt/m1/stall.jar" if args.group == "M1" else "/opt/m0-validation/agent.jar")
    enable_stalls = getattr(args, "stall_cycles", 0) > 0
    agent = next((e.get("value") for e in target["env"] if e["name"] == "KAFKA_OPTS"), "")
    expected = ["-javaagent:" + fixture] if enable_stalls else []
    if args.group == "M1":
        expected.append("-javaagent:/opt/m1/m1.jar")
        digest = lab.kubectl(args, "exec", POD, "-c", "kafka", "--", "sha256sum", "/opt/m1/m1.jar")
        deployment["m1_jar_sha256"] = digest.split()[0]
    if agent.split() != expected:
        raise RuntimeError("Unexpected Kafka JVM agent configuration for this soak trial.")
    if enable_stalls:
        digest = lab.kubectl(args, "exec", POD, "-c", "kafka", "--", "sha256sum", fixture)
        deployment["stall_jar_sha256"] = digest.split()[0]
    lab.save(folder / "deployment.json", deployment)
    return deployment


def healthy(events, group):
    part = events.get("partition", {})
    return (part.get("leader") == 2 and set(part.get("isr", [])) == {0, 1, 2}
            and part.get("min_isr") == MIN_ISR
            and events.get("pod", {}).get("ready") is True
            and (group == "M0" or events.get("m1_round", {}).get("snapshot", {}).get("ready") == "true"))


def collect(args, trial, stop):
    """Track target Pod generations and copy M1 logs incrementally."""
    next_resources = next_rounds = 0.0
    watermark = lab.now_ms() - 5000
    while not stop.is_set():
        tick = time.monotonic()
        try:
            sample = lab.pod_sample(args)
            trial.emit("pod", **sample)
            args.uid, args.node = sample["uid"], sample["node"]
        except Exception as exc:
            trial.emit("collector_error", source="pod", error=str(exc))
        for source, sampler in (("probe", lab.probe_sample), ("resource", lab.resource_sample)):
            if source == "resource" and tick < next_resources:
                continue
            if source == "resource":
                next_resources = tick + args.resource_seconds
            try:
                trial.emit(source, **sampler(args))
            except Exception as exc:
                trial.emit("collector_error", source=source, error=str(exc))
        if args.group == "M1" and tick >= next_rounds:
            next_rounds = tick + args.round_seconds
            try:
                since = datetime.fromtimestamp(watermark / 1000 - 2, timezone.utc)
                logs = lab.kubectl(args, "logs", POD, "-c", "health-sidecar",
                                  "--since-time=" + since.isoformat(timespec="seconds"))
                for line in logs.splitlines():
                    if not line.startswith("M1_ROUND "):
                        continue
                    round_data = lab.parse_m1_round(line)
                    at = int(round_data["time"])
                    if round_data["topic"] == args.topic and at > watermark:
                        trial.emit("m1_round", at_ms=at, snapshot=round_data)
                        watermark = at
            except Exception as exc:
                trial.emit("collector_error", source="m1_round", error=str(exc))
        stop.wait(max(0, args.poll_seconds - (time.monotonic() - tick)))


def release_target(args, trial):
    if not getattr(args, "owns_target", False):
        return
    previous = getattr(args, "previous_target", None) or "health-validation-m1-b2"
    lab.kubectl(args, "exec", POD, "-c", "kafka", "--", "sh", "-ec",
                'root=/var/run/kafka-health; test "$(cat "$root/trial-lock/owner")" = "$1"; '
                'printf "%s" "$2" > "$root/target.new"; mv "$root/target.new" "$root/target"; '
                'rm "$root/trial-lock/owner"; rmdir "$root/trial-lock"', "sh", trial.run_id, previous)


def startup_check(args, trial, before, elapsed):
    latest = trial.latest()
    required = {"partition", "pod", "probe", "resource", "ack", "consume"}
    now = lab.now_ms()
    periods = {"partition": args.poll_seconds, "pod": args.poll_seconds, "probe": args.poll_seconds,
               "resource": args.resource_seconds, "ack": 5, "consume": 5}
    if args.group == "M1":
        periods["m1_round"] = args.round_seconds
    if any(now - latest.get(kind, {}).get("at_ms", 0) > 3000 * period for kind, period in periods.items()):
        raise RuntimeError("A required source did not provide fresh warm-up evidence.")
    if not required <= latest.keys() or not healthy(latest, args.group):
        raise RuntimeError("The target is not healthy at the end of warm-up.")
    counts = trial.counts() - before
    if counts["send"] / elapsed < args.rate * args.min_attempt_fraction:
        raise RuntimeError("The warm-up did not reach the configured minimum offered rate.")


def configuration(args):
    return {name: getattr(args, name) for name in
            ("rate", "payload_bytes", "max_pending", "seconds", "warmup_seconds", "tail_seconds",
             "poll_seconds", "resource_seconds", "round_seconds", "retention_ms",
             "min_attempt_fraction", "max_missing_fraction")} | {
                 name: getattr(args, name, value) for name, value in
                 (("stall_cycles", 0), ("stall_hold_seconds", 16), ("stall_interval_seconds", 40),
                  ("stall_first_seconds", 5))}


def run(args):
    prefix = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    run_id = prefix + "-" + uuid.uuid4().hex[:8]
    folder = args.output / run_id
    folder.mkdir(parents=True)
    print(f"Trial: {folder.resolve()}", flush=True)
    args.scenario, args.topic, args.partition, args.pod, args.broker_id = "healthy", None, 0, POD, 2
    # Batch invocations reuse their namespace across M1 and M0 arms.
    args.owns_target = False
    args.previous_target = None
    args.bootstrap, args.context, args.namespace, args.observer_port = "localhost:32000", "docker-desktop", "kafka", 32002
    args.capture_node_resource = True
    args.load_interval_ms = None
    args.healthy_seconds, args.fault_seconds, args.recovery_seconds = args.seconds, 0, args.tail_seconds
    args.classpath = os.pathsep.join((str(lab.TARGET / "classes"),
                                    (lab.TARGET / "validation-classpath.txt").read_text(encoding="utf-8").strip()))
    client_class = lab.TARGET / "classes/com/example/kafka/producer/ValidationClient.class"
    trial = lab.Trial(folder, run_id, stream_only=True)
    stop = threading.Event()
    workers = []
    collector = None
    manifest = {"run_id":run_id,"group":args.group,"pair_id":args.pair_id,
                "parameters":configuration(args),"status":"preparing"}
    lab.save(folder / "run.json", manifest)
    try:
        deploy = archive_deployment(args, folder)
        manifest.update(lab.prepare(args, trial))
        if manifest["original_min_isr"] != MIN_ISR or manifest["initial_replicas"] != 3:
            raise RuntimeError("Unexpected test-topic write conditions.")
        planned = (args.warmup_seconds + args.seconds + args.tail_seconds) * args.rate
        node_free = lab.resource_sample(args)["node_usage"]["fs_free_bytes"]
        budget = {"replicated_payload_bytes": planned * (args.payload_bytes + 36) * 3,
                  "journal_estimate_bytes": planned * 700, "node_free_bytes": node_free,
                  "output_free_bytes": shutil.disk_usage(folder).free}
        manifest["storage_budget"] = budget
        if (budget["replicated_payload_bytes"] > node_free * .8
                or budget["journal_estimate_bytes"] * 2 > budget["output_free_bytes"] * .8):
            raise RuntimeError("Insufficient headroom for the requested soak window and replay.")
        manifest.update(status="warming_up", deployment=deploy, acks=ACKS, idempotence=True,
                        client_sha256=hashlib.sha256(client_class.read_bytes()).hexdigest())
        manifest["source_hashes"][Path(__file__).name] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
        manifest["source_hashes"]["soak_stall.py"] = hashlib.sha256(
            Path(soak_stall.__file__).read_bytes()).hexdigest()
        lab.save(folder / "run.json", manifest)
        workers.append(trial.worker("metadata", lab.kafka_command(args, "observe",
                                                                 int(args.poll_seconds * 1000), args.observer_port)))
        workers.append(trial.worker("load", lab.kafka_command(args, "soak", args.rate, args.payload_bytes,
                                                              args.max_pending, args.seconds, args.tail_seconds)))
        collector = threading.Thread(target=collect, args=(args, trial, stop), name="soak-platform")
        collector.start()
        lab.wait_for_sources(trial, workers)
        trial.emit("warmup_start")
        baseline = trial.counts()
        began = time.monotonic()
        lab.wait_window(args.warmup_seconds, trial, workers)
        startup_check(args, trial, baseline, time.monotonic() - began)
        load, load_reader = workers[1]
        load.stdin.write("start\n")
        load.stdin.flush()
        deadline = time.monotonic() + args.seconds + args.tail_seconds + 25
        periods = {"partition": args.poll_seconds, "pod": args.poll_seconds, "probe": args.poll_seconds,
                   "resource": args.resource_seconds}
        if args.group == "M1":
            periods["m1_round"] = args.round_seconds
        cycle = 0
        config = manifest["parameters"]
        while load.poll() is None:
            if time.monotonic() >= deadline:
                raise TimeoutError("The load worker did not finish its window and drain.")
            if trial.error or workers[0][0].poll() is not None:
                raise RuntimeError("A Kafka collector failed.") from trial.error
            latest = trial.latest()
            if latest.get("consumer_error"):
                raise RuntimeError("The business consumer stopped collecting.")
            now = lab.now_ms()
            for kind, period in periods.items():
                if now - latest.get(kind, {}).get("at_ms", 0) > max(30_000, 6000 * period):
                    raise RuntimeError(f"Lost {kind} collection for an extended interval.")
            if cycle < config["stall_cycles"] and "window_start" in latest and "window_end" not in latest:
                offset = config["stall_first_seconds"] + cycle * config["stall_interval_seconds"]
                start = latest["window_start"]["at_ms"]
                if now >= start + offset * 1000:
                    stage = soak_stall.STAGES[cycle % len(soak_stall.STAGES)]
                    cycle += 1
                    if (healthy(latest, args.group)
                            and now + (args.stall_hold_seconds + 18) * 1000 < start + args.seconds * 1000):
                        args.stall_container_id = latest["pod"]["container_id"]
                        soak_stall.inject(args, trial, cycle, stage)
                    else:
                        trial.emit("soak_stall_skipped", cycle=cycle, stage=stage,
                                   reason="baseline not healthy or insufficient window remaining")
            time.sleep(.2)
        load_reader.join()
        if load.returncode != 0 or trial.error or "drain_end" not in trial.latest():
            raise RuntimeError("The load worker exited without a complete measurement and drain.")
        manifest["status"] = "complete"
    except (Exception, KeyboardInterrupt) as exc:
        manifest.update(status="incomplete", error=str(exc) or type(exc).__name__)
        raise
    finally:
        try:
            lab.stop_workers(workers)
        finally:
            stop.set()
            if collector is not None:
                collector.join()
            try:
                release_target(args, trial)
            except Exception as exc:
                manifest.update(status="incomplete", cleanup_error=str(exc))
                raise
            finally:
                trial.file.close()
                lab.save(folder / "run.json", manifest)
                if manifest["status"] == "complete":
                    lab.save(folder / "summary.json", summarize(folder))
    print(folder / "summary.json")
    return folder


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def event_stream(folder, run_id):
    with (folder / "events.jsonl").open(encoding="utf-8") as stream:
        for line in stream:
            event = json.loads(line)
            if event["run_id"] != run_id:
                raise ValueError("An event belongs to a different soak trial")
            yield event


def summarize(folder):
    """Use a disk-backed join for per-message data. Keep only low-rate samples in memory."""
    m = read_json(folder / "run.json")
    params = m["parameters"]
    markers, platform = {}, []
    with tempfile.TemporaryDirectory(prefix=".kafka-soak-", dir=folder) as temp:
        connection = sqlite3.connect(Path(temp) / "events.sqlite3")
        try:
            with connection:
                connection.execute("CREATE TABLE work (id TEXT PRIMARY KEY, sent INTEGER, ack INTEGER, "
                                   "failure TEXT, consumed INTEGER) WITHOUT ROWID")
                for e in event_stream(folder, m["run_id"]):
                    kind, at = e["kind"], e["at_ms"]
                    if kind in ("window_start", "window_end", "warmup_start", "drain_end"):
                        if kind in markers:
                            raise ValueError(f"Repeated marker: {kind}")
                        markers[kind] = at
                    elif kind == "send":
                        connection.execute("INSERT INTO work(id,sent) VALUES(?,?)", (e["id"], at))
                    elif kind == "ack":
                        connection.execute("UPDATE work SET ack=? WHERE id=?", (e["elapsed_us"], e["id"]))
                    elif kind == "send_error":
                        connection.execute("UPDATE work SET failure=? WHERE id=?", (e["error"], e["id"]))
                    elif kind == "consume":
                        connection.execute("UPDATE work SET consumed=COALESCE(consumed,?) WHERE id=?", (at,e["id"]))
                        if DIAGNOSTIC.fullmatch(e["id"]):
                            platform.append(dict(kind="diagnostic", at_ms=at))
                    elif kind == "load_skipped":
                        # Skipped slots don't have a sent message, but count towards generator pressure.
                        connection.execute("INSERT INTO work(id,sent,failure) VALUES(?,?,?)",
                                           (uuid.uuid4().hex, at, "@generator_skipped"))
                    else:
                        platform.append(e)
                start, stop = markers["window_start"], markers["window_end"]
                if not markers["warmup_start"] <= start < stop <= markers["drain_end"]:
                    raise ValueError("Invalid soak measurement boundaries")
                connection.execute("CREATE INDEX by_sent ON work (sent)")
                windows = [(at, min(at + 60_000, stop)) for at in range(start, stop, 60_000)]
                overall = window_summary(connection, platform, start, stop, params, m["group"])
                series = [window_summary(connection, platform, a, b, params, m["group"]) for a, b in windows]
                stall_cycles = []
                if params.get("stall_cycles"):
                    stall_cycles = soak_stall.report(platform, m["group"], params["stall_hold_seconds"], start, stop)
                    for cycle in stall_cycles:
                        if not cycle["verified_pause"]:
                            continue
                        window = window_summary(connection, platform, cycle["entered_ms"],
                                                cycle["released_ms"], params, m["group"])
                        cycle["background_business"] = window["business"]
                        cycle["observed_probe_failures"] = window["platform"]["probe_failures"]
                        cycle["non_baseline_partition_samples"] = window["platform"]["non_baseline_partition_samples"]
                        cycle["coverage_gaps"] = window["coverage_gaps"]
        finally:
            connection.close()
    marks_complete = m.get("status") == "complete"
    eligible = marks_complete and not overall["coverage_gaps"]
    result = {"run_id":m["run_id"],"group":m["group"],"pair_id":m["pair_id"],"status":m["status"],
              "coverage_complete":eligible,"markers":markers,"overall":overall,"windows":series}
    if params.get("stall_cycles"):
        result["stall_cycles"] = stall_cycles
        result["stall_cycles_skipped"] = [e for e in platform if e["kind"] == "soak_stall_skipped"]
    return result


def window_summary(db, platform, start, stop, params, group):
    selected = [e for e in platform if start <= e["at_ms"] < stop]
    args = (start, stop)
    seconds = (stop - start) / 1000
    attempts, acknowledgments, errors, delivered, skipped, timed_out = db.execute(
        "SELECT count(*) - count(CASE WHEN failure='@generator_skipped' THEN 1 END), count(ack), "
        "count(CASE WHEN failure NOT NULL AND failure!='@generator_skipped' THEN 1 END), "
        "count(CASE WHEN ack NOT NULL AND consumed-sent BETWEEN 0 AND 5000 THEN 1 END), "
        "count(CASE WHEN failure='@generator_skipped' THEN 1 END), "
        "count(CASE WHEN failure LIKE '%Timeout%' THEN 1 END) FROM work WHERE sent>=? AND sent<?",args).fetchone()
    p99 = None
    if acknowledgments:
        rank = (99 * acknowledgments + 99) // 100 - 1
        p99, = db.execute("SELECT ack FROM work WHERE sent>=? AND sent<? AND ack NOT NULL "
                          "ORDER BY ack LIMIT 1 OFFSET ?", (*args,rank)).fetchone()
    pods = [e for e in selected if e["kind"] == "pod"]
    gaps = []
    periods = {"partition":params["poll_seconds"],"pod":params["poll_seconds"],
               "probe":params["poll_seconds"],"resource":params["resource_seconds"]}
    if group == "M1":
        periods["m1_round"] = params["round_seconds"]
    for kind, period in periods.items():
        points = sorted(e["at_ms"] for e in selected if e["kind"] == kind)
        # Work in blocks so that a burst of samples cannot hide a long interruption.
        span = [start,*points,stop]
        missing = sum(max(0,(b-a)-period*1000) for a,b in zip(span,span[1:]))
        if not points or missing > (stop-start)*params["max_missing_fraction"]:
            gaps.append(kind)

    not_ready_ms, transitions, restart_count, replacements = 0, 0, 0, 0
    probe_failures, failure_intervals, failure_runs = Counter(), Counter(), Counter()
    failure_active = set()
    order = sorted(platform,key=lambda x:x["at_ms"])
    prev_pod = prev_probe = None
    for e in order:
        if e["at_ms"] >= stop:
            break
        is_inside = e["at_ms"] >= start
        if e["kind"] == "pod":
            if is_inside and prev_pod:
                if prev_pod["uid"] == e["uid"]:
                    restart_count += max(0, e["restart_count"] - prev_pod["restart_count"])
                else:
                    replacements += 1
                if prev_pod["ready"] and not e["ready"]:
                    transitions += 1
                if not prev_pod["ready"] and e["at_ms"]-prev_pod["at_ms"] <= periods["pod"]*3000:
                    not_ready_ms += e["at_ms"] - max(start,prev_pod["at_ms"])
            if prev_pod and (prev_pod["uid"],prev_pod["container_id"]) != (e["uid"],e["container_id"]):
                prev_probe = None
                failure_active.clear()
            prev_pod=e
        if e["kind"] == "probe":
            if is_inside and prev_probe and prev_probe["uid"] == e["uid"] and prev_probe["at_ms"] >= start:
                for probe in lab.PROBE_TYPES:
                    a = prev_probe["counts"].get(probe,{})
                    b = e["counts"].get(probe,{})
                    if all(b.get(key,0)>=n for key,n in a.items()):
                        delta = b.get("failed",0) - a.get("failed",0)
                        probe_failures[probe] += delta
                        failure_intervals[probe] += int(delta > 0)
                        if delta and probe not in failure_active:
                            failure_runs[probe] += 1
                            failure_active.add(probe)
                        if b.get("successful",0) > a.get("successful",0):
                            # Mixed samples do not disclose the ordering of individual results.
                            failure_active.discard(probe)
                    else:
                        failure_active.discard(probe)
            prev_probe=e
    if prev_pod and not prev_pod["ready"] and stop-prev_pod["at_ms"] <= periods["pod"]*3000:
        not_ready_ms += stop-max(start,prev_pod["at_ms"])
    resource_events = [e for e in selected if e["kind"] == "resource"]
    resources = lab.resources(resource_events, start, stop)
    for name, data in (("pod", [e["containers"] for e in resource_events]),
                       ("node", [{"node":e["node_usage"]} for e in resource_events if "node_usage" in e])):
        metrics = {}
        for key in ("cpu_cores","working_set_mib"):
            complete = [sum(c[key] for c in row.values()) for row in data
                        if row and all(c.get(key) is not None for c in row.values())]
            metrics[key] = {"median":median(complete) if complete else None, "samples":len(complete)}
        resources[name] = metrics
    return {"start_ms": start,"end_ms":stop,"seconds":seconds,
            "business":{"attempts":attempts,"attempts_per_s":attempts/seconds,
                        "confirmed":acknowledgments,"confirmed_per_s":acknowledgments/seconds,
                        "confirmed_mib_per_s":acknowledgments*params["payload_bytes"]/seconds/2**20,
                        "confirmation_rate":acknowledgments/attempts if attempts else None,
                        "failures":errors,"timeouts":timed_out,"unresolved":attempts-acknowledgments-errors,
                        "consumer_delivered_5s":delivered,"ack_p99_us":p99,
                        "generator_slots_skipped":skipped,
                        "offered_rate_below_threshold":attempts/seconds < params["rate"]*params["min_attempt_fraction"]},
            "platform":{"probe_failures":{k:probe_failures[k] for k in lab.PROBE_TYPES},
                        "probe_failure_intervals":{k:failure_intervals[k] for k in lab.PROBE_TYPES},
                        "probe_sampled_failure_runs":{k:failure_runs[k] for k in lab.PROBE_TYPES},
                        "pod_ready_samples":sum(e["ready"] for e in pods),
                        "not_ready_intervals":transitions,"not_ready_observed_ms":not_ready_ms,
                        "container_restart_increments":restart_count,"pod_replacements":replacements,
                        "non_baseline_partition_samples":sum(e.get("leader")!=2 or set(e.get("isr",[]))!={0,1,2}
                                                             or e.get("min_isr")!=MIN_ISR for e in selected
                                                             if e["kind"]=="partition"),
                        "diagnostic_records_observed":sum(e["kind"]=="diagnostic" for e in selected),
                        "m1_unknown_rounds":sum(any(e["snapshot"].get(k)=="UNKNOWN" for k in ("exec","disk","isr"))
                                                for e in selected if e["kind"]=="m1_round"),
                        "collector_errors":dict(Counter(e.get("source",e["kind"]) for e in selected
                                                if e["kind"] in ("collector_error","metadata_error","consumer_error")))},
            "resources":resources,"coverage_gaps":gaps}


def compare(left, right):
    a, b = (read_json(f / "run.json") for f in (left,right))
    fields = ("pair_id","parameters","context","namespace","target_broker","observer_port",
              "original_min_isr","initial_replicas","kafka_image","source_hashes","client_sha256","acks","idempotence")
    mismatch = [key for key in fields if a.get(key) is None or a.get(key) != b.get(key)]
    mismatch.extend("kafka_" + key for key in ("images","resources")
                    if a.get("deployment",{}).get("kafka_"+key) != b.get("deployment",{}).get("kafka_"+key))
    if a["parameters"].get("stall_cycles"):
        jar_a = a["deployment"].get("stall_jar_sha256")
        if not jar_a or jar_a != b["deployment"].get("stall_jar_sha256"):
            mismatch.append("stall_jar_sha256")
    for name in ("startupProbe","readinessProbe","livenessProbe"):
        timing = ("initialDelaySeconds","periodSeconds","timeoutSeconds","failureThreshold","successThreshold")
        if any(a["probes"][name].get(k) != b["probes"][name].get(k) for k in timing):
            mismatch.append(name + " timing")
    if (a["group"],b["group"]) != ("M0","M1") or a["run_id"] == b["run_id"]:
        raise ValueError("Supply two distinct directories with M0 first and M1 second.")
    summaries = [summarize(f) for f in (left,right)]
    x,y = [s["overall"]["business"] for s in summaries]
    keys = ("confirmed_per_s","confirmed_mib_per_s","confirmation_rate","ack_p99_us","timeouts")
    comparable = not mismatch and all(s["coverage_complete"] for s in summaries)
    m0, m1 = [s["overall"] for s in summaries]
    resource_delta = {}
    for container in m0["resources"].keys() & m1["resources"].keys():
        for metric in m0["resources"][container].keys() & m1["resources"][container].keys():
            before = m0["resources"][container][metric]["median"]
            after = m1["resources"][container][metric]["median"]
            if comparable and before is not None and after is not None:
                resource_delta.setdefault(container, {})[metric] = after - before
    return {"pair_id":a["pair_id"],"comparable":comparable,"mismatches":mismatch,
            "run_order":sorted(((m["started_utc"],m["group"],m["run_id"]) for m in (a,b))),
            "m1_minus_m0_business":{k:y[k]-x[k] for k in keys if comparable and x[k] is not None and y[k] is not None},
            "m1_minus_m0_resource_medians":resource_delta,
            "m1_minus_m0_platform":{k:m1["platform"][k]-m0["platform"][k] for k in
                                    ("not_ready_observed_ms","container_restart_increments","pod_replacements")
                                    if comparable},
            "runs":dict(zip(("M0","M1"),summaries))}


def run_options(parser):
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rate", type=int, required=True, help="Target business messages per second")
    parser.add_argument("--payload-bytes", type=int, default=1024)
    parser.add_argument("--max-pending", type=int, default=2048)
    parser.add_argument("--seconds", type=int, default=7200)
    parser.add_argument("--warmup-seconds", type=int, default=120)
    parser.add_argument("--tail-seconds", type=int, default=8)
    parser.add_argument("--poll-seconds", type=float, default=2)
    parser.add_argument("--resource-seconds", type=float, default=5)
    parser.add_argument("--round-seconds", type=float, default=10)
    parser.add_argument("--retention-ms", type=int, default=43_200_000)
    parser.add_argument("--min-attempt-fraction", type=float, default=.95)
    parser.add_argument("--max-missing-fraction", type=float, default=.2)
    parser.add_argument("--stall-cycles", type=int, default=0,
                        help="Alternate execution and append pauses within this run.")
    parser.add_argument("--stall-hold-seconds", type=int, default=16)
    parser.add_argument("--stall-interval-seconds", type=int, default=40)
    parser.add_argument("--stall-first-seconds", type=int, default=5)


def validate(args):
    if not (1 <= args.rate <= 100_000 and 1 <= args.payload_bytes <= 512 * 1024
            and 1 <= args.max_pending <= 65_536 and args.seconds >= 10
            and args.warmup_seconds >= 10 and args.tail_seconds >= 6 and args.poll_seconds >= 1
            and args.resource_seconds >= 5 and args.round_seconds >= 3
            and args.retention_ms >= 1000 * (args.warmup_seconds + args.seconds + args.tail_seconds)
            and 0 < args.min_attempt_fraction <= 1 and 0 <= args.max_missing_fraction < 1):
        raise ValueError("Invalid soak parameters. Retention must cover the full trial.")
    cycles = getattr(args, "stall_cycles", 0)
    if cycles:
        hold, interval, first = args.stall_hold_seconds, args.stall_interval_seconds, args.stall_first_seconds
        if not (cycles > 0 and 12 <= hold <= 90 and interval >= hold + 22 and first >= 1
                and first + (cycles - 1) * interval + hold + 20 <= args.seconds):
            raise ValueError("The window must cover all pauses, marker deadlines and recovery intervals.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    live = actions.add_parser("run",help="Run one arm against the currently deployed Kafka.")
    run_options(live)
    live.add_argument("--group", choices=("M0","M1"), required=True)
    live.add_argument("--pair-id", required=True)
    offline = actions.add_parser("summarize",help="Recompute metrics from the event journal.")
    offline.add_argument("folder", type=Path)
    pairs = actions.add_parser("compare",help="Recompute and compare one M0/M1 pair.")
    pairs.add_argument("m0", type=Path)
    pairs.add_argument("m1", type=Path)
    args = parser.parse_args()
    if args.action == "run":
        validate(args)
        run(args)
    elif args.action == "summarize":
        print(json.dumps(summarize(args.folder), indent=2))
    else:
        print(json.dumps(compare(args.m0,args.m1), indent=2))


if __name__ == "__main__":
    main()
