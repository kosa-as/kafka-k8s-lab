"""Run one targeted pause at a time and attribute detections to Broker stage evidence."""

from datetime import datetime, timezone
import subprocess
import uuid

import validate_health as lab

STAGES = ("execution_enter", "append_enter")


def inject(args, trial, cycle, stage):
    marker = str(uuid.uuid4())
    started = lab.now_ms()
    trial.emit("soak_stall_requested", cycle=cycle, stage=stage, marker=marker)
    fields = [args.topic, stage, str(started + 12_000), str(args.stall_hold_seconds * 1000), "1", marker]
    try:
        lab.kubectl(args, "exec", args.pod, "-c", "kafka", "--", "sh", "-ec",
                    'p=/tmp/health-validation-stall; test ! -e "$p"; umask 077; '
                    'printf "%s %s %s %s %s %s\n" "$1" "$2" "$3" "$4" "$5" "$6" > "$p.new"; '
                    'mv "$p.new" "$p"', "sh", *fields)
        trial.emit("soak_stall_armed", cycle=cycle)
        try:
            lab.command(lab.kafka_command(args, "soak-marker", marker, args.payload_bytes),
                        timeout=args.stall_hold_seconds + 18)
            trial.emit("soak_marker_result", cycle=cycle, acknowledged=True)
        except (RuntimeError, subprocess.TimeoutExpired) as exc:
            trial.emit("soak_marker_result", cycle=cycle, acknowledged=False, error=str(exc))
    finally:
        lab.kubectl(args, "exec", args.pod, "-c", "kafka", "--", "sh", "-ec",
                    'p=/tmp/health-validation-stall; if test -e "$p"; then '
                    'read -r topic stage deadline duration limit marker < "$p"; '
                    'test "$marker" = "$1"; rm -f "$p"; fi', "sh", marker)

    since = datetime.fromtimestamp(started / 1000 - 5, timezone.utc).isoformat(timespec="seconds")
    for previous in (False, True):
        if previous and trial.latest().get("pod", {}).get("container_id") == args.stall_container_id:
            continue
        extra = ["--previous"] if previous else []
        try:
            logs = lab.kubectl(args, "logs", args.pod, "-c", "kafka", "--since-time=" + since, *extra)
        except (RuntimeError, subprocess.TimeoutExpired) as exc:
            trial.emit("collector_error", source="broker_stage", cycle=cycle, error=str(exc))
            continue
        for line in logs.splitlines():
            if line.startswith("HEALTH_STALL\t"):
                _, timestamp, topic, phase, message = line.split("\t")
                if topic == args.topic and message == marker:
                    trial.emit("soak_broker_stage", at_ms=int(timestamp), cycle=cycle, stage=phase, marker=marker)


def report(events, group, hold_seconds, start, stop):
    requests = [e for e in events if e["kind"] == "soak_stall_requested"]
    stages = {}
    for e in events:
        if e["kind"] == "soak_broker_stage":
            stages.setdefault(e["cycle"], {}).setdefault(e["stage"], set()).add(e["at_ms"])
    rounds = [e for e in events if e["kind"] == "m1_round"]
    pods = sorted((e for e in events if e["kind"] == "pod"), key=lambda e:e["at_ms"])
    result = []
    for event in requests:
        cycle = event["cycle"]
        phase = stages.get(cycle, {})
        enters, leaves = phase.get("stall_enter", set()), phase.get("stall_release", set())
        entered = next(iter(enters)) if len(enters) == 1 else None
        released = next(iter(leaves)) if len(leaves) == 1 else None
        field = "exec" if event["stage"] == STAGES[0] else "disk"
        item = dict(cycle=cycle, requested_stage=event["stage"], marker=event["marker"],
                    entered_ms=entered, released_ms=released, classification="unverified",
                    verified_pause=False, confirmation_delay_ms=None)
        if entered is not None and start <= entered < stop:
            if released is not None and entered <= released <= stop:
                item["held_ms"] = released - entered
                execution = phase.get(STAGES[0], set())
                append = phase.get(STAGES[1], set())
                if field == "exec":
                    observed_stage = any(at <= entered for at in execution) and any(at >= released for at in append)
                else:
                    observed_stage = any(e <= a <= entered for e in execution for a in append)
                    observed_stage &= any(at >= released for at in phase.get("append_complete", set()))
                item["verified_pause"] = observed_stage and item["held_ms"] >= hold_seconds * 1000 - 500
                item["classification"] = ("confirmed" if item["verified_pause"] else
                                          "shortened" if observed_stage else "stage_unverified")
            else:
                item["classification"] = "entered_without_observed_release"
            end = min(released, stop) if released is not None else stop
            previous_pod = next((e for e in reversed(pods) if e["at_ms"] < entered), None)
            samples = [e for e in pods if entered <= e["at_ms"] <= end]
            item["pod_samples"] = len(samples)
            item["not_ready_observed"] = any(not e["ready"] for e in samples) if samples else None
            item["container_change_observed"] = (
                any(e["container_id"] != previous_pod["container_id"] for e in samples)
                if previous_pod and samples else None)
            if group == "M1":
                candidates = [e for e in rounds if entered <= e["at_ms"] <= end]
                # The matching pending key ties the confirmed stage to this injection.
                previous = [e for e in rounds if e["at_ms"] < entered]
                last = max(previous, key=lambda e:e["at_ms"], default=None)
                clean = (last is not None and entered - last["at_ms"] <= 5000
                         and last["snapshot"].get(field+"Fault") == "0")
                matches = [e["at_ms"] for e in candidates
                           if e["snapshot"].get(field+"Fault") == "2"
                           and e["snapshot"].get(field+"Pending") == event["marker"]]
                if matches and clean:
                    item["confirmation_delay_ms"] = min(matches) - entered
                item["detection"] = ("detected" if item["confirmation_delay_ms"] is not None
                                     else "unconfirmed" if candidates and clean else "indeterminate")
                item["observed_rounds"] = len(candidates)
                item["matching_pending_rounds"] = sum(
                    e["snapshot"].get(field+"Pending") == event["marker"] for e in candidates)
                item["stage_failure_rounds"] = sum(e["snapshot"].get(field) == "FAIL" for e in candidates)
                if field == "disk":
                    item["append_failure_without_exec_progress_rounds"] = sum(
                        e["snapshot"].get("disk") == "FAIL" and e["snapshot"].get("exec") != "OK"
                        for e in candidates)
        result.append(item)
    return result
