import json
import argparse
import base64
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import soak
import soak_pair
import soak_stall
import validate_health as lab


class SoakTest(unittest.TestCase):
    def test_stall_report_requires_phase_and_matching_confirmation(self):
        marker = "target"
        events = [
            dict(kind="m1_round", at_ms=100, snapshot={"diskFault": "0"}),
            dict(kind="soak_stall_requested", cycle=1, stage="append_enter", marker=marker),
            *[dict(kind="soak_broker_stage", cycle=1, stage=stage, at_ms=at)
              for stage, at in (("execution_enter", 999), ("append_enter", 1000),
                                ("stall_enter", 1003), ("stall_release", 17003),
                                ("append_complete", 17004))],
            dict(kind="m1_round", at_ms=4000, snapshot={"diskFault": "2", "diskPending": "other"}),
            dict(kind="m1_round", at_ms=5000, snapshot={"diskFault": "2", "diskPending": marker}),
        ]
        result, = soak_stall.report(events, "M1", 16, 0, 20000)
        self.assertTrue(result["verified_pause"])
        self.assertEqual(result["confirmation_delay_ms"], 3997)
        self.assertEqual(result["detection"], "detected")
        events.pop(2)
        result, = soak_stall.report(events, "M1", 16, 0, 20000)
        self.assertEqual(result["classification"], "stage_unverified")
        self.assertFalse(result["verified_pause"])

    def test_stream_trial_keeps_latest_without_buffering_records(self):
        with tempfile.TemporaryDirectory() as tmp:
            trial = lab.Trial(Path(tmp), "run", stream_only=True)
            try:
                for i in range(3):
                    trial.emit("send", at_ms=i, id=str(i))
                self.assertEqual(trial.latest()["send"]["id"], "2")
                self.assertEqual(trial.counts()["send"], 3)
                self.assertEqual(trial.events, [])
            finally:
                trial.file.close()
            self.assertEqual(len(list(soak.event_stream(Path(tmp), "run"))), 3)

    def test_replay_counts_tail_results_and_preserves_probe_generations(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            params = dict(poll_seconds=2, resource_seconds=5, round_seconds=3, rate=1,
                          payload_bytes=1024, min_attempt_fraction=.9, max_missing_fraction=.3)
            lab.save(folder / "run.json", dict(run_id="r", group="M0", pair_id="p",
                                                status="complete", parameters=params))
            entries = []

            def emit(kind, at_ms, **kwargs):
                entries.append(dict(run_id="r", kind=kind, at_ms=at_ms, **kwargs))

            emit("warmup_start", 0)
            emit("send", 500, id="warmup")
            emit("window_start", 1000)
            emit("send", 1010, id="business-a")
            emit("consume", 1100, id="business-a")
            emit("ack", 1150, id="business-a", elapsed_us=140000)
            emit("load_skipped", 3000)
            emit("consume", 4000, id="m1234567-1234-1234-1234-123456789abc")
            emit("send", 5900, id="business-b")
            emit("window_end", 6000)
            emit("ack", 6500, id="business-b", elapsed_us=600000)
            emit("consume", 7000, id="business-b")
            emit("drain_end", 14000)
            for at, generation, ready, restarts, failures in (
                    (1000, "a", True, 0, 10), (3000, "a", False, 0, 11), (5000, "b", True, 1, 0)):
                emit("pod", at, uid="pod", container_id=generation, ready=ready, restart_count=restarts)
                emit("probe", at, uid="pod", counts={"Readiness":{"failed":failures},"Liveness":{"failed":0}})
                emit("partition", at, leader=2, isr=[2,0,1], min_isr=2)
            emit("resource", 1100, containers={})
            (folder / "events.jsonl").write_text("".join(json.dumps(e)+"\n" for e in entries), encoding="utf-8")

            result = soak.summarize(folder)
            self.assertTrue(result["coverage_complete"])
            totals = result["overall"]
            self.assertEqual(totals["business"]["attempts"], 2)
            self.assertEqual(totals["business"]["confirmed"], 2)
            self.assertEqual(totals["business"]["ack_p99_us"], 600000)
            self.assertEqual(totals["business"]["consumer_delivered_5s"], 2)
            self.assertEqual(totals["business"]["generator_slots_skipped"], 1)
            self.assertEqual(totals["platform"]["diagnostic_records_observed"], 1)
            self.assertEqual(totals["platform"]["container_restart_increments"], 1)
            self.assertEqual(totals["platform"]["probe_failures"]["Readiness"], 1)
            self.assertEqual(totals["platform"]["not_ready_observed_ms"], 2000)

    def test_batch_restores_m1_if_first_m0_trial_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            state = folder / "state"
            state.mkdir()
            original, overlay = {"template": "native"}, {"template": "enhanced"}
            lab.save(state / "original.json", original)
            lab.save(state / "overlay.json", overlay)
            calls, live = [], overlay
            args = argparse.Namespace(output=folder / "results", m1_state=state)

            def change(action, path, *unused):
                nonlocal live
                calls.append(action)
                if action == "restore":
                    live = original
                if action == "install":
                    live = overlay
                    path.mkdir()
                    lab.save(path / "overlay.json", overlay)

            def kube(parts):
                return "health-validation-m1-b2" if "exec" in parts else ""

            cm = {"data": {"mode": "enforce"}, "binaryData": {"m1.jar": base64.b64encode(b"m1").decode()}}
            with (
                patch.object(soak, "validate"),
                patch.object(soak, "configuration", return_value={}),
                patch.object(soak, "archive_deployment"),
                patch.object(soak_pair.deploy, "get", side_effect=lambda kind, _: cm if kind == "cm" else live),
                patch.object(soak_pair.deploy, "spec_fields", side_effect=lambda value: value),
                patch.object(lab, "command", side_effect=kube),
                patch.object(soak_pair, "deployment_command", side_effect=change),
                patch.object(soak, "run", side_effect=RuntimeError("arm interrupted"))
            ):
                with self.assertRaisesRegex(RuntimeError, "arm interrupted"):
                    soak_pair.batch(args)
            receipt = soak.read_json(next((folder / "results").glob("*/batch.json")))
            self.assertEqual(calls, ["restore", "install", "enforce"])
            self.assertEqual(receipt["status"], "incomplete")
            self.assertTrue(receipt["restored"])
