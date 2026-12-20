"""Loopback-only compression A/B. This test collects numeric transfer fields, never payloads."""
import contextlib
import json
import logging
from pathlib import Path
import statistics as st
import sys
import tempfile
import secrets
import time
from types import SimpleNamespace
from unittest.mock import patch

import bench_local as bench


def compare(binary, blocks):
    src = bench.local
    base_env = src.environment
    base_child = src.child
    logging.getLogger("websockets.server").disabled = True
    with tempfile.TemporaryDirectory() as directory, contextlib.ExitStack() as stack:
        root = Path(directory)
        labels = ["off", "on"]
        tokens = [secrets.token_hex(12) for _ in range(4)]
        runners, traces = {}, {}
        for label in labels:
            def env(tmp):
                settings = base_env(tmp)
                settings["WB_RS_WS_DEFLATE"] = "1" if label == "on" else "0"
                return settings

            path = root / (label + ".log")
            sink = stack.enter_context(path.open("wb"))
            traces[label] = path

            def child(cmd, tmp, env):
                # Only redirect the isolated mock's numeric stderr.
                from subprocess import Popen
                from unittest.mock import patch as change
                def invoke(*a, **kw):
                    return Popen(*a, **dict(kw, stderr=sink))
                with change.object(src.subprocess, "Popen", invoke):
                    return base_child(cmd, tmp, env)

            with patch.object(src, "environment", env), patch.object(src, "child", child):
                runners[label] = bench.launch(stack, root, label, binary, tokens)
        mock_time = SimpleNamespace(time=time.time, sleep=lambda _: None)
        with patch.object(src, "time", mock_time):
            for label in labels:
                for lane in runners[label][2][bench.CASES[0]] + runners[label][2][bench.CASES[1]]:
                    lane.ask(lane.prepare())
            def entries(label):
                rows = []
                for line in traces[label].read_text(encoding="utf8").splitlines():
                    if line.startswith("timing "):
                        r = json.loads(line[7:])
                        assert r["deflate"] == (label == "on") and r["wire_bytes"] > 0
                        rows.append(r)
                return rows

            for label in labels:
                assert len(entries(label)) == 2
                print(json.dumps(dict(setting=label, full_upload_bytes=[r["wire_bytes"] for r in entries(label)])))
            for scenario in bench.CASES[:2]:
                counters = {label: dict(latency=[], cpu=0, wire=[], send=[]) for label in labels}
                for block in range(blocks):
                    for label in (labels if block % 2 == 0 else labels[::-1]):
                        meter, lanes = runners[label][1:]
                        lane = lanes[scenario][0]
                        values = counters[label]
                        before = bench.cycles(meter)
                        for _ in range(12):
                            values["latency"].append(lane.ask(lane.prepare())[0])
                        values["cpu"] += bench.cycles(meter) - before
                        turns = entries(label)[-12:]
                        assert all(r["mode"] == "delta" for r in turns)
                        values["wire"].extend(t["wire_bytes"] for t in turns)
                        values["send"].extend(t["send_us"] for t in turns)
                for label, values in counters.items():
                    count = len(values["latency"])
                    print(json.dumps(dict(scenario=scenario, setting=label, requests=count,
                                          cpu_cycles=round(values["cpu"]/count),
                                          first_ms=round(st.median(values["latency"]), 3),
                                          send_us=st.median(values["send"]),
                                          wire_bytes=st.median(values["wire"]))))


if __name__ == "__main__":
    compare(Path(sys.argv[1]).resolve(), 6)
