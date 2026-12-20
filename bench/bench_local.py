"""Windows single-process, loopback-only benchmark. Requires websockets >=14.

  python -B bench/bench_local.py --baseline old-mock.exe --candidate new-mock.exe
  python -B bench/bench_local.py --baseline old-mock.exe --blocks 1 --turns 4

Use binaries built with --features mock only. Each gets a separate temporary
home, state database and local WebSocket upstream. No production endpoint,
provider account, or credentials are used. Output is sanitized JSONL.

One long-lived process per build. After warm-up, matched blocks alternate
which build runs first. Latency includes local HTTP and the synthetic WS
reply, excluding Python request construction. CPU and memory cover only the
Rust child. Windows process CPU counters are quantized; compare summed CPU
over multiple blocks, not isolated short runs. The accompanying cycle counts
are process totals, not a conversion to time. Memory peaks are sampled.
"""

import argparse
import concurrent.futures
import contextlib
import ctypes as ct
import http.client
import json
import logging
import math
import os
from pathlib import Path
import secrets
import statistics
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
from unittest.mock import patch
import uuid

import stress_local as local
from bench_three import ProcessMeter, Window


CASES = ("history_1mib", "tool_history", "concurrent")
MIB = 1 << 20
TOOL_COUNT = 128
WARM_TURNS = 2

if os.name == "nt":
    get_cycles = ct.WinDLL("kernel32", use_last_error=True).QueryProcessCycleTime
    get_cycles.argtypes = (ct.c_void_p, ct.POINTER(ct.c_uint64))
    get_cycles.restype = ct.c_int


class InvalidRun(Exception):
    pass


def check(ok, reason):
    if not ok:
        raise InvalidRun(reason)


def cycles(meter):
    value = ct.c_uint64()
    check(get_cycles(meter.handle, ct.byref(value)), "cycle_count_unavailable")
    return value.value


def encode(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=True).encode()


def arguments(i):
    return {"index": i, "options": {"active": True, "offset": i * 8}, "text": "a" * 6144}


def tool_history():
    # 32 prior batches. Results arrive in reverse order within each batch.
    messages = [{"role": "user", "content": "Review synthetic observations."}]
    for start in range(0, TOOL_COUNT, 4):
        calls = [{"id": f"call_{i}", "type": "function",
                  "function": {"name": f"lookup_{i % 24}", "arguments": encode(arguments(i)).decode()}}
                 for i in range(start, start + 4)]
        messages.append({"role": "assistant", "content": None, "tool_calls": calls})
        for i in reversed(range(start, start + 4)):
            messages.append({"role": "tool", "tool_call_id": f"call_{i}",
                             "content": f"result-{i}:" + "b" * 2048})
    tools = [{"type": "function", "function": {
        "name": f"lookup_{i}", "description": "Synthetic query. " * 240,
        "parameters": {"type": "object", "properties": {
            "index": {"type": "integer"}, "options": {"type": "object"},
            "text": {"type": "string"}}, "required": ["index", "options", "text"]}}}
        for i in range(24)]
    return messages, tools


class CheckedLoopback(local.Loopback):
    def __init__(self):
        super().__init__("")
        self.lanes = {}
        self.cache_owners = {}

    def respond(self, ws, request):
        if request.get("generate") is False:
            return super().respond(ws, request)
        items = request["input"]
        user = items[-1]
        text = user["content"][-1]["text"]
        marker = text.rsplit("\n", 1)[-1]
        mode, lane, turn, token = local.MARKER.fullmatch(marker).groups()
        lane, turn = int(lane), int(turn)
        parent = request.get("previous_response_id")
        cache = request.get("prompt_cache_key")
        check(mode == "normal" and user["role"] == "user" and cache, "bad_input")
        check(request["model"] == local.MODEL and request["reasoning"]["effort"] == "max"
              and request.get("service_tier", "default") == "default", "bad_policy")
        with self.lock:
            check(self.cache_owners.setdefault(cache, lane) == lane, "cache_cross_talk")
            if turn == 0:
                check(lane not in self.lanes and not parent, "repeated_first_turn")
                if lane == 0:
                    check(len(text) == MIB, "history_shrank")
                if lane == 1:
                    calls = [v for v in items if v["type"] == "function_call"]
                    results = [v for v in items if v["type"] == "function_call_output"]
                    check(len(calls) == len(results) == TOOL_COUNT and len(request["tools"]) == 24,
                          "missing_tool_history")
                    for i, (call, result) in enumerate(zip(calls, results)):
                        check(call["call_id"] == result["call_id"] == f"call_{i}"
                              and json.loads(call["arguments"]) == arguments(i)
                              and result["output"] == f"result-{i}:" + "b" * 2048, "tool_order")
            else:
                check(self.lanes.get(lane) == (turn - 1, token, cache, ws), "wrong_lane_or_socket")
                check(self.known.get(parent) == (lane, turn - 1, token), "wrong_parent")
                check(len(items) == 1 and text == marker, "replayed_history")
            self.lanes[lane] = (turn, token, cache, ws)
        return super().respond(ws, request)


class Lane:
    def __init__(self, client, index, token, stack):
        self.conn = http.client.HTTPConnection(local.HOST, client.port, timeout=15)
        stack.callback(self.conn.close)
        self.headers = {"Authorization": "Bearer " + client.key, "Content-Type": "application/json",
                        "X-Client-Product": "WorkBuddy", "X-Conversation-Id": str(uuid.uuid4())}
        self.index, self.token, self.turn = index, token, 0
        self.history = [{"role": "system", "content": local.SYSTEM}]
        self.options = {"model": local.MODEL, "stream": True, "stream_options": {"include_usage": True},
                        "service_tier": "default", "reasoning_effort": "max"}
        if index == 1:
            messages, self.options["tools"] = tool_history()
            self.history.extend(messages)
        self.payload = local.synthetic_payload(1024 if index == 0 else 64 if index > 1 else 0)
        self.last_size = 0

    def prepare(self):
        marker = f"SYNTH_normal_{self.index}_{self.turn}_{self.token}"
        content = local.user_text(self.payload if self.turn == 0 else "", marker)
        user = {"role": "user", "content": content}
        body = encode({**self.options, "messages": [*self.history, user]})
        check(len(body) > self.last_size and (self.index > 1 or len(body) >= MIB), "history_shrank")
        return marker, user, body, {**self.headers, "X-Request-Id": str(uuid.uuid4())}

    def ask(self, prepared):
        marker, user, body, headers = prepared
        start = local.clock()
        self.conn.request("POST", "/v1/chat/completions", body, headers)
        first = None
        chunks, phase, response_id = [], "open", None
        with self.conn.getresponse() as response:
            check(response.status == 200, "bad_http_status")
            for line in response:
                if not line.startswith(b"data:"):
                    continue
                data = line[5:].strip()
                if data == b"[DONE]":
                    check(phase == "finished", "bad_done")
                    phase = "done"
                    continue
                event = json.loads(data)
                check(not event.get("error") and phase != "done", "stream_failure")
                response_id = response_id or event.get("id")
                check(response_id and event.get("id") == response_id, "response_id_changed")
                for choice in event["choices"]:
                    check(phase == "open" and choice["index"] == 0, "bad_choice")
                    delta = choice.get("delta") or {}
                    check(not delta.get("tool_calls"), "unexpected_tools")
                    if delta.get("content"):
                        if first is None:
                            first = local.clock()
                        chunks.append(delta["content"])
                    if choice.get("finish_reason"):
                        check(choice["finish_reason"] == "stop", "bad_finish")
                        phase = "finished"
        end = local.clock()
        answer = "".join(chunks)
        check(first is not None and phase == "done" and answer == marker, "wrong_text_or_order")
        self.history.extend([user, {"role": "assistant", "content": answer}])
        self.turn += 1
        self.last_size = len(body)
        return ((first - start) * 1000, (end - start) * 1000, len(body))


def launch(stack, root, label, path, tokens):
    mock = CheckedLoopback()
    server = stack.enter_context(local.serve(mock.handle, local.HOST, 0, max_size=8 << 20,
                                             close_timeout=0.5, open_timeout=3))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    client = local.launch("rust", SimpleNamespace(rust_mock=path), root / label,
                          server.socket.getsockname()[1], stack)
    meter = ProcessMeter(client.proc.pid)
    stack.callback(meter.close)
    lanes = [Lane(client, i, token, stack) for i, token in enumerate(tokens)]
    return mock, meter, dict(zip(CASES, ([lanes[0]], [lanes[1]], lanes[2:])))


def percentile(values, fraction):
    return round(sorted(values)[math.ceil(len(values) * fraction) - 1], 3)


def summary(rows, windows):
    cpu_ms = sum(w["cpu_ms"] for w in windows)
    cpu_cycles = sum(w["cycles"] for w in windows)
    first, done, lengths = zip(*rows)
    return dict(requests=len(rows), bytes_min=min(lengths), bytes_max=max(lengths),
                incremental=sum(w["incremental"] for w in windows),
                first_ms=round(statistics.median(first), 3), first_p95_ms=percentile(first, 0.95),
                total_ms=round(statistics.median(done), 3), total_p95_ms=percentile(done, 0.95),
                cpu_ms=round(cpu_ms, 3), cpu_ms_per_request=round(cpu_ms / len(rows), 5),
                cpu_cycles=cpu_cycles, cpu_cycles_per_request=round(cpu_cycles / len(rows)),
                working_peak_mib=max(w["working_peak_mib"] for w in windows),
                private_peak_mib=max(w["private_peak_mib"] for w in windows),
                samples=sum(w["samples"] for w in windows))


def measure(pool, instance, case, turns, sample_ms, warm=False):
    mock, meter, groups = instance
    lanes = groups[case]
    before = mock.snapshot()
    results = []
    with Window(meter, sample_ms / 1000) as window:
        start_cycles = cycles(meter)
        for _ in range(turns):
            jobs = [(lane, lane.prepare()) for lane in lanes]
            if len(jobs) == 1:
                results.append(jobs[0][0].ask(jobs[0][1]))
            else:
                futures = [pool.submit(lane.ask, args) for lane, args in jobs]
                results.extend(f.result() for f in futures)
        used_cycles = cycles(meter) - start_cycles
    stats = mock.snapshot() - before
    expected = len(lanes) * turns
    check(stats["creates"] == expected and stats["incremental"] == expected - (len(lanes) if warm else 0)
          and not any(stats[k] for k in ("mock_error", "replays", "unknown_parent", "cross_session_parent",
                                         "cross_session_history", "stale_parent", "invalid_input")), "invalid_sequence")
    check(not window.errors and "cpu_ms" in window.metrics, "sampling_failure")
    window.metrics.update(cycles=used_cycles, incremental=stats["incremental"])
    return results, window.metrics


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--baseline", type=Path, required=True)
    p.add_argument("--candidate", type=Path)
    p.add_argument("--blocks", type=int, default=4)
    p.add_argument("--turns", type=int, default=12)
    p.add_argument("--sessions", type=int, default=4)
    p.add_argument("--sample-ms", type=int, default=5)
    args = p.parse_args()
    if os.name != "nt":
        p.error("the single-process meter requires Windows")
    if not (1 <= args.blocks <= 20 and 1 <= args.turns <= 100 and 2 <= args.sessions <= 16
            and 1 <= args.sample_ms <= 100):
        p.error("use 1..20 blocks, 1..100 turns, 2..16 concurrent sessions and 1..100 ms sampling")
    logging.getLogger("websockets.server").disabled = True
    builds = {"baseline": args.baseline}
    if args.candidate:
        builds["candidate"] = args.candidate
    tokens = [secrets.token_hex(12) for _ in range(args.sessions + 2)]
    groups = {(name, case): ([], []) for name in builds for case in CASES}
    local.emit("config", loopback=True, paid_requests=0, sessions=args.sessions, turns=args.turns,
               blocks=args.blocks, sample_ms=args.sample_ms, warmup_turns=WARM_TURNS,
               mock_delay_ms=0, historical_tool_calls=TOOL_COUNT, builds=list(builds))
    with tempfile.TemporaryDirectory(prefix="wb-local-") as temp, contextlib.ExitStack() as stack:
        pool = stack.enter_context(concurrent.futures.ThreadPoolExecutor(max_workers=args.sessions))
        runners = {name: launch(stack, Path(temp), name, path, tokens) for name, path in builds.items()}
        # Isolate the override to stress_local's binding, not Python's time module.
        with patch.object(local, "time", SimpleNamespace(time=time.time, sleep=lambda _: None)):
            for case in CASES:
                for instance in runners.values():
                    measure(pool, instance, case, WARM_TURNS, args.sample_ms, warm=True)
            for block in range(args.blocks):
                order = list(builds)
                if block % 2:
                    order.reverse()
                for case in CASES:
                    for name in order:
                        rows, metrics = measure(pool, runners[name], case, args.turns, args.sample_ms)
                        group, windows = groups[name, case]
                        group.extend(rows)
                        windows.append(metrics)
                        local.emit("block", build=name, case=case, block=block+1,
                                   **summary(rows, [metrics]))
    for (name, case), (rows, windows) in groups.items():
        local.emit("summary", build=name, case=case, status="pass", **summary(rows, windows))


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        local.emit("error", status="fail", reason=str(exc) if isinstance(exc, InvalidRun) else type(exc).__name__)
        sys.exit(1)
