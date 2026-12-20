"""Matched Windows benchmark for the Go and Rust Chat endpoints and native Codex.

Use Python 3.10+ with WB_BENCH_KEY in the process environment. WB_BENCH_GO_KEY
can override it for an isolated Go control instance. Output is JSONL
on stdout. No key, PID, prompt, response text or exception body is printed.
  python -B bench/bench_three.py --go-pid 123 --rust-pid 456
  python -B bench/bench_three.py --rust-only --rust-pid 456 --groups 4
  python -B bench/bench_three.py --self-test

One native app-server serves all groups. Thread preparation is timed separately.
Text uses a new conversation and a follow-up. The tool case uses a separate
conversation with two deterministic, client-dispatched lookups. CPU is kernel
plus user time. Memory peaks are sampled. Native totals cover the dedicated
Windows job. Each bridge is measured by its supplied process handle only, so
other clients concurrently using that service will affect its measurements.
With --native-timing the new app-server emits only WebSocket timing diagnostics.
Anonymous native_timing records follow the summaries after stderr is drained.
Engine counters are cumulative as reported by the server. Do not sum them.
"""

import argparse
import contextlib
import ctypes as ct
import hashlib
import json
import math
import os
from pathlib import Path
import re
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from unittest.mock import patch

sys.dont_write_bytecode = True
import workbuddy_latency as latency
import workbuddy_tools as tools

emit = latency.emit
clock = time.perf_counter
CLIENTS = ("native", "go", "rust")
CASES = ("text1", "text2", "tools")
MIB = 1024 * 1024


class Memory(ct.Structure):
    _fields_ = [("cb", ct.c_uint32), ("faults", ct.c_uint32)] + [
        (field, ct.c_size_t) for field in
        ("peak", "working", "qpp", "qp", "qpnp", "qnp", "page", "page_peak", "private")
    ]


class Accounting(ct.Structure):
    _fields_ = [(name, ct.c_int64) for name in ("user", "kernel", "period_user", "period_kernel")] + [
        (name, ct.c_uint32) for name in ("faults", "total", "active", "terminated")
    ]


class Members(ct.Structure):
    _fields_ = [("assigned", ct.c_uint32), ("count", ct.c_uint32), ("pids", ct.c_size_t * 512)]


if os.name == "nt":
    kernel = ct.WinDLL("kernel32", use_last_error=True)
    ptr, word, tick = ct.c_void_p, ct.c_uint32, ct.c_uint64

    def bind(name, restype, *types):
        fn = getattr(kernel, name)
        fn.restype, fn.argtypes = restype, types
        return fn

    open_process = bind("OpenProcess", ptr, word, ct.c_int, word)
    close_handle = bind("CloseHandle", ct.c_int, ptr)
    get_times = bind("GetProcessTimes", ct.c_int, ptr, ptr, ptr, ptr, ptr)
    get_memory = bind("K32GetProcessMemoryInfo", ct.c_int, ptr, ptr, word)
    get_exit = bind("GetExitCodeProcess", ct.c_int, ptr, ptr)
    create_job = bind("CreateJobObjectW", ptr, ptr, ct.c_wchar_p)
    assign_job = bind("AssignProcessToJobObject", ct.c_int, ptr, ptr)
    query_job = bind("QueryInformationJobObject", ct.c_int, ptr, ct.c_int, ptr, word, ptr)
    in_job = bind("IsProcessInJob", ct.c_int, ptr, ptr, ptr)


def checked(value):
    if not value:
        raise ct.WinError(ct.get_last_error())
    return value


def memory(handle):
    data = Memory()
    data.cb = ct.sizeof(data)
    checked(get_memory(handle, ct.byref(data), data.cb))
    return data.working, data.private


class ProcessMeter:
    def __init__(self, pid):
        self.handle = checked(open_process(0x1010, False, pid))  # Query limited info and VM_READ.

    def close(self):
        close_handle(self.handle)

    def sample(self):
        status = word()
        checked(get_exit(self.handle, ct.byref(status)))
        if status.value != 259:  # STILL_ACTIVE
            raise RuntimeError("target exited")
        t = [tick() for _ in range(4)]
        checked(get_times(self.handle, *(ct.byref(x) for x in t)))
        return (t[2].value + t[3].value) / 10000, *memory(self.handle), 1, 0


class JobMeter:
    """The child alone joins this unnamed job, with no limits or kill semantics."""
    def __init__(self, child):
        self.handle = checked(create_job(None, None))
        try:
            checked(assign_job(self.handle, int(child._handle)))
        except Exception:
            self.close()
            raise

    def close(self):
        close_handle(self.handle)

    def sample(self):
        acc, members = Accounting(), Members()
        for info, cls in ((acc, 1), (members, 3)):
            checked(query_job(self.handle, cls, ct.byref(info), ct.sizeof(info), None))
        if not members.count:
            raise RuntimeError("native process exited")
        working = private = missed = 0
        for pid in members.pids[:members.count]:
            handle = open_process(0x1010, False, pid)
            if not handle:
                missed += 1
                continue
            try:
                member = ct.c_int()
                checked(in_job(handle, self.handle, ct.byref(member)))
                if not member.value:
                    missed += 1
                    continue
                w, p = memory(handle)
                working += w
                private += p
            except OSError:
                missed += 1  # A short-lived child may exit between enumeration and sampling.
            finally:
                close_handle(handle)
        return (acc.user + acc.kernel) / 10000, working, private, members.count, missed


class Window:
    def __init__(self, meter, interval):
        self.meter, self.interval = meter, interval
        self.stop = threading.Event()
        self.rows = []
        self.errors = 0
        self.metrics = {}

    def capture(self):
        try:
            self.rows.append((clock(), *self.meter.sample()))
        except Exception:
            self.errors += 1

    def poll(self):
        while not self.stop.wait(self.interval):
            self.capture()

    def __enter__(self):
        self.capture()
        self.worker = threading.Thread(target=self.poll, daemon=True)
        self.worker.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.worker.join()
        self.capture()
        self.metrics = {"samples": len(self.rows), "sampling_errors": self.errors}
        if len(self.rows) < 2:
            return
        first, last = self.rows[0], self.rows[-1]
        elapsed = (last[0] - first[0]) * 1000
        cpu = last[1] - first[1]
        self.metrics.update(window_ms=round(elapsed, 2), cpu_ms=round(cpu, 3),
                            cpu_one_core_pct=round(100 * cpu / max(0.001, elapsed), 3),
                            processes_peak=max(row[4] for row in self.rows),
                            partial_memory_samples=sum(row[5] > 0 for row in self.rows))
        for i, name in ((2, "working"), (3, "private")):
            peak = max(row[i] for row in self.rows)
            self.metrics[name + "_start_mib"] = round(first[i] / MIB, 3)
            self.metrics[name + "_peak_mib"] = round(peak / MIB, 3)
            self.metrics[name + "_increase_mib"] = round((peak - first[i]) / MIB, 3)


class NativeTiming:
    """Join diagnostics by ephemeral in-memory thread/turn tags, never by arrival time."""

    target = "codex_api::responses_websocket_timing"
    counts = ("num_engine_calls", "num_sampled_tokens_total", "engine_total_prompt_tokens_total",
              "websocket_output_text_delta_count")
    durations = ("server_timing_total_ms", "pre_inference_ms", "client_tool_pause_total_ms",
                 "engine_service_total_ms", "engine_iapi_ttft_total_ms", "engine_service_ttft_total_ms",
                 "engine_iapi_tbt_across_engine_calls_ms", "engine_service_tbt_across_engine_calls_ms",
                 "responses_duration_excl_engine_and_client_tool_time_ms",
                 "total_turn_time_s", "websocket_output_text_delta_tbt_ms", "xapi_validation_time_s")

    def __init__(self):
        self.salt = os.urandom(32)
        self.frames = {}
        self.samples = {}
        self.first_case = {}
        self.invalid = 0
        self.reader = None
        self.active = None

    def tag(self, value):
        if not isinstance(value, str) or not 0 < len(value) <= 256:
            raise ValueError
        return hashlib.blake2b(value.encode(), key=self.salt, digest_size=16).digest()

    def register(self, thread, turn, sample):
        thread_tag = self.tag(thread)
        key = (thread_tag, self.tag(turn))
        self.first_case.setdefault(thread_tag, sample)
        # If an identifier is reused unexpectedly, discard ambiguous matches.
        self.samples[key] = sample if key not in self.samples else None

    def collect(self, line):
        if self.target.encode() not in line:
            return
        event = json.loads(line)
        if event.get("target") != self.target:
            return
        f = event["fields"]
        if f.get("message") != "responses websocket timing" or f.get("model") != latency.MODEL:
            return
        warmup = f["warmup"]
        if type(warmup) is not bool or type(f["connection_reused"]) is not bool:
            raise ValueError
        key = (self.tag(f["thread_id"]), None if warmup else self.tag(f["turn_id"]))
        payload = json.loads(f["payload"])
        if payload.get("type") != "responsesapi.websocket_timing":
            return
        fields = payload["timing_metrics"]
        if not isinstance(fields, dict):
            raise ValueError
        stats = dict(warmup=warmup, connection_reused=f["connection_reused"],
                     previous_response_present=bool(f.get("previous_response_id")))
        for k in self.counts:
            if type(fields.get(k)) is int and 0 <= fields[k] < 2**53:
                stats[k] = fields[k]
        for k in self.durations:
            v = fields.get(k)
            if type(v) in (int, float) and 0 <= v < 2**53 and math.isfinite(v):
                stats[k] = round(v, 3)
        self.frames.setdefault(key, []).append(stats)

    def read(self, stream):
        try:
            for line in stream:
                try:
                    self.collect(line)
                except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
                    self.invalid += 1
        except (OSError, ValueError):
            self.invalid += 1

    def publish(self):
        if self.reader is not None:
            self.reader.join(timeout=5)
            if self.reader.is_alive():
                emit(event="native_timing_status", status="stderr_unfinished")
                return
        missing = 0
        for key, sample in self.samples.items():
            if sample is None:
                continue
            labels = {k: sample[k] for k in ("group", "position", "case", "client")}
            if self.first_case[key[0]] is sample:
                for n, frame in enumerate(self.frames.pop((key[0], None), ()), 1):
                    emit(event="native_timing", **labels, timing_index=n, scope="thread_warmup", **frame)
            frames = self.frames.pop(key, ())
            for n, frame in enumerate(frames, 1):
                emit(event="native_timing", **labels, timing_index=n, scope="turn", **frame)
            if not frames or len(frames) != sample.get("model_rounds"):
                missing += 1
                emit(event="native_timing_status", **labels, status="missing" if not frames else "count_mismatch",
                     observed=len(frames), expected=sample.get("model_rounds"))
        emit(event="native_timing_status", status="finished", malformed=self.invalid,
             unmatched=sum(map(len, self.frames.values())), incomplete_samples=missing)
        self.frames.clear()
        self.first_case.clear()
        self.samples.clear()

    def spawn(self, *args, **kwargs):
        # Only the dedicated Codex process gets this filter. Never inspect its
        # other stderr or opt into request, protocol, body or handshake tracing.
        env = kwargs["env"].copy()
        env.pop("WB_BENCH_KEY", None)
        env.pop("WB_BENCH_GO_KEY", None)
        env.update(RUST_LOG=f"off,{self.target}=trace", LOG_FORMAT="json")
        args = ([*args[0], "-c", "features.runtime_metrics=true"], *args[1:])
        kwargs.update(env=env, stderr=subprocess.PIPE)
        proc = subprocess.Popen(*args, **kwargs)
        self.reader = threading.Thread(target=self.read, args=(proc.stderr,), daemon=True)
        self.reader.start()
        return proc


class Native(tools.NativeTools):
    tool_mode = False
    meter = None
    diagnostics = None

    def __enter__(self):
        if self.diagnostics is None:
            return super().__enter__()
        # Reuse the test helper's command, session isolation and environment
        # overrides. Replace only its module-local launcher during startup.
        from types import SimpleNamespace
        launcher = SimpleNamespace(**(vars(subprocess) | {"Popen": self.diagnostics.spawn}))
        with patch.object(latency, "subprocess", launcher):
            return super().__enter__()

    def _send(self, obj):
        super()._send(obj)
        if (self.tool_mode and getattr(self, "active", False)
                and (obj.get("result") or {}).get("success") is True):
            # Client-side handoff only. The app-server still assembles its WS request.
            self.timing.returned()

    def rpc(self, method, params):
        # Bind only our dedicated process, before sending initialize.
        if method == "initialize":
            self.meter = JobMeter(self.proc)
        if method == "thread/start" and not self.tool_mode:
            return latency.Native.rpc(self, method, params)
        result = super().rpc(method, params)
        if method == "turn/start" and self.diagnostics is not None and self.diagnostics.active is not None:
            self.diagnostics.register(params["threadId"], result[0]["turn"]["id"], self.diagnostics.active)
        return result

    def __exit__(self, *args):
        try:
            super().__exit__(*args)
        finally:
            if self.meter:
                self.meter.close()
            if self.diagnostics is not None:
                self.diagnostics.publish()

    def _event(self, deadline):
        at, ev = super()._event(deadline)
        p = ev.get("params") or {}
        if self.tool_mode and getattr(self, "active", False) and p.get("threadId") == self.thread:
            method = ev.get("method")
            if method == "thread/tokenUsage/updated":
                usage = (p.get("tokenUsage") or {}).get("last") or {}
                if usage.get("outputTokens"):
                    self.timing.record_usage(usage.get("inputTokens"), usage.get("cachedInputTokens"),
                                             usage.get("outputTokens"), usage.get("reasoningOutputTokens"))
            if method in ("item/agentMessage/delta", "item/reasoning/summaryTextDelta"):
                self.timing.observe(at, p.get("delta"), method == "item/agentMessage/delta")
        return at, ev

    @contextlib.contextmanager
    def session(self, messages, tool_mode):
        self.tool_mode, self.thread, self.active = tool_mode, None, False
        try:
            yield self.prepare(messages)
        finally:
            self.active = False
            if self.thread:
                self.release()

    def lookup(self, messages):
        self.timing = ToolTiming()
        return self.timing.complete(self.measure_tools(messages))


class ToolTiming:
    def __init__(self):
        self.start = clock()
        self.first = self.text = None
        self.last_return = self.after_text = self.last_usage = None

    def returned(self):
        self.last_return = clock()
        self.after_text = None
        self.last_usage = None

    def record_usage(self, prompt, cached, output, reasoning):
        if self.last_return is not None:
            self.last_usage = dict(input=prompt, cached=cached, output=output, reasoning=reasoning)

    def observe(self, at, delta, text):
        if not isinstance(delta, str) or not delta.strip():
            return
        elapsed = round((at - self.start) * 1000, 2)
        if self.first is None:
            self.first = elapsed
        if text and self.text is None:
            self.text = elapsed
        if text and self.last_return is not None and at >= self.last_return and self.after_text is None:
            self.after_text = round((at - self.last_return) * 1000, 2)

    def complete(self, result):
        arrivals = (self.first, result["first_tool_ms"])
        result["first_delta_ms"] = min((t for t in arrivals if t is not None), default=None)
        result["first_text_ms"] = self.text
        if self.last_return is not None:
            result["handoff_to_text_ms"] = self.after_text
            result["handoff_to_done_ms"] = round(result["total_ms"] - (self.last_return - self.start) * 1000, 2)
            result["final_usage"] = self.last_usage
        if result.get("call_gap_ms") is not None:
            result["after_tools_ms"] = round(result["total_ms"] - result["first_tool_ms"] - result["call_gap_ms"], 2)
        return result


class ObservedStream:
    def __init__(self, response, timing):
        self.response, self.timing = response, timing
        self.status = response.status

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.response.close()

    def __iter__(self):
        for line in self.response:
            at = clock()
            yield line
            if line.startswith(b"data:") and line[5:].strip().startswith(b"{"):
                chunk = json.loads(line[5:])
                u = chunk.get("usage")
                if u:
                    self.timing.record_usage(u.get("prompt_tokens"), (u.get("prompt_tokens_details") or {}).get("cached_tokens"),
                                             u.get("completion_tokens"), (u.get("completion_tokens_details") or {}).get("reasoning_tokens"))
                for choice in chunk.get("choices", []):
                    delta = choice.get("delta") or {}
                    self.timing.observe(at, delta.get("reasoning_content"), False)
                    self.timing.observe(at, delta.get("content"), True)


class ObservedConnection:
    def __init__(self, connection, timing, typed_return=False, reformat=False):
        self.connection, self.timing = connection, timing
        self.count = 0
        self.typed_return = typed_return
        self.reformat = reformat

    def request(self, *args, **kwargs):
        self.count += 1
        if self.count > 1:
            if self.reformat:
                method, url, body, headers = args
                q = json.loads(body)
                for item in q["messages"]:
                    for call in item.get("tool_calls") or []:
                        fn = call["function"]
                        fn["arguments"] = json.dumps(json.loads(fn["arguments"]), indent=2, sort_keys=True)
                # The function definitions and the returned text values are unchanged.
                q["tools"] = json.loads(json.dumps(q["tools"], sort_keys=True))
                args = method, url, json.dumps(q).encode(), headers
            if self.typed_return:
                method, url, body, headers = args
                q = json.loads(body)
                history = q["messages"]
                first = len(history)
                while first and history[first-1]["role"] == "tool":
                    first -= 1
                if first == len(history):
                    raise ValueError("missing tool results")
                for message in history[first:]:
                    message["content"] = [{"type": "text", "text": message["content"]}]
                history[first:] = reversed(history[first:])
                args = method, url, json.dumps(q).encode(), headers
            self.timing.returned()
        self.connection.request(*args, **kwargs)

    def getresponse(self):
        return ObservedStream(self.connection.getresponse(), self.timing)


class Chat(tools.ChatTools):
    @contextlib.contextmanager
    def session(self, messages, tool_mode):
        try:
            yield 0.0
        except Exception:
            self.conn.close()
            raise

    def lookup(self, messages):
        original, timing = self.conn, ToolTiming()
        self.conn = ObservedConnection(original, timing, getattr(self, "typed_return", False),
                                       getattr(self, "reformat", False))
        try:
            return timing.complete(self.measure_tools(messages))
        finally:
            self.conn = original


def safe_error(exc):
    # Do not include raw transport exceptions, request fields or server output.
    if isinstance(exc, latency.BenchmarkError):
        code = re.fullmatch(r"bridge HTTP (\d{3})", str(exc))
        if code:
            return "http_" + code[1]
        for marker in ("tier", "usage", "model", "timeout", "tool", "sandbox", "thread/start", "turn/start"):
            if marker in str(exc):
                return "benchmark_" + marker.replace("/", "_")
        return "benchmark_error"
    return type(exc).__name__


def fingerprint(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True).encode()).hexdigest()[:16]


def group_tasks(seed, group, rows):
    history = latency.history_for(seed, group, rows)
    text = []
    for i in (1, 2):
        expected = f"BENCH {i:04d} OK"
        history.append({"role": "user", "content": f"Reply exactly with {expected}"})
        text.append((f"text{i}", history.copy(), expected, fingerprint(history)))
        history.append({"role": "assistant", "content": expected})
    tool_history = latency.history_for(seed, group, rows)
    tool_history[0]["content"] = tools.SYSTEM
    digest = fingerprint([tool_history, tools.QUESTION, tools.TOOL, tools.DESCRIPTION, tools.SCHEMA])
    return (text, [("tools", tool_history, None, digest)])


def measure_group(client, meter, tasks, info, interval):
    is_tool = tasks[0][0] == "tools"
    initial = tasks[0][1] if is_tool else tasks[0][1][:-1]
    conversation = str(uuid.uuid4())
    attempts = []
    try:
        with client.session(initial, is_tool) as setup:
            for case, messages, expected, digest in tasks:
                row = dict(info, case=case, history_hash=digest, setup_ms=setup if case != "text2" else 0)
                if attempts and not attempts[-1]["exact"]:
                    row.update(status="skipped", exact=False, reason="prerequisite_failed")
                else:
                    window = Window(meter, interval)
                    diagnostics = getattr(client, "diagnostics", None)
                    if diagnostics is not None:
                        diagnostics.active = row
                    try:
                        with window:
                            if is_tool:
                                result = client.lookup(messages)
                            else:
                                result = client.measure(messages, expected, conversation)
                                result.update(calls=0, parallel=None, model_rounds=1)
                        row.update(result)
                        row["status"] = "ok" if result["exact"] else "incorrect"
                    except Exception as exc:
                        row.update(status="failed", exact=False, reason=safe_error(exc))
                        if isinstance(client, Chat):
                            client.conn.close()
                    finally:
                        if diagnostics is not None:
                            diagnostics.active = None
                    row["resources"] = window.metrics
                attempts.append(row)
                emit(event="sample", **row)
    except Exception as exc:
        if attempts:
            emit(event="cleanup_error", **info, reason=safe_error(exc))
        for case, _, _, digest in tasks[len(attempts):]:
            row = dict(info, case=case, history_hash=digest, status="setup_failed",
                       exact=False, reason=safe_error(exc))
            attempts.append(row)
            emit(event="sample", **row)
    return attempts


def summarize(rows, names):
    for name in names:
        for case in CASES:
            selected = [r for r in rows if r["client"] == name and r["case"] == case]
            if not selected:
                continue
            ok = [r for r in selected if r["exact"]]
            stats = dict(samples=len(selected), correct=len(ok),
                         failed=sum(r["status"] in ("failed", "setup_failed") for r in selected),
                         skipped=sum(r["status"] == "skipped" for r in selected),
                         incorrect=sum(r["status"] == "incorrect" for r in selected),
                         correct_pct=round(100 * len(ok) / len(selected), 2))
            if case == "tools":
                stats["parallel_count"] = sum(r["parallel"] for r in ok)
            fields = ("first_delta_ms", "first_text_ms", "first_tool_ms", "total_ms",
                      "input_tokens", "cached_tokens", "output_tokens", "reasoning_tokens",
                      "model_rounds", "calls", "after_tools_ms", "handoff_to_text_ms", "handoff_to_done_ms")
            for key in fields:
                if ok and all(r.get(key) is not None for r in ok):
                    values = [r[key] for r in ok]
                    stats[key + "_median"] = round(statistics.median(values), 3)
                    if key.endswith("_tokens"):
                        stats[key + "_sum"] = sum(values)
            for key in ("cpu_ms", "cpu_one_core_pct", "working_peak_mib", "private_peak_mib",
                        "working_increase_mib", "private_increase_mib"):
                if ok and all(key in r["resources"] for r in ok):
                    values = [r["resources"][key] for r in ok]
                    stats[key + "_median"] = round(statistics.median(values), 3)
                    if key.endswith("_peak_mib"):
                        stats[key + "_max"] = max(values)
            emit(event="summary", client=name, case=case, **stats)


def benchmark(clients, meters, args):
    interval = args.sample_ms / 1000
    names = tuple(name for name in (*CLIENTS, "control") if name in clients)
    if getattr(args, "reverse_order", False):
        names = names[::-1]
    for name in names:
        with Window(meters[name], interval) as idle:
            time.sleep(args.idle_seconds)
        emit(event="idle", client=name, resources=idle.metrics)
    rows = []
    for group in range(1, args.groups + 1):
        for phase, tasks in enumerate(group_tasks(args.seed, group, args.rows)):
            if getattr(args, "tools_only", False) and phase != 1:
                continue
            if getattr(args, "text_only", False) and phase != 0:
                continue
            start = (group - 1 + phase) % len(names)
            order = names[start:] + names[:start]
            for position, name in enumerate(order, 1):
                info = {"client": name, "group": group, "position": position}
                if getattr(args,"alternate_format",False):
                    info["reformatted_group"] = group % 2 == 0
                    if name != "native":
                        clients[name].reformat = info["reformatted_group"]
                emit(event="started", **info, case=tasks[0][0])
                rows.extend(measure_group(clients[name], meters[name], tasks, info, interval))
    summarize(rows, names)
    return rows


def self_test():
    """Exercise scheduling, history checks, failures and local counters offline."""
    import io
    from types import SimpleNamespace

    diag = NativeTiming()
    def frame(thread, turn, warmup, value):
        fields = dict(message="responses websocket timing", model=latency.MODEL, warmup=warmup,
                      connection_reused=True, previous_response_id="private-parent",
                      thread_id=thread, turn_id=turn, payload=json.dumps({
                          "type": "responsesapi.websocket_timing",
                          "timing_metrics": {"server_timing_total_ms": value, "num_engine_calls": 2,
                                             "unknown": "private-text", "pre_inference_ms": "private-number"}}))
        return json.dumps({"target": diag.target, "fields": fields}).encode() + b"\n"

    # Simulate interleaved stderr, including an early frame, late frames,
    # ambiguous or missing joins and content that must never reach JSONL.
    payload = (frame("private-b", "private-1", False, 3) + frame("private-a", "", True, 1)
               + frame("private-a", "private-2", False, 2) + frame("private-b", "private-1", False, 4)
               + frame("private-a", "", False, 100) + frame("private-unknown", "private-1", False, 200))

    def test_launch(*args, **kwargs):
        assert kwargs["env"] == {"RUST_LOG": "off,codex_api::responses_websocket_timing=trace", "LOG_FORMAT": "json"}
        assert kwargs["stderr"] == subprocess.PIPE
        return SimpleNamespace(stderr=io.BytesIO(payload))

    with patch.object(subprocess, "Popen", test_launch):
        diag.spawn("synthetic", env={"WB_BENCH_KEY": "private-key", "WB_BENCH_GO_KEY": "private-key"})
    for thread, turn, group, case, rounds in (("private-a", "private-1", 1, "text1", 1),
                                               ("private-a", "private-2", 1, "text2", 1),
                                               ("private-b", "private-1", 2, "tools", 2)):
        diag.register(thread, turn, dict(group=group, position=1, client="native", case=case, model_rounds=rounds))
    redacted = io.StringIO()
    with contextlib.redirect_stdout(redacted):
        diag.publish()
    assert "private" not in redacted.getvalue()
    records = [json.loads(line) for line in redacted.getvalue().splitlines()]
    assert [(r["group"], r["case"], r["warmup"], r["server_timing_total_ms"]) for r in records
            if r["event"] == "native_timing"] == [(1, "text1", True, 1), (1, "text2", False, 2),
                                                   (2, "tools", False, 3), (2, "tools", False, 4)]
    assert records[-1]["malformed"] == records[-1]["unmatched"] == records[-1]["incomplete_samples"] == 1

    class Mock:
        session = Chat.session

        def measure(self, messages, expected, conversation):
            return dict(first_delta_ms=1, first_text_ms=2, total_ms=3, exact=True)

        def lookup(self, messages):
            return dict(first_tool_ms=1, total_ms=3, calls=2, parallel=True,
                        model_rounds=2, exact=True)

        def sample(self):
            return (clock() * 10, MIB, MIB * 2, 1, 0)

    args = argparse.Namespace(groups=3, rows=2, seed=5, sample_ms=5, idle_seconds=0.01)
    clients = {name: Mock() for name in CLIENTS}
    output = io.StringIO()
    with contextlib.redirect_stdout(output):
        data = benchmark(clients, clients, args)
        pair = {"native": Mock(), "rust": Mock()}
        pair_data = benchmark(pair, pair, argparse.Namespace(**(vars(args) | {"groups": 4})))
        control = pair | {"control": Mock()}
        tools_data = benchmark(control, control, argparse.Namespace(**(vars(args) | {"tools_only": True})))
        assert len(tools_data) == 9 and all(r["case"] == "tools" for r in tools_data)
        for name in control:
            assert sorted(r["position"] for r in tools_data if r["client"] == name) == [1, 2, 3]
        assert len(pair_data) == 24
        for name in pair:
            for case in CASES:
                assert sorted(r["position"] for r in pair_data
                              if r["case"] == case and r["client"] == name) == [1, 1, 2, 2]
        bad = Mock()
        bad.measure = lambda *args: (_ for _ in ()).throw(ValueError("redact-this"))
        invalid = measure_group(bad, bad, group_tasks(5, 1, 0)[0], {}, 0.01)
    assert "redact-this" not in output.getvalue()
    assert [r["status"] for r in invalid] == ["failed", "skipped"]
    assert len(data) == 27 and all(r["exact"] for r in data)
    for case in CASES:
        subset = [r for r in data if r["case"] == case]
        for name in CLIENTS:
            assert sorted(r["position"] for r in subset if r["client"] == name) == [1, 2, 3]
        for group in range(1, 4):
            assert len({r["history_hash"] for r in subset if r["group"] == group}) == 1
    if os.name == "nt":
        # Only this Python process and a disposable offline child are inspected.
        with contextlib.closing(ProcessMeter(os.getpid())) as meter:
            assert meter.sample()[1] > 0
        command = [sys.executable, "-I", "-B", "-c", "import sys; sys.stdin.read()"]
        with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL,
                              stderr=subprocess.DEVNULL, creationflags=subprocess.CREATE_NO_WINDOW) as child:
            with contextlib.closing(JobMeter(child)) as job:
                with Window(job, 0.01) as win:
                    time.sleep(0.10)
                # A hidden console helper can join the job on Windows.
                assert win.metrics["working_peak_mib"] > 0 and win.metrics["processes_peak"] >= 1
                assert win.metrics["private_peak_mib"] > 0 and not win.metrics["sampling_errors"]
            child.stdin.close()
    emit(event="self_test", status="ok", samples=len(data), windows_counters=os.name == "nt",
         native_timing=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--go-pid", type=int)
    parser.add_argument("--rust-pid", type=int)
    parser.add_argument("--reverse-order", action="store_true", help="reverse the rotation for a second matched block")
    parser.add_argument("--alternate-format", action="store_true",
                        help="even groups reserialize historical tool arguments and schema keys before Chat return")
    scenario = parser.add_mutually_exclusive_group()
    scenario.add_argument("--text-only", action="store_true", help="only initial and follow-up text turns")
    scenario.add_argument("--tools-only", action="store_true", help="only paired lookup tasks, no extra text turns")
    parser.add_argument("--native-timing", action="store_true",
                        help="collect anonymized server timing for native Codex only")
    parser.add_argument("--typed-return", action="store_true", help="send reordered single-part tool text to both Chat endpoints")
    parser.add_argument("--control-pid", type=int, help="optional separate stock Rust process")
    parser.add_argument("--control-port", type=int)
    parser.add_argument("--rust-only", action="store_true",
                        help="compare only the Rust endpoint with native Codex")
    parser.add_argument("--go-port", type=int, default=8317)
    parser.add_argument("--rust-port", type=int, default=8318)
    parser.add_argument("--groups", type=int, default=3)
    parser.add_argument("--seed", type=int, default=20261220)
    parser.add_argument("--rows", type=int, default=1800)
    parser.add_argument("--sample-ms", type=int, default=100)
    parser.add_argument("--idle-seconds", type=float, default=1.0)
    parser.add_argument("--timeout", type=int, default=120)
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()
    if args.self_test:
        self_test()
        return 0
    if os.name != "nt":
        parser.error("this benchmark requires Windows")
    bridges = [("rust", args.rust_pid, args.rust_port)]
    if args.control_pid is not None or args.control_port is not None:
        if not args.control_pid or not args.control_port:
            parser.error("both control port and PID are required")
        bridges.append(("control", args.control_pid, args.control_port))
    if not args.rust_only:
        bridges.insert(0, ("go", args.go_pid, args.go_port))
    pids, ports = [s[1] for s in bridges], [s[2] for s in bridges]
    if not all(p and 0 < p < 2**32 for p in pids) or len(set(pids)) != len(pids):
        parser.error("distinct positive process IDs are required for selected bridges")
    if len(set(ports)) != len(ports) or not all(0 < p <= 65535 for p in ports):
        parser.error("distinct valid loopback ports are required for selected bridges")
    if min(args.groups, args.timeout) < 1 or args.rows < 0 or args.sample_ms < 10 or args.idle_seconds <= 0:
        parser.error("invalid benchmark settings")
    if not os.environ.get("WB_BENCH_KEY"):
        parser.error("set WB_BENCH_KEY in the process environment")
    latency.EFFORT = "max"
    emit(event="config", model=latency.MODEL, effort=latency.EFFORT, tier=latency.TIER,
         groups=args.groups, rows=args.rows, seed=args.seed, sample_ms=args.sample_ms,
         idle_seconds=args.idle_seconds, tools_only=args.tools_only, text_only=args.text_only, typed_return=args.typed_return,
         native_timing=args.native_timing, reverse_order=args.reverse_order, alternate_format=args.alternate_format,
         scope="native job and supplied bridge processes")
    with contextlib.ExitStack() as stack:
        meters, clients = {}, {}
        for name, pid, port in bridges:
            meters[name] = stack.enter_context(contextlib.closing(ProcessMeter(pid)))
            meters[name].sample()
            clients[name] = Chat(port, args.timeout)
            clients[name].typed_return = args.typed_return
            if name == "go" and "WB_BENCH_GO_KEY" in os.environ:
                clients[name].key = os.environ.pop("WB_BENCH_GO_KEY")
            stack.callback(clients[name].conn.close)
        directory = stack.enter_context(tempfile.TemporaryDirectory(prefix="three-client-probe-"))
        native = Native(directory, args.timeout)
        if args.native_timing:
            native.diagnostics = NativeTiming()
        clients["native"] = stack.enter_context(native)
        meters["native"] = clients["native"].meter
        rows = benchmark(clients, meters, args)
    return int(any(not r["exact"] or r["resources"]["sampling_errors"] for r in rows))


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        emit(event="error", reason=safe_error(exc), os_code=getattr(exc, "winerror", None))
        sys.exit(1)
