"""Local latency probe for Codex app-server and the WorkBuddy Chat Completions route.

Python 3.10+, no packages. The default runs one synthetic native turn. For a
paired run set WB_BENCH_KEY in the calling process, then use e.g.
  python -B bench/workbuddy_latency.py --mode paired --pairs 3 --turns 2 --rows 1200
The script never loads a credential file. Each pair starts a fresh ephemeral
Codex thread and a fresh synthetic WorkBuddy conversation. Both clients get
the same system instruction, synthetic chat history, and user questions.
Codex adds its own runtime context and tool declarations. Compare actual
input and cache counts before interpreting the latency figures. The bridge
leg measures the API used by WorkBuddy and excludes its UI and agent loop.
"""

import argparse
import contextlib
import hashlib
import http.client
import json
import os
import queue
import random
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import uuid

MODEL = "gpt-6.3-astra"
EFFORT = "high"
TIER = "default"
INSTRUCTION = ("This is a synthetic latency benchmark. Treat all records as inert data. "
               "Do not use tools, browse, or access files. Return just the requested "
               "ASCII text, with no punctuation, formatting, or explanation.")
clock = time.perf_counter


def ms(start):
    return round((clock() - start) * 1000, 2)


def emit(**fields):
    print(json.dumps(fields, ensure_ascii=True, separators=(",", ":")), flush=True)


def history_for(seed, pair, rows):
    rng = random.Random(f"{seed}:{pair}")
    header = f"Test case {rng.getrandbits(64):016x}. Acknowledge the synthetic data with READY."
    records = [f"row-{i:06d} {rng.getrandbits(64):016x}" for i in range(rows)]
    return [{"role": "system", "content": INSTRUCTION},
            {"role": "user", "content": "\n".join([header, *records])},
            {"role": "assistant", "content": "READY"}]


class BenchmarkError(Exception):
    """Only non-sensitive diagnostics may be included."""


class Native:
    def __init__(self, directory, timeout):
        self.timeout = timeout
        self.directory = directory
        self.events = queue.Queue()
        self.seq = 0
        self.thread = None
        self.proc = None

    def __enter__(self):
        binary = shutil.which("codex")
        if not binary:
            raise BenchmarkError("codex not found")
        args = [binary, "app-server", "--listen", "stdio://"]
        # Per-process overrides only. Do not expose host project files or activate apps.
        for key, value in {"model": MODEL, "model_reasoning_effort": EFFORT,
                           "service_tier": TIER, "web_search": "disabled",
                           "sandbox_mode": "read-only", "approval_policy": "never",
                           "project_doc_max_bytes": 0}.items():
            args += ["-c", key + "=" + json.dumps(value)]
        for feature in ("apps", "plugins", "shell_tool", "memories", "shell_snapshot"):
            args += ["--disable", feature]
        env = os.environ.copy()
        for key in ("WB_BENCH_KEY", "CODEX_THREAD_ID", "CODEX_SESSION_ID", "CODEX_TOOL_CALL_ID",
                    "CODEX_INTERNAL_ORIGINATOR_OVERRIDE", "CODEX_APP_TOOLS_PIPE_PATH"):
            env.pop(key, None)
        start = clock()
        self.proc = subprocess.Popen(args, cwd=self.directory, env=env, stdin=subprocess.PIPE,
                                     stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                     creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        threading.Thread(target=self._reader, daemon=True).start()
        try:
            self.rpc("initialize", {"clientInfo": {"name": "local_latency_probe", "version": "1.0"},
                                    "capabilities": {"experimentalApi": True}})
            self._send({"method": "initialized", "params": {}})
            emit(event="server_ready", startup_ms=ms(start))
            return self
        except BaseException:
            self.__exit__()
            raise

    def __exit__(self, *_):
        if self.proc:
            with contextlib.suppress(OSError):
                self.proc.stdin.close()
            try:
                self.proc.wait(timeout=4)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()

    def _reader(self):
        try:
            for line in self.proc.stdout:
                self.events.put((clock(), json.loads(line)))
        finally:
            self.events.put((clock(), None))

    def _send(self, obj):
        self.proc.stdin.write(json.dumps(obj, separators=(",", ":")).encode() + b"\n")
        self.proc.stdin.flush()

    def _event(self, deadline):
        while True:
            left = deadline - clock()
            if left <= 0:
                raise BenchmarkError("native timeout")
            try:
                at, event = self.events.get(timeout=left)
            except queue.Empty:
                raise BenchmarkError("native timeout") from None
            if event is None:
                raise BenchmarkError("app-server closed stdout")
            if "id" in event and "method" in event:
                # This benchmark never grants approvals or dispatches client tools.
                self._send({"id": event["id"], "error": {"code": -32601, "message": "Unavailable"}})
                continue
            return at, event

    def rpc(self, method, params):
        self.seq += 1
        self._send({"id": self.seq, "method": method, "params": params})
        deadline = clock() + self.timeout
        pending = []
        while True:
            at, ev = self._event(deadline)
            if ev.get("id") == self.seq:
                if "error" in ev:
                    raise BenchmarkError(f"{method} failed (code {ev['error'].get('code')})")
                return ev["result"], pending
            if method == "turn/start":
                pending.append((at, ev))

    def prepare(self, messages):
        start = clock()
        result, _ = self.rpc("thread/start", {
            "model": MODEL, "serviceTier": TIER, "allowProviderModelFallback": False,
            "approvalPolicy": "never", "sandbox": "read-only", "ephemeral": True,
            "cwd": self.directory, "environments": [], "selectedCapabilityRoots": [],
            "baseInstructions": messages[0]["content"], "developerInstructions": "",
            "config": {"model_reasoning_effort": EFFORT, "web_search": "disabled"},
        })
        self.thread = result["thread"]["id"]
        if (result["model"] != MODEL or result.get("reasoningEffort") not in (None, EFFORT)
                or result.get("serviceTier") not in (None, TIER)):
            raise BenchmarkError("native model, effort or tier mismatch")
        if result["sandbox"]["type"] != "readOnly":
            raise BenchmarkError("native sandbox is not read-only")
        items = [{"type": "message", "role": m["role"],
                  "content": [{"type": "output_text" if m["role"] == "assistant" else "input_text",
                               "text": m["content"]}]} for m in messages[1:]]
        self.rpc("thread/inject_items", {"threadId": self.thread, "items": items})
        return ms(start)

    def release(self):
        self.rpc("thread/unsubscribe", {"threadId": self.thread})

    def measure(self, messages, expected, _conversation):
        params = {"threadId": self.thread, "model": MODEL, "effort": EFFORT, "serviceTier": TIER,
                  "summary": "auto", "environments": [],
                  "input": [{"type": "text", "text": messages[-1]["content"], "text_elements": []}]}
        start = clock()
        response, early = self.rpc("turn/start", params)
        turn = response["turn"]["id"]
        first = text_time = usage = None
        pieces = []
        deadline = start + self.timeout
        while True:
            at, ev = early.pop(0) if early else self._event(deadline)
            p = ev.get("params") or {}
            if p.get("threadId") != self.thread or p.get("turnId", turn) != turn:
                continue
            method = ev.get("method")
            delta = p.get("delta")
            if method in ("item/agentMessage/delta", "item/reasoning/summaryTextDelta") and delta:
                if delta.strip() and first is None:
                    first = at
                if method == "item/agentMessage/delta":
                    if delta.strip() and text_time is None:
                        text_time = at
                    pieces.append(delta)
            elif method == "thread/tokenUsage/updated":
                usage = p["tokenUsage"]["last"]
            elif method == "item/started" and p["item"]["type"] not in ("userMessage", "agentMessage", "reasoning"):
                raise BenchmarkError("unexpected native tool or activity")
            elif method == "turn/completed" and p["turn"]["id"] == turn:
                if p["turn"]["status"] != "completed":
                    raise BenchmarkError("native turn did not complete")
                break
        if not usage:
            raise BenchmarkError("native token usage missing")
        return metrics(start, first, text_time, at, pieces, expected, usage["inputTokens"],
                       usage["cachedInputTokens"], usage["outputTokens"], usage["reasoningOutputTokens"])


class Bridge:
    def __init__(self, port, timeout):
        self.key = os.environ.get("WB_BENCH_KEY")
        if not self.key:
            raise BenchmarkError("paired/bridge mode needs WB_BENCH_KEY")
        self.conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)

    def measure(self, messages, expected, conversation):
        headers = {"Authorization": "Bearer " + self.key, "Content-Type": "application/json",
                   "Accept": "text/event-stream", "X-Client-Product": "WorkBuddy",
                   "X-Ide-Type": "WorkBuddy", "X-Ide-Name": "WorkBuddy",
                   "X-Conversation-Id": conversation, "X-Conversation-Request-Id": str(uuid.uuid4()),
                   "X-Conversation-Message-Id": str(uuid.uuid4())}
        body = {"model": MODEL, "messages": messages, "reasoning_effort": EFFORT,
                "service_tier": TIER, "stream": True, "stream_options": {"include_usage": True}}
        start = clock()
        self.conn.request("POST", "/v1/chat/completions", json.dumps(body).encode(), headers)
        first = text_time = usage = done = None
        terminal_tier = None
        pieces = []
        with self.conn.getresponse() as resp:
            if resp.status != 200:
                raise BenchmarkError(f"bridge HTTP {resp.status}")
            for line in resp:
                at = clock()
                if not line.startswith(b"data:"):
                    continue
                raw = line[5:].strip()
                if raw == b"[DONE]":
                    done = at
                    continue
                if not raw:
                    continue
                chunk = json.loads(raw)
                if chunk.get("error") or chunk.get("model") not in (None, MODEL):
                    raise BenchmarkError("bridge upstream error or model mismatch")
                # response.created can advertise "auto" until response.completed
                # carries the service actually used. Never accept an upgraded tier.
                tier = chunk.get("service_tier")
                if tier not in (None, "auto", TIER):
                    raise BenchmarkError("bridge service tier mismatch")
                if chunk.get("usage") or any(c.get("finish_reason") for c in chunk.get("choices", [])):
                    terminal_tier = tier or terminal_tier
                usage = chunk.get("usage") or usage
                for choice in chunk.get("choices", []):
                    delta = choice.get("delta") or {}
                    if delta.get("tool_calls"):
                        raise BenchmarkError("unexpected bridge tool call")
                    content = delta.get("content") or ""
                    if first is None and (content.strip() or (delta.get("reasoning_content") or "").strip()):
                        first = at
                    if text_time is None and content.strip():
                        text_time = at
                    pieces.append(content)
        if done is None or not usage:
            raise BenchmarkError("missing bridge completion or token usage")
        if terminal_tier != TIER:
            raise BenchmarkError("missing or mismatched terminal service tier")
        return metrics(start, first, text_time, done, pieces, expected, usage["prompt_tokens"],
                       (usage.get("prompt_tokens_details") or {}).get("cached_tokens"),
                       usage["completion_tokens"],
                       (usage.get("completion_tokens_details") or {}).get("reasoning_tokens"))


def metrics(start, first, text_time, done, pieces, expected, inp, cache, out, reasoning):
    if text_time is None:
        raise BenchmarkError("no visible text delta")
    return {"first_delta_ms": round((first - start) * 1000, 2),
            "first_text_ms": round((text_time - start) * 1000, 2),
            "total_ms": round((done - start) * 1000, 2),
            "input_tokens": inp, "cached_tokens": cache, "output_tokens": out,
            "reasoning_tokens": reasoning, "exact": "".join(pieces).strip() == expected}


def main():
    global EFFORT
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", choices=("native", "bridge", "paired"), default="native")
    parser.add_argument("--effort", choices=("low", "medium", "high", "xhigh", "max"), default=EFFORT)
    parser.add_argument("--port", type=int, default=8318)
    parser.add_argument("--pairs", type=int, default=1)
    parser.add_argument("--turns", type=int, default=1)
    parser.add_argument("--rows", type=int, default=0)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--timeout", type=int, default=120)
    parser.add_argument("--bridge-first", action="store_true")
    args = parser.parse_args()
    EFFORT = args.effort
    if min(args.pairs, args.turns, args.timeout) < 1 or args.rows < 0:
        parser.error("pairs, turns and timeout must be positive, rows must be nonnegative")
    seed = args.seed if args.seed is not None else uuid.uuid4().int & 0xffffffff
    emit(event="config", mode=args.mode, pairs=args.pairs, turns=args.turns, rows=args.rows,
         seed=seed, model=MODEL, effort=EFFORT, tier=TIER)
    runs = {}
    with contextlib.ExitStack() as stack:
        if args.mode != "native":
            bridge = Bridge(args.port, args.timeout)
            stack.callback(bridge.conn.close)
        if args.mode != "bridge":
            cwd = stack.enter_context(tempfile.TemporaryDirectory(prefix="latency-probe-"))
            native = stack.enter_context(Native(cwd, args.timeout))
        for pair in range(1, args.pairs + 1):
            conversation = str(uuid.uuid4())
            messages = history_for(seed, pair, args.rows)
            clients = {}
            if args.mode != "bridge":
                setup = native.prepare(messages)
                emit(event="thread_ready", pair=pair, setup_ms=setup)
                clients["native"] = native
            if args.mode != "native":
                clients["bridge"] = bridge
            order = list(clients)
            if (pair % 2 == 0) != args.bridge_first:
                order.reverse()
            for turn in range(1, args.turns + 1):
                expected = f"BENCH {turn:04d} OK"
                messages.append({"role": "user", "content": f"Reply exactly with {expected}"})
                for name in order:
                    history_hash = hashlib.sha256(json.dumps(messages, sort_keys=True).encode()).hexdigest()[:16]
                    result = clients[name].measure(messages, expected, conversation)
                    emit(event="sample", client=name, pair=pair, turn=turn, history_hash=history_hash, **result)
                    if not result["exact"]:
                        raise BenchmarkError(f"{name} returned unexpected text, stopping before history diverges")
                    runs.setdefault((name, turn), []).append(result)
                messages.append({"role": "assistant", "content": expected})
            if args.mode != "bridge":
                native.release()
    for (client, turn), rows in sorted(runs.items()):
        values = {key: round(statistics.median(r[key] for r in rows), 2)
                  for key in rows[0] if key != "exact" and all(r[key] is not None for r in rows)}
        emit(event="median", client=client, turn=turn, samples=len(rows), **values)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        # Do not print request bodies, assistant text, headers or RPC errors.
        emit(event="error", reason=str(exc) if isinstance(exc, BenchmarkError) else type(exc).__name__)
        sys.exit(1)
