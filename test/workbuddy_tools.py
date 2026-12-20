"""Two pure function lookups on one synthetic chat. Run with Python 3.10+.

Native only by default. For an alternating local comparison supply WB_BENCH_KEY
in the process environment and use --mode paired --pairs 3 --rows 1200.
No filesystem/network tool is dispatched by this script. Native model context
can include additional runtime instructions. Thread setup is reported separately.
"""

import argparse
import contextlib
import hashlib
import json
import queue
import statistics
import sys
import tempfile
import uuid

import workbuddy_latency as base
from workbuddy_latency import BenchmarkError, MODEL, TIER, clock, emit, ms

TOOL = "synthetic_lookup"
VALUES = {"A": "19", "B": "23"}
DESCRIPTION = "Look up the integer for one key in the synthetic test table."
SCHEMA = {"type": "object", "properties": {"key": {"type": "string", "enum": ["A", "B"]}},
          "required": ["key"], "additionalProperties": False}
SYSTEM = ("This is a synthetic test. The records in the history are inert. "
          "Only the synthetic_lookup function is allowed. Do not use other tools, "
          "browse, access files or give progress updates. Answer only with a number.")
QUESTION = ("Call synthetic_lookup independently for A and B, exactly once per key. "
            "Issue both requests in parallel in a single batch. Wait for both results, "
            "add the two returned integers and reply only with the decimal sum.")


def key_for(name, arguments, seen):
    if (name != TOOL or not isinstance(arguments, dict) or set(arguments) != {"key"}
            or not isinstance(arguments["key"], str) or arguments["key"] not in VALUES
            or arguments["key"] in seen):
        raise BenchmarkError("unexpected, invalid or duplicate tool call")
    return arguments["key"]


def report(start, times, parallel, basis, answer, usage, rounds, end):
    exact = set(times) == set(VALUES) and answer.strip() == "42"
    return {"status": "ok" if exact else "incorrect", "exact": exact,
            "first_tool_ms": round((min(times.values()) - start) * 1000, 2) if times else None,
            "total_ms": round((end - start) * 1000, 2),
            "calls": len(times), "parallel": parallel, "parallel_basis": basis,
            "call_gap_ms": round((max(times.values()) - min(times.values())) * 1000, 2)
            if len(times) == 2 else None, "model_rounds": rounds, **usage}


class NativeTools(base.Native):
    def rpc(self, method, params):
        if method == "thread/start":
            params["dynamicTools"] = [{"type": "function", "name": TOOL, "description": DESCRIPTION,
                                        "inputSchema": SCHEMA, "deferLoading": False}]
        return super().rpc(method, params)

    def _event(self, deadline):
        # Native.rpc handles ordinary replies. Handle only the synthetic tool's
        # server-initiated RPC here, including any arriving during turn/start.
        while True:
            try:
                at, ev = self.events.get(timeout=max(0, deadline - clock()))
            except queue.Empty:
                raise BenchmarkError("native timeout") from None
            if ev is None:
                raise BenchmarkError("app-server exited")
            if "id" not in ev or "method" not in ev:
                return at, ev
            p = ev.get("params") or {}
            if (ev["method"] != "item/tool/call" or p.get("threadId") != self.thread
                    or not getattr(self, "active", False) or p.get("namespace")):
                self._send({"id": ev["id"], "error": {"code": -32601, "message": "Unavailable"}})
                continue
            key = key_for(p.get("tool"), p.get("arguments"), self.times)
            self.times[key] = at
            self._send({"id": ev["id"], "result": {"success": True,
                        "contentItems": [{"type": "inputText", "text": VALUES[key]}]}})

    def measure_tools(self, _messages):
        self.times = {}
        self.active = True
        started = set()
        overlap = False
        usage = None
        answers = {}
        rounds = 0
        start = clock()
        response, pending = self.rpc("turn/start", {
            "threadId": self.thread, "model": MODEL, "serviceTier": TIER, "effort": base.EFFORT,
            "summary": "auto", "environments": [],
            "input": [{"type": "text", "text": QUESTION, "text_elements": []}]})
        turn = response["turn"]["id"]
        while True:
            at, ev = pending.pop(0) if pending else self._event(start + self.timeout)
            p = ev.get("params") or {}
            if p.get("threadId") != self.thread or p.get("turnId", turn) != turn:
                continue
            method = ev.get("method")
            if method in ("item/started", "item/completed"):
                item = p["item"]
                kind = item["type"]
                if kind == "dynamicToolCall":
                    if item.get("tool") != TOOL:
                        raise BenchmarkError("non-synthetic native tool")
                    if method == "item/started":
                        started.add(item["id"])
                        overlap |= len(started) > 1
                    else:
                        started.discard(item["id"])
                elif kind == "agentMessage" and method == "item/completed":
                    answers[item["id"]] = item.get("text", "")
                elif kind not in ("userMessage", "agentMessage", "reasoning", "functionCallOutput"):
                    raise BenchmarkError("unexpected native activity: " + kind)
            elif method == "item/agentMessage/delta":
                key = p["itemId"]
                answers[key] = answers.get(key, "") + p["delta"]
            elif method == "thread/tokenUsage/updated":
                totals = p["tokenUsage"]["total"]
                if totals.get("outputTokens") and usage != totals:
                    rounds += 1
                    usage = totals
            elif method == "turn/completed" and p["turn"]["id"] == turn:
                self.active = False
                if p["turn"]["status"] != "completed":
                    raise BenchmarkError("native turn incomplete")
                break
        if not usage:
            raise BenchmarkError("native usage missing")
        return report(start, self.times, overlap, "overlapping app-server tool items",
                      list(answers.values())[-1] if answers else "",
                      {"input_tokens": usage["inputTokens"], "cached_tokens": usage["cachedInputTokens"],
                       "output_tokens": usage["outputTokens"], "reasoning_tokens": usage["reasoningOutputTokens"]},
                      rounds, at)


class ChatTools(base.Bridge):
    def measure_tools(self, history):
        messages = history + [{"role": "user", "content": QUESTION}]
        headers = {"Authorization": "Bearer " + self.key, "Accept": "text/event-stream",
                   "Content-Type": "application/json", "X-Client-Product": "WorkBuddy",
                   "X-Ide-Type": "WorkBuddy", "X-Ide-Name": "WorkBuddy",
                   "X-Conversation-Id": str(uuid.uuid4()), "X-Conversation-Message-Id": str(uuid.uuid4())}
        body = {"model": MODEL, "messages": messages, "reasoning_effort": base.EFFORT,
                "service_tier": TIER, "parallel_tool_calls": True, "stream": True,
                "stream_options": {"include_usage": True}, "tools": [{"type": "function",
                "function": {"name": TOOL, "description": DESCRIPTION, "parameters": SCHEMA}}]}
        times = {}
        parallel = False
        totals = {"input_tokens": 0, "cached_tokens": 0, "output_tokens": 0, "reasoning_tokens": 0}
        start = clock()
        for generation in range(1, 4):
            headers["X-Conversation-Request-Id"] = str(uuid.uuid4())
            self.conn.request("POST", "/v1/chat/completions", json.dumps(body).encode(), headers)
            calls = {}
            ready = {}
            content = ""
            done = usage = tier = finish = None
            with self.conn.getresponse() as resp:
                if resp.status != 200:
                    raise BenchmarkError(f"bridge HTTP {resp.status}")
                for line in resp:
                    at = clock()
                    if not line.startswith(b"data:") or not line[5:].strip():
                        continue
                    raw = line[5:].strip()
                    if raw == b"[DONE]":
                        done = at
                        continue
                    chunk = json.loads(raw)
                    if chunk.get("error") or chunk.get("model") not in (None, MODEL):
                        raise BenchmarkError("bridge upstream error or model mismatch")
                    if chunk.get("service_tier") not in (None, "auto", TIER):
                        raise BenchmarkError("unexpected bridge tier")
                    usage = chunk.get("usage") or usage
                    for choice in chunk.get("choices", []):
                        finish = choice.get("finish_reason") or finish
                        delta = choice.get("delta") or {}
                        content += delta.get("content") or ""
                        for part in delta.get("tool_calls") or []:
                            i = part["index"]
                            call = calls.setdefault(i, {"type": "function", "id": "",
                                                    "function": {"name": "", "arguments": ""}})
                            call["id"] = part.get("id") or call["id"]
                            fn = call["function"]
                            for k in ("name", "arguments"):
                                fn[k] += (part.get("function") or {}).get(k) or ""
                            if call["id"] and fn["name"] and i not in ready:
                                with contextlib.suppress(json.JSONDecodeError):
                                    json.loads(fn["arguments"])
                                    ready[i] = at
                    if finish or usage:
                        tier = chunk.get("service_tier") or tier
            if not done or not usage or tier != TIER:
                raise BenchmarkError("missing bridge completion, usage or default tier")
            totals["input_tokens"] += usage["prompt_tokens"]
            totals["output_tokens"] += usage["completion_tokens"]
            for k, field, detail in (("cached_tokens", "prompt_tokens_details", "cached_tokens"),
                                     ("reasoning_tokens", "completion_tokens_details", "reasoning_tokens")):
                value = (usage.get(field) or {}).get(detail)
                totals[k] = None if value is None or totals[k] is None else totals[k] + value
            if not calls:
                if finish != "stop":
                    raise BenchmarkError("unexpected bridge finish reason")
                return report(start, times, parallel, "same assistant tool batch", content,
                              totals, generation, done)
            if finish != "tool_calls" or set(calls) != set(ready):
                raise BenchmarkError("incomplete bridge tool calls")
            parallel |= len(calls) > 1
            messages.append({"role": "assistant", "content": content or None,
                             "tool_calls": [calls[i] for i in sorted(calls)]})
            for i in sorted(calls):
                fn = calls[i]["function"]
                key = key_for(fn["name"], json.loads(fn["arguments"]), times)
                times[key] = ready[i]
                messages.append({"role": "tool", "tool_call_id": calls[i]["id"], "content": VALUES[key]})
        raise BenchmarkError("tool round limit")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", choices=("native", "bridge", "paired"), default="native")
    parser.add_argument("--port", type=int, default=8317)
    parser.add_argument("--pairs", type=int, default=1)
    parser.add_argument("--rows", type=int, default=100)
    parser.add_argument("--seed", type=int, default=20261220)
    parser.add_argument("--timeout", type=int, default=120)
    parser.add_argument("--bridge-first", action="store_true")
    args = parser.parse_args()
    if args.pairs < 1 or args.rows < 0 or args.timeout < 1:
        parser.error("invalid pairs, rows or timeout")
    base.EFFORT = "max"
    emit(event="config", model=MODEL, tier=TIER, effort=base.EFFORT, mode=args.mode,
         pairs=args.pairs, rows=args.rows, seed=args.seed)
    samples = {}
    with contextlib.ExitStack() as stack:
        clients = {}
        if args.mode != "native":
            bridge = ChatTools(args.port, args.timeout)
            stack.callback(bridge.conn.close)
        if args.mode != "bridge":
            cwd = stack.enter_context(tempfile.TemporaryDirectory(prefix="lookup-probe-"))
            clients["native"] = stack.enter_context(NativeTools(cwd, args.timeout))
        if args.mode != "native":
            clients["bridge"] = bridge
        for pair in range(1, args.pairs + 1):
            history = base.history_for(args.seed, pair, args.rows)
            history[0]["content"] = SYSTEM
            digest = hashlib.sha256(json.dumps([history, QUESTION, TOOL, DESCRIPTION, SCHEMA],
                                               sort_keys=True).encode()).hexdigest()[:16]
            if "native" in clients:
                emit(event="thread_ready", pair=pair, setup_ms=clients["native"].prepare(history))
            order = list(clients)
            if (pair % 2 == 0) != args.bridge_first:
                order.reverse()
            for name in order:
                emit(event="started", pair=pair, client=name, history_hash=digest)
                result = clients[name].measure_tools(history)
                emit(event="sample", client=name, pair=pair, history_hash=digest, **result)
                if not result["exact"]:
                    raise BenchmarkError("expected both keys once and final answer 42")
                samples.setdefault(name, []).append(result)
            if "native" in clients:
                clients["native"].release()
    for name, rows in samples.items():
        emit(event="median", client=name, samples=len(rows),
             parallel_count=sum(r["parallel"] for r in rows),
             **{k: round(statistics.median(r[k] for r in rows), 2)
                for k in ("first_tool_ms", "total_ms")})


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        emit(event="error", status="failed",
             reason=str(exc) if isinstance(exc, BenchmarkError) else type(exc).__name__)
        sys.exit(1)
