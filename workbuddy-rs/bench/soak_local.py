"""Soak the mock-only Rust binary on loopback, with no production credentials.

python -B workbuddy-rs/bench/soak_local.py --rust-mock PATH --seconds 600 --sessions 12

JSONL goes to stdout. All tools are inert counters. Each logical user turn
produces either a direct text answer or three correlated lookup requests
followed by a text answer. Independent lanes run concurrently. The mock checks
phase order, previous response ownership and inverse-order tool correlation.
"""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import contextlib
import http.client
import json
import logging
from pathlib import Path
import random
import re
import secrets
import statistics
import sys
import tempfile
import threading
import time
import uuid

sys.dont_write_bytecode = True
import stress_local as local

clock = time.perf_counter
emit = local.emit
MARK = re.compile(r"soak:([0-9a-f]{20}):(\d+):([bt])")
TOOL = {"type": "function", "function": {"name": "lookup", "description": "Local synthetic test",
        "parameters": {"type": "object", "properties": {"slot": {"type": "integer"},
        "marker": {"type": "string"}}, "required": ["slot", "marker"], "additionalProperties": False}}}


def encode(obj):
    return json.dumps(obj, separators=(",", ":"))


def check(ok, category):
    if not ok:
        raise ValueError(category)


class Upstream(local.Loopback):
    def __init__(self, args):
        super().__init__("")
        self.args = args
        self.latest = {}
        self.errors = Counter()
        self.latencies = []
        self.seen = set()
        self.owners = {}
        self.caches = {}
        self.group = uuid.uuid4().hex

    def add(self, key, n=1):
        with self.lock:
            self.counts[key] += n

    def fail(self, key):
        with self.lock:
            self.errors[key] += 1

    def respond(self, ws, request):
        try:
            return self.reply(ws, request)
        except ValueError as exc:
            self.fail(label(exc))
            ws.close()
            return False

    def reply(self, ws, request):
        items = request["input"]
        parent = request.get("previous_response_id")
        follow = items[-1].get("type") == "function_call_output"
        if follow:
            check(parent and len(items) == 1, "unexpected_tool_full")
            results = json.loads(items[-1]["output"])
            marker = results[0].rsplit("/", 1)[0]
        else:
            part = items[-1]["content"]
            marker = part if isinstance(part, str) else part[-1]["text"]
        parsed = MARK.fullmatch(marker)
        check(parsed, "bad_marker")
        token, index, action = parsed.groups()
        index = int(index)
        batch = not follow and action == "b"
        rid, oid = "resp_" + uuid.uuid4().hex, "call_" + uuid.uuid4().hex
        with self.lock:
            self.counts["creates"] += 1
            check(request.get("service_tier") == "default", "wrong_tier")
            key = request.get("prompt_cache_key")
            check(key and self.caches.setdefault(key, token) == token, "shared_cache")
            check(self.owners.setdefault(ws.id, token) == token, "shared_socket")
            headers = ws.request.headers
            for h in ("session_id", "conversation_id"):
                check(h not in headers or headers[h] == key, "foreign_handshake")
            previous = self.latest.get(token)
            if previous:
                prev_id, prev_outer, prev_index, prev_batch = previous
                if index < prev_index or (index == prev_index and not (follow and prev_batch)):
                    self.counts["duplicate_upstream"] += 1
                check(prev_batch == follow and index == prev_index + int(not follow), "wrong_phase")
            else:
                check(index == 0 and not follow, "wrong_initial")
            if parent:
                check(previous and parent == prev_id, "wrong_parent")
                check(len(items) == 1, "unexpected_delta")
                self.counts["delta"] += 1
            else:
                check(not follow and index % self.args.window == 0, "unexpected_full")
                self.counts["full"] += 1
            if follow:
                check(items[-1]["call_id"] == prev_outer, "wrong_outer")
                check(results == [f"{marker}/{j}" for j in range(3)], "wrong_result_order")
                self.counts["ordered_results"] += 1
            self.latest[token] = (rid, oid, index, batch)
        time.sleep(random.uniform(.005, self.args.delay_ms / 1000))
        seq = 0

        def send(kind, **fields):
            nonlocal seq
            ws.send(encode(dict(type=kind, sequence_number=seq, **fields)))
            seq += 1

        response = dict(id=rid, status="in_progress", model=local.MODEL, service_tier="default", output=[])
        if parent:
            response["previous_response_id"] = parent
        send("response.created", response=response)
        if batch:
            self.add("upstream_batches")
            item = dict(type="function_call", name="workbuddy_batch", id="fc_" + uuid.uuid4().hex,
                        call_id=oid, arguments="", status="in_progress")
            send("response.output_item.added", output_index=0, item=item)
            arguments = encode({"calls": [{"name": "lookup", "arguments": {"slot": j, "marker": marker}}
                                          for j in range(3)]})
            send("response.function_call_arguments.delta", output_index=0, item_id=item["id"], delta=arguments)
            item.update(status="completed", arguments=arguments)
        else:
            item = dict(type="message", id="msg_" + uuid.uuid4().hex, role="assistant", status="in_progress",
                        phase="final_answer", content=[])
            send("response.output_item.added", output_index=0, item=item)
            for text in (marker[:8], marker[8:]):
                send("response.output_text.delta", output_index=0, item_id=item["id"], content_index=0, delta=text)
            item.update(status="completed", content=[{"type": "output_text", "text": marker}])
        send("response.output_item.done", output_index=0, item=item)
        response.update(status="completed", output=[item], usage={"input_tokens": 10, "output_tokens": 4, "total_tokens": 14})
        send("response.completed", response=response)
        return True


def label(exc):
    # No request data, server messages, keys, paths or identifiers in output.
    safe = {"wrong_parent", "wrong_outer", "unexpected_full", "unexpected_tool_full", "unexpected_delta", "wrong_phase",
            "wrong_tier", "shared_cache", "shared_socket", "foreign_handshake",
            "wrong_initial", "wrong_result_order", "bad_marker", "unexpected_status", "bad_stream",
            "duplicate_release", "duplicate_not_blocked", "wrong_call", "cross_talk", "wrong_finish",
            "missing_or_repeated_id", "wrong_index", "extra_output", "duplicate_effect"}
    return str(exc) if isinstance(exc, ValueError) and str(exc) in safe else type(exc).__name__


def chat(client, mock, headers, body):
    conn = http.client.HTTPConnection(local.HOST, client.port, timeout=12)
    mock.add("chat_requests")
    try:
        conn.request("POST", "/v1/chat/completions", body, headers)
        with conn.getresponse() as res:
            if res.status == 409:
                check(json.loads(res.read())["error"]["code"] == "tool_already_released", "duplicate_not_blocked")
                return None
            check(res.status == 200, "unexpected_status")
            text, calls, finish, done = "", {}, [], 0
            for line in res:
                if not line.startswith(b"data:") or not line[5:].strip():
                    continue
                raw = line[5:].strip()
                check(done == 0, "bad_stream")
                if raw == b"[DONE]":
                    done += 1
                    continue
                chunk = json.loads(raw)
                check(not chunk.get("error"), "bad_stream")
                for choice in chunk["choices"]:
                    d = choice.get("delta") or {}
                    text += d.get("content") or ""
                    if choice.get("finish_reason"):
                        finish.append(choice["finish_reason"])
                    for call in d.get("tool_calls") or []:
                        i = call["index"]
                        if i not in calls:
                            check(i == len(calls), "wrong_index")
                            calls[i] = {"id": "", "type": "function", "function": {"name": "", "arguments": ""}}
                        item = calls[i]
                        item["id"] += call.get("id") or ""
                        for k in ("name", "arguments"):
                            item["function"][k] += (call.get("function") or {}).get(k) or ""
            check(done == 1 and finish == (["tool_calls"] if calls else ["stop"]), "wrong_finish")
            return text, list(calls.values())
    finally:
        conn.close()


def lane(n, client, mock, args, until, duplicates, stopping):
    rng = random.Random(args.seed + n)
    token = secrets.token_hex(10)
    convo = f"{mock.group}-{n // 3}"
    common = {"Authorization": "Bearer " + client.key, "Content-Type": "application/json",
              "X-Client-Product": "WorkBuddy", "X-Conversation-Id": convo, "X-Agent-Id": f"worker-{n % 3}",
              "Accept": "text/event-stream"}
    history = []
    step = 0
    try:
        while clock() < until and not stopping.is_set():
            start = clock()
            if step % args.window == 0:
                history = [{"role": "system", "content": "Return only the current synthetic marker."}]
            batch = (step + n) % 4 == 0
            marker = f"soak:{token}:{step}:{'b' if batch else 't'}"
            history.append({"role": "user", "content": marker})
            for followup in range(2 if batch else 1):
                body = encode(dict(model=local.MODEL, stream=True, messages=history, reasoning_effort="max",
                                   service_tier="default", tools=[TOOL], parallel_tool_calls=True)).encode()
                headers = dict(common)
                header = ("X-Request-Id", "X-Conversation-Message-Id", "Idempotency-Key",
                          "X-Conversation-Request-Id")[(step // 4 + n) % 4]
                headers[header] = str(uuid.uuid4())
                if batch and not followup:
                    concurrent_copy = (step // 16 + n) % 2 == 0
                    retry = b" " + body + b"\r\n"
                    mock.add("racing_retries" if concurrent_copy else "sequential_retries")
                    if concurrent_copy:
                        copy = duplicates.submit(chat, client, mock, headers, retry)
                    first = chat(client, mock, headers, body)
                    second = copy.result() if concurrent_copy else chat(client, mock, headers, retry)
                    if first is not None and second is not None:
                        mock.add("duplicate_tool_deliveries", len(second[1]))
                        raise ValueError("duplicate_release")
                    check(first or second, "duplicate_not_blocked")
                    mock.add("blocked_retries")
                    text, calls = first or second
                    check(not text and len(calls) == 3, "wrong_call")
                    check(all(x["id"] for x in calls) and len({x["id"] for x in calls}) == 3,
                          "missing_or_repeated_id")
                    for j, call in enumerate(calls):
                        fn = call["function"]
                        check(fn["name"] == "lookup" and json.loads(fn["arguments"]) ==
                              {"slot": j, "marker": marker}, "wrong_call")
                        with mock.lock:
                            check(call["id"] not in mock.seen, "duplicate_effect")
                            mock.seen.add(call["id"])
                            mock.counts["simulated_effects"] += 1
                    history.append({"role": "assistant", "content": None, "tool_calls": calls})
                    order = [0, 1, 2]
                    rng.shuffle(order)
                    if order != [0, 1, 2]:
                        mock.add("permuted_batches")
                    history.extend({"role": "tool", "tool_call_id": calls[j]["id"], "content": f"{marker}/{j}"}
                                   for j in order)
                else:
                    reply = chat(client, mock, headers, body)
                    check(reply and not reply[1], "extra_output")
                    check(reply[0] == marker, "cross_talk")
                    history.append({"role": "assistant", "content": marker})
            with mock.lock:
                mock.counts["turns"] += 1
                mock.counts["tool_turns" if batch else "text_turns"] += 1
                mock.latencies.append((clock() - start) * 1000)
            step += 1
            stopping.wait(rng.uniform(.5, 1.5) * args.pause_ms / 1000)
    except Exception as exc:
        mock.fail(label(exc))
        stopping.set()


def report(mock, start, final):
    with mock.lock:
        c = mock.counts.copy()
        c.update(distinct_cache_keys=len(mock.caches), used_sockets=len(mock.owners))
        errors = mock.errors.copy()
        times = sorted(mock.latencies)
    ok = (not errors and not c["mock_error"] and c["turns"] > 0 and not c["duplicate_upstream"]
          and not c["duplicate_tool_deliveries"] and c["creates"] == c["turns"] + c["tool_turns"]
          and c["simulated_effects"] == 3 * c["tool_turns"]
          and c["ordered_results"] == c["blocked_retries"] == c["tool_turns"])
    emit("summary" if final else "progress", elapsed_s=round(clock() - start, 2),
         status=("pass" if ok else "fail") if final else "running", counters=c,
         errors=errors, median_turn_ms=round(statistics.median(times), 2) if times else None,
         p95_turn_ms=round(times[(len(times)*95-1)//100], 2) if times else None)
    return ok


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--rust-mock", type=Path, required=True)
    p.add_argument("--seconds", type=float, default=600)
    p.add_argument("--sessions", type=int, default=12)
    p.add_argument("--delay-ms", type=int, default=100)
    p.add_argument("--pause-ms", type=int, default=100)
    p.add_argument("--window", type=int, default=128)
    p.add_argument("--report-seconds", type=float, default=15)
    p.add_argument("--seed", type=int, default=20261220)
    args = p.parse_args()
    if not (1 <= args.sessions <= 32 and args.seconds > 0 and args.window >= 1 and args.delay_ms >= 5
            and args.report_seconds > 0 and args.pause_ms >= 0):
        p.error("invalid settings")
    logging.getLogger("websockets.server").disabled = True
    mock = Upstream(args)
    for key in ("duplicate_upstream", "duplicate_tool_deliveries", "mock_error"):
        mock.counts[key] = 0
    with tempfile.TemporaryDirectory(prefix="mock-soak-") as tmp, contextlib.ExitStack() as stack:
        server = stack.enter_context(local.serve(mock.handle, local.HOST, 0, close_timeout=0.5))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        client = local.launch("rust", args, Path(tmp) / "test", server.socket.getsockname()[1], stack, None)
        start = clock()
        until = start + args.seconds
        stopping = threading.Event()
        emit("config", sessions=args.sessions, seconds=args.seconds, window=args.window,
             delay_max_ms=args.delay_ms, pause_ms=args.pause_ms, loopback_only=True)
        with ThreadPoolExecutor(max_workers=args.sessions) as copies, ThreadPoolExecutor(max_workers=args.sessions) as pool:
            jobs = [pool.submit(lane, i, client, mock, args, until, copies, stopping) for i in range(args.sessions)]
            try:
                while clock() < until and not stopping.wait(min(args.report_seconds, max(0, until - clock()))):
                    if clock() < until:
                        report(mock, start, False)
            finally:
                stopping.set()
            for job in jobs:
                job.result()
        return int(not report(mock, start, True))


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        emit("error", reason=label(exc))
        sys.exit(2)
