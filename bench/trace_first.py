"""Inspect first-turn wire shape on an isolated loopback server.

Only synthetic prompts are used. No user environment, login file, request ID,
path, tool descriptions, system text, or generated text is written to stdout.
"""

import argparse
import contextlib
import json
from pathlib import Path
import sys
import tempfile
import threading
from types import SimpleNamespace
import uuid

sys.dont_write_bytecode = True
import bench_three as bench
import stress_local as local
import trace_tools


class Native(trace_tools.Native):
    def rpc(self, method, params):
        # Don't register the dynamic lookup from the tool benchmark.
        result = bench.latency.Native.rpc(self, method, params)
        if method == "thread/start" and result[0]["modelProvider"] != "localmock":
            raise RuntimeError("wrong provider")
        return result


class Echo(local.Loopback):
    def __init__(self):
        super().__init__("")
        self.frames = []
        self.responses = []

    def respond(self, ws, request):
        self.frames.append((ws, request))
        warm = request.get("generate") is False
        rid = "resp_" + uuid.uuid4().hex
        core = dict(id=rid, model=local.MODEL, status="in_progress",
                    service_tier="default", output=[])
        if request.get("previous_response_id"):
            core["previous_response_id"] = request["previous_response_id"]
        seq = 0

        def emit(kind, **kw):
            nonlocal seq
            ws.send(json.dumps(dict(type=kind, sequence_number=seq, **kw)))
            seq += 1

        emit("response.created", response=core)
        if not warm:
            self.responses.append(rid)
            text = f"BENCH {len(self.responses):04d} OK"
            mid = "msg_" + uuid.uuid4().hex
            item = dict(id=mid, type="message", role="assistant", phase="final_answer",
                        content=[dict(type="output_text", text=text)], status="completed")
            emit("response.output_item.added", output_index=0,
                 item=dict(item, status="in_progress", content=[]))
            emit("response.output_text.delta", output_index=0, item_id=mid, content_index=0, delta=text)
            emit("response.output_item.done", output_index=0, item=item)
            core["output"] = [item]
        core.update(status="completed", usage=dict(input_tokens=100, output_tokens=0 if warm else 10,
                                                  total_tokens=100 if warm else 110))
        emit("response.completed", response=core)
        return True


def size(v):
    return len(json.dumps(v, ensure_ascii=False, separators=(",", ":")).encode())


def describe(loop, tasks):
    assert len({ws for ws, _ in loop.frames}) == 1
    frames = [q for _, q in loop.frames]
    generation = [q for q in frames if q.get("generate") is not False]
    assert len(generation) == 2
    first, second = generation
    items = first["input"]
    messages = [m for m in items if m["type"] == "message"]

    def matches(item, original):
        role = "developer" if original["role"] == "system" else original["role"]
        return (item["role"] == role and len(item["content"]) == 1 and
                item["content"][0].get("text") == original["content"])

    expected = tasks[0][1]
    assert matches(messages[0], expected[0])
    assert all(matches(m, original) for m, original in zip(messages[-3:], expected[1:], strict=True))
    extras = messages[1:-3]
    declarations = [m for m in items if m["type"] == "additional_tools"]
    tools = [tool for m in declarations for tool in m.get("tools", [])]
    nested = sum(len(tool.get("tools", [])) for tool in tools)
    warm = [q for q in frames if q.get("generate") is False]
    return dict(warmups=len(warm), warm_items=sum(len(q["input"]) for q in warm),
                same_cache=all(q.get("prompt_cache_key") == first["prompt_cache_key"] for q in frames),
                parent_on_first=bool(first.get("previous_response_id")),
                system_matches=True, history_matches=True, question_matches=True,
                system_bytes=len(expected[0]["content"].encode()),
                extra_developer=sum(m["role"] == "developer" for m in extras),
                extra_user=sum(m["role"] == "user" for m in extras),
                tool_items=len(declarations), namespaces=sum(t["type"] == "namespace" for t in tools),
                nested_tools=nested, declaration_bytes=sum(size(m) for m in declarations),
                message_ids=sum(bool(m.get("id")) for m in messages),
                max_effort=first["reasoning"]["effort"] == "max",
                summary_auto=first["reasoning"].get("summary") == "auto",
                all_turns=first["reasoning"].get("context") == "all_turns",
                low_verbosity=first.get("text", {}).get("verbosity") == "low",
                explicit_default=first.get("service_tier") == "default",
                parallel=first.get("parallel_tool_calls") is True,
                auto_choice=first.get("tool_choice") == "auto",
                first_bytes=size(first), next_bytes=size(second),
                next_parent=second.get("previous_response_id") == loop.responses[0],
                next_items=len(second["input"]))


def capture(label, binary, rows, toggle=False):
    bench.latency.EFFORT = "max"
    tasks = bench.group_tasks(26123194, 1, rows)[0]
    with tempfile.TemporaryDirectory(prefix="text-probe-") as tmp, contextlib.ExitStack() as stack:
        loop = Echo()
        server = stack.enter_context(local.serve(loop.handle, local.HOST, 0, max_size=8 << 20,
                                                 close_timeout=0.5))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        port = server.socket.getsockname()[1]
        if binary is None:
            session = stack.enter_context(Native(Path(tmp), port, False))
            session.prepare(tasks[0][1][:-1])
        else:
            client = local.launch("rust", SimpleNamespace(rust_mock=binary), Path(tmp)/"rust", port, stack)
            from unittest.mock import patch
            import os
            with patch.dict(os.environ, {"WB_BENCH_KEY": client.key}):
                session = bench.Chat(client.port, 10)
            stack.callback(session.conn.close)
            if toggle:
                original = session.conn.request

                def request(method, url, body, headers, **kwargs):
                    payload = json.loads(body)
                    if not loop.responses:
                        payload.update(tool_choice="auto", tools=[])
                    return original(method, url, json.dumps(payload).encode(), headers, **kwargs)

                session.conn.request = request
        lane = str(uuid.uuid4())
        for _, messages, expected, _ in tasks:
            result = session.measure(messages, expected, lane)
            if not result["exact"]:
                raise RuntimeError("unexpected response")
        stats = describe(loop, tasks)
        if label == "rust":
            assert stats["next_parent"] and stats["next_items"] == 1
        local.emit("shape", client=label, toggle=toggle, **stats)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rust-mock", type=Path, required=True)
    parser.add_argument("--previous-mock", type=Path)
    parser.add_argument("--rows", type=int, default=1800)
    args = parser.parse_args()
    if not 1 <= args.rows <= 10000:
        parser.error("use 1..10000 rows")
    capture("native", None, args.rows)
    capture("rust", args.rust_mock, args.rows)
    if args.previous_mock:
        capture("previous", args.previous_mock, args.rows, True)
    capture("rust", args.rust_mock, args.rows, True)


if __name__ == "__main__":
    main()
