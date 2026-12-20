"""Inspect synthetic A/B tool traffic on isolated loopback providers only.

python -B workbuddy-rs/bench/trace_tools.py --rust-mock PATH

native is the installed CLI's bundled model. native-flat changes the isolated
mock catalog to disable Responses Lite and code-mode-only routing. It is a
diagnostic control, not a claim about the default ChatGPT transport.
"""
import argparse
import contextlib
import http.client
import json
import logging
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading

sys.dont_write_bytecode = True
import stress_local as local
sys.path.insert(0, str(local.ROOT / "test"))
import workbuddy_latency as base
import workbuddy_tools as tools

NAME = tools.TOOL
VALUES = ["19", "23"]
CALLS = [{"name": NAME, "arguments": {"key": key}} for key in ("A", "B")]
PROGRAM = ('const r = await Promise.all([tools.synthetic_lookup({key:"A"}),'
           'tools.synthetic_lookup({key:"B"})]); ')
FAKE_REASON = "offline-synthetic-encrypted-placeholder"


def safe(v, names):
    return v if v in names else "other"


def shape(output):
    if isinstance(output, list):
        return {"items": [shape(part) for part in output]}
    if isinstance(output, dict):
        return {"kind": safe(output.get("type"), ["input_text", "output_text", "text"]),
                "text": shape(output.get("text"))}
    if not isinstance(output, str):
        return {"type": type(output).__name__}
    # Never emit untrusted output, model instructions, code or runtime errors.
    if output in VALUES:
        return {"synthetic": output}
    try:
        if json.loads(output) == VALUES:
            return {"synthetic_json_array": VALUES}
    except ValueError:
        pass
    return {"bytes": len(output.encode()), "contains_values": [v in output for v in VALUES],
            "wall_time": "Wall time" in output, "error": "error" in output.lower(),
            "reference_error": "ReferenceError" in output, "missing_function": "not a function" in output}


def synthetic_values(results):
    values = []
    for item in results:
        output = item.get("output")
        if isinstance(output, list):
            parts = [p.get("text") for p in output if p.get("type") == "input_text"]
            if parts and isinstance(parts[0], str) and "Wall time" in parts[0]:
                parts = parts[1:]
        else:
            parts = [output]
        for part in parts:
            if not isinstance(part, str):
                return False
            if part.strip() in VALUES:
                values.append(part.strip())
            else:
                try:
                    if json.loads(part) != VALUES:
                        return False
                except ValueError:
                    return False
                values.extend(VALUES)
    return values == VALUES


class Trace(local.Loopback):
    def __init__(self, name, split):
        super().__init__("")
        self.name = name
        self.split = split
        self.stage = 0
        self.link = None
        self.result_ids = []
        self.declarations = []
        self.returned = False
        self.first_ws = None
        self.first_cache = None
        self.same_ws = self.same_cache = False
        self.includes_encrypted = True
        self.replayed_reasoning = 0
        self.mode = "unrecognized"
        self.custom_result = False
        self.initial_ids = {}

    def describe(self, q, ws):
        items = q.get("input", [])
        meta = q.get("client_metadata") or {}
        ids = {k: meta.get(k) for k in ("thread_id", "session_id", "turn_id", "root_turn_id")}
        if self.stage == 1:
            self.initial_ids = ids
        cache = q.get("prompt_cache_key")
        if self.stage == 1:
            self.first_ws = ws
            self.first_cache = cache
        else:
            self.same_ws = self.first_ws is ws
            self.same_cache = bool(cache) and cache == self.first_cache
            self.replayed_reasoning += sum(x.get("type") == "reasoning" for x in items)
        included = "reasoning.encrypted_content" in (q.get("include") or [])
        self.includes_encrypted &= included
        decls = []
        def visit(specs, where):
            for spec in specs:
                name, kind = spec.get("name"), spec.get("type")
                if kind == "namespace":
                    visit(spec.get("tools", []), where + "." + safe(name, ["functions"]))
                elif name in (NAME, "workbuddy_batch", "wb_calls") or NAME in json.dumps(spec):
                    decls.append({"name": safe(name, [NAME, "exec", "workbuddy_batch", "wb_calls"]),
                                  "kind": safe(kind, ["function", "custom"]),
                                  "position": where,
                                  "lark": (spec.get("format") or {}).get("syntax") == "lark",
                                  "in_description": NAME in spec.get("description", "")})
        visit(q.get("tools", []), "tools")
        for i, item in enumerate(items):
            if item.get("type") == "additional_tools":
                visit(item.get("tools", []), f"input[{i}].tools")
        if decls:
            self.declarations = decls
        results = [x for x in items if x.get("type") in ("function_call_output", "custom_tool_call_output")]
        result_ok = bool(results) and [x.get("call_id") for x in results] == self.result_ids
        values_ok = synthetic_values(results)
        if results:
            self.returned = result_ok and values_ok and q.get("previous_response_id") == self.link
            self.custom_result = (len(results) == 1 and results[0]["type"] == "custom_tool_call_output"
                                  and isinstance(results[0].get("output"), list)
                                  and all(x.get("type") == "input_text" for x in results[0]["output"]))
        reason = q.get("reasoning") or {}
        known = ("message", "additional_tools", "function_call", "function_call_output",
                 "custom_tool_call_output", "custom_tool_call", "reasoning", "configuration")
        local.emit("frame", client=self.name, stage=self.stage,
                   input_json_bytes=len(json.dumps(items, ensure_ascii=False, separators=(",", ":")).encode()),
                   id_presence=[k for k in ids if ids[k]],
                   id_continuity={k: bool(ids[k]) and self.initial_ids[k] == ids[k] for k in ids} if self.stage == 2 else None,
                   types=[safe(x.get("type"), known) for x in items],
                   roles=[safe(x.get("role"), ["user", "developer", "assistant", None]) for x in items],
                   synthetic_system_positions=[i for i, x in enumerate(items) if tools.SYSTEM in str(x)],
                   top_instructions="instructions" in q, top_tools=len(q.get("tools") or []),
                   parallel=q.get("parallel_tool_calls") is True,
                   auto_choice=q.get("tool_choice") == "auto", max_effort=reason.get("effort") == "max",
                   all_turns=reason.get("context") == "all_turns", auto_summary=reason.get("summary") == "auto",
                   low_verbosity=(q.get("text") or {}).get("verbosity") == "low",
                   cache_present=bool(cache), same_ws=self.same_ws if self.stage > 1 else None,
                   same_cache=self.same_cache if self.stage > 1 else None,
                   include_encrypted=included, replayed_reasoning=self.replayed_reasoning,
                   synthetic_reason_repeated=any(x.get("encrypted_content") == FAKE_REASON for x in items),
                   has_parent=bool(q.get("previous_response_id")),
                   matches_previous=bool(self.link) and q.get("previous_response_id") == self.link,
                   declaration=decls, results_match_ids=result_ok, results_match_values=values_ok,
                   results=[shape(x.get("output")) for x in results])

    def respond(self, ws, q):
        warm = q.get("generate") is False
        if not warm:
            self.stage += 1
            self.describe(q, ws)
        rid = "resp_offline_" + ("warm" if warm else str(self.stage))
        summary = dict(id=rid, model=local.MODEL, status="in_progress", service_tier="default", output=[])
        if q.get("previous_response_id"):
            summary["previous_response_id"] = q["previous_response_id"]
        seq = 0
        def emit(kind, **values):
            nonlocal seq
            ws.send(json.dumps(dict(type=kind, sequence_number=seq, **values)))
            seq += 1
        emit("response.created", response=summary)
        out = []
        if not warm and self.stage == 1:
            names = [d["name"] for d in self.declarations]
            if "wb_calls" in names:
                self.mode = "wb_calls"
                entries = [[c["name"], c["arguments"]] for c in CALLS]
                out = [dict(type="custom_tool_call", name="wb_calls",
                            input=json.dumps(entries, separators=(",", ":")))]
            elif "exec" in names and self.name == "native":
                self.mode = "exec"
                suffix = "text(r[0]); text(r[1]);" if self.split else "text(r);"
                out = [dict(type="custom_tool_call", name="exec", input=PROGRAM + suffix)]
            elif NAME in names:
                self.mode = "function"
                out = [dict(type="function_call", name=NAME, arguments=json.dumps(c["arguments"])) for c in CALLS]
            elif "workbuddy_batch" in names:
                self.mode = "workbuddy_batch"
                out = [dict(type="function_call", name="workbuddy_batch", arguments=json.dumps({"calls": CALLS}))]
            else:
                raise ValueError("declaration_missing")
            reason = dict(type="reasoning", id="rs_offline", summary=[], encrypted_content=FAKE_REASON)
            emit("response.output_item.added", output_index=0, item=reason)
            emit("response.output_item.done", output_index=0, item=reason)
            for i, item in enumerate(out, start=1):
                custom = item["type"] == "custom_tool_call"
                key = "input" if custom else "arguments"
                item.update(id=("ctc_" if custom else "fc_") + str(i), call_id=f"call_offline_{i}", status="completed")
                self.result_ids.append(item["call_id"])
                emit("response.output_item.added", item=dict(item, status="in_progress", **{key: ""}), output_index=i)
                prefix = "response.custom_tool_call_input" if custom else "response.function_call_arguments"
                emit(prefix + ".delta", output_index=i, item_id=item["id"], delta=item[key])
                emit(prefix + ".done", output_index=i, item_id=item["id"], **{key:item[key]})
                emit("response.output_item.done", item=item, output_index=i)
            out.insert(0, reason)
            self.link = rid
        elif not warm:
            part = dict(type="output_text", text="42" if self.returned else "invalid")
            item = dict(id="msg_offline", type="message", status="completed", role="assistant",
                        phase="final_answer", content=[part])
            emit("response.output_item.added", output_index=0, item=dict(item, status="in_progress", content=[]))
            emit("response.output_text.delta", output_index=0, item_id=item["id"], content_index=0, delta=part["text"])
            emit("response.output_item.done", output_index=0, item=item)
            out = [item]
        summary.update(status="completed", output=out, usage=dict(input_tokens=10, output_tokens=2, total_tokens=12))
        emit("response.completed", response=summary)
        return True


class Native(tools.NativeTools):
    def __init__(self, directory, port, flat):
        super().__init__(str(directory), 15)
        self.port, self.flat = port, flat

    def __enter__(self):
        tmp = Path(self.directory)
        env = local.environment(tmp)
        Path(env["CODEX_HOME"]).mkdir()
        binary = shutil.which("codex")
        provider = ('{name="offline",base_url="http://127.0.0.1:' + str(self.port) + '/v1",'
                    'wire_api="responses",requires_openai_auth=false,supports_websockets=true,'
                    'request_max_retries=0,stream_max_retries=0}')
        args = [binary, "app-server", "--listen", "stdio://", "-c", 'model_provider="localmock"',
                "-c", "model_providers.localmock=" + provider, "-c", 'model="' + local.MODEL + '"',
                "-c", 'model_reasoning_effort="max"', "-c", 'service_tier="default"',
                "-c", 'web_search="disabled"', "-c", "project_doc_max_bytes=0",
                "-c", 'sandbox_mode="read-only"', "-c", 'approval_policy="never"']
        for feature in ("apps", "plugins", "memories", "shell_tool", "shell_snapshot"):
            args += ["--disable", feature]
        if self.flat:
            bundled = subprocess.check_output([binary, "debug", "models", "--bundled"], env=env, cwd=tmp,
                                              stderr=subprocess.DEVNULL, timeout=10)
            m = next(x for x in json.loads(bundled)["models"] if x["slug"] == local.MODEL)
            m.pop("tool_mode", None)
            m.update(base_instructions=tools.SYSTEM, model_messages=None, use_responses_lite=False)
            catalog = tmp / "synthetic.json"
            catalog.write_text(json.dumps({"models": [m]}), encoding="utf8")
            args += ["-c", "model_catalog_json=" + json.dumps(catalog.as_posix())]
        self.proc = local.child(args, tmp, env, subprocess.PIPE)
        threading.Thread(target=self._reader, daemon=True).start()
        try:
            self.rpc("initialize", {"clientInfo": {"name": "local_native_probe", "version": "1.0"},
                                    "capabilities": {"experimentalApi": True}})
            self._send({"method": "initialized", "params": {}})
            return self
        except BaseException:
            self.__exit__()
            raise

    def rpc(self, method, params):
        response = super().rpc(method, params)
        if method == "thread/start" and response[0]["modelProvider"] != "localmock":
            raise ValueError("provider")
        return response


class TypedReturn(http.client.HTTPConnection):
    """Present the same two Chat results as reordered, single-part text blocks."""
    def request(self, method, url, body=None, headers=None, **kwargs):
        payload = json.loads(body)
        messages = payload["messages"]
        if messages[-1]["role"] == "tool":
            pair = messages[-2:]
            if not all(m["role"] == "tool" and isinstance(m["content"], str) for m in pair):
                raise ValueError("unexpected results")
            for m in pair:
                m["content"] = [{"type": "text", "text": m["content"]}]
            messages[-2:] = reversed(pair)
            body = json.dumps(payload).encode()
        return super().request(method, url, body, headers, **kwargs)


def probe(name, args):
    trace = Trace(name, args.split)
    with tempfile.TemporaryDirectory(prefix="mock-tool-trace-") as path, contextlib.ExitStack() as stack:
        server = stack.enter_context(local.serve(trace.handle, local.HOST, 0, close_timeout=.5))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        port = server.socket.getsockname()[1]
        history = base.history_for(20261220, 1, args.rows)
        history[0]["content"] = tools.SYSTEM
        if name == "rust":
            obj = local.launch("rust", args, Path(path) / "rust", port, stack, None)
            client = tools.ChatTools.__new__(tools.ChatTools)
            connection = TypedReturn if args.typed_return else http.client.HTTPConnection
            client.conn = connection(local.HOST, obj.port, timeout=10)
            client.key = obj.key
            stack.callback(client.conn.close)
        else:
            client = stack.enter_context(Native(Path(path), port, name == "native-flat"))
            client.prepare(history)
        result = client.measure_tools(history)
        custom = (trace.mode == "wb_calls" and trace.custom_result and any(
            d["name"] == "wb_calls" and d["kind"] == "custom" and d["position"] == "input[0].tools.functions"
            for d in trace.declarations))
        passed = (trace.stage == 2 and trace.returned and result["exact"] and trace.same_ws
                  and trace.same_cache and trace.includes_encrypted and not trace.replayed_reasoning
                  and (name != "rust" or not args.require_custom or custom))
        local.emit("summary", client=name, exact=result["exact"], calls=result["calls"],
                   parallel=result["parallel"], frames=trace.stage, return_link=trace.returned,
                   tool_type=trace.mode, same_ws=trace.same_ws, same_cache=trace.same_cache,
                   include_encrypted=trace.includes_encrypted, replayed_reasoning=trace.replayed_reasoning,
                   custom_output_array=trace.custom_result, passed=passed)
        return passed


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--rust-mock", type=Path)
    p.add_argument("--rows", type=int, default=20)
    p.add_argument("--typed-return", action="store_true", help="return the same results as reversed typed text parts")
    p.add_argument("--rust-only", action="store_true", help="skip the two native fixtures")
    p.add_argument("--split", action="store_true", help="emit the A/B results with two separate text calls in exec")
    p.add_argument("--require-custom", action="store_true", help="require wb_calls for the Rust test")
    args = p.parse_args()
    if (args.require_custom or args.rust_only or args.typed_return) and not args.rust_mock:
        p.error("Rust checks require --rust-mock")
    base.EFFORT = "max"
    logging.getLogger("websockets.server").disabled = True
    passed = True
    for name in ([] if args.rust_only else ["native", "native-flat"]) + (["rust"] if args.rust_mock else []):
        try:
            passed &= probe(name, args)
        except Exception as exc:
            passed = False
            local.emit("failure", client=name, category=type(exc).__name__)
    return int(not passed)


if __name__ == "__main__":
    sys.exit(main())
