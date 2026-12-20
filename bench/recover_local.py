"""Loopback-only conversation recovery and delivery checks for a Rust mock build.

python -B bench/recover_local.py --rust-mock path/to/workbuddy-rs-040.exe

The mock binary supplies one synthetic account. Check that each create uses
that fixture and the same cache key, without consulting production credentials.
The probe emits only fixed labels, counts and status codes. It dispatches no
real tool or shell action. A failure in one scenario does not hide later ones.
"""

import argparse
import json
import logging
from pathlib import Path
import secrets
import socket
import sys
import tempfile
import uuid
from unittest.mock import patch

sys.dont_write_bytecode = True
import guard_local as guard
import stress_local as local
from guard_local import GuardFailure, check


CASES = ("missing", "missing_after_created", "missing_tool_parent", "missing_twice",
         "summary", "summary_buffered", "text", "argument", "custom_argument",
         "disconnect", "other_error")
RECOVER = {"missing", "missing_after_created", "missing_tool_parent"}
ERROR = "previous_response_not_found"
FIRST, ANSWER, NEXT = "synthetic-first", "synthetic-anchor", "synthetic-next"
SCHEMA = {"type": "function", "function": {"name": "lookup", "description": "Local inert test",
          "parameters": {"type": "object", "properties": {"slot": {"type": "integer"}},
                         "required": ["slot"], "additionalProperties": False}}}


def message(text):
    return {"type": "message", "role": "assistant", "id": "msg_probe", "status": "completed",
            "content": [{"type": "output_text", "text": text}]}


def function(slot):
    return {"type": "function_call", "name": "lookup", "id": f"fc_{slot}", "call_id": f"call_{slot}",
            "arguments": json.dumps({"slot": slot}), "status": "completed"}


class Recovery(guard.Probe):
    def scenario(self, case):
        self.case = case
        self.offset = len(self.observed)
        self.account_matches = True
        self.tag = "resp_" + uuid.uuid4().hex

    def respond(self, ws, request):
        with self.lock:
            self.account_matches &= ws.request.headers.get_all("chatgpt-account-id") == ["mock"]
            self.observed.append((self.sockets[ws], request))
            n = len(self.observed) - self.offset
        case = self.case
        seq = 0

        def send(kind, **fields):
            nonlocal seq
            ws.send(json.dumps(dict(type=kind, sequence_number=seq, **fields)))
            seq += 1

        stub = dict(id=f"{self.tag}_{n}", model=local.MODEL, status="in_progress", output=[],
                    service_tier="default")
        if request.get("previous_response_id"):
            stub["previous_response_id"] = request["previous_response_id"]
        if n == 2:
            if case == "disconnect":
                # We have read a complete create. The sender cannot know
                # whether the generation ran or whether it is safe to retry.
                ws.socket.shutdown(socket.SHUT_RDWR)
                return False
            if case not in ("missing", "other_error"):
                send("response.created", response=stub)
            if case.startswith("summary"):
                send("response.reasoning_summary_text.delta", output_index=0,
                     summary_index=0, delta="synthetic-summary")
            elif case == "text":
                send("response.output_text.delta", output_index=0, content_index=0,
                     delta="synthetic-text")
            elif case == "argument":
                # Intentionally no item.added frame. The argument delta alone
                # must close the replay window, even while tools are buffered.
                send("response.function_call_arguments.delta", output_index=0,
                     item_id="fc_probe", delta='{"slot":')
            elif case == "custom_argument":
                send("response.custom_tool_call_input.delta", output_index=0,
                     item_id="ctc_probe", delta='[["lookup",')
            if case == "missing_tool_parent":
                send("response.failed", response=dict(stub, status="failed", error={"code": ERROR}))
            else:
                send("error", error={"code": "unrelated_failure" if case == "other_error" else ERROR})
            return True
        if n == 3 and case == "missing_twice":
            send("error", error={"code": ERROR})
            return True
        send("response.created", response=stub)
        if n == 1 and case == "missing_tool_parent":
            item = dict(type="function_call", name="workbuddy_batch", id="fc_outer",
                        call_id="call_outer", status="completed", arguments=json.dumps({
                            "calls": [{"name": "lookup", "arguments": {"slot": j}} for j in (1, 2)]}))
        elif n == 1:
            item = message(ANSWER)
        elif n == 3:
            item = function(3)
        else:
            item = message("finished")
        send("response.output_item.done", output_index=0, item=item)
        send("response.completed", response=dict(stub, status="completed", output=[item],
             usage={"input_tokens": 10, "output_tokens": 4, "total_tokens": 14}))
        return True


def submit(client, lane, request, message_id=None, reformat=False):
    conn = client.connection()
    headers = dict(client.headers, **{"X-Conversation-Id": lane,
                   "X-Conversation-Message-Id": message_id or str(uuid.uuid4()),
                   "X-Request-Id": str(uuid.uuid4())})
    data = json.dumps(request, sort_keys=reformat, indent=2 if reformat else None).encode()
    try:
        conn.request("POST", "/v1/chat/completions", data, headers)
        with conn.getresponse() as response:
            status = response.status
            if status != 200:
                return status, json.loads(response.read())["error"]["code"], [], []
            if not request["stream"]:
                choice = json.loads(response.read())["choices"][0]
                return status, None, [choice["message"]], [choice["finish_reason"]]
            chunks, finishes, error = [], [], None
            for line in response:
                if not line.startswith(b"data:"):
                    continue
                raw = line[5:].strip()
                check(error is None, "more_output_after_error")
                if raw == b"[DONE]":
                    finishes.append("done")
                    continue
                frame = json.loads(raw)
                if "error" in frame:
                    error = frame["error"]["code"]
                    continue
                for choice in frame["choices"]:
                    chunks.append(choice.get("delta") or {})
                    if choice.get("finish_reason"):
                        finishes.append(choice["finish_reason"])
            return status, error, chunks, finishes
    finally:
        conn.close()


def text(items):
    return "".join(x.get("content") or "" for x in items)


def tools(items):
    return [item for x in items for item in x.get("tool_calls", [])]


def assistant(calls):
    return dict(role="assistant", content=None,
                tool_calls=[{k: call[k] for k in ("id", "type", "function")} for call in calls])


def tool_result(call, value):
    return {"role": "tool", "tool_call_id": call["id"], "content": value}


def check_rebuild(case, original, delta, rebuilt, calls):
    check(not rebuilt.get("previous_response_id"), "retry_is_not_full")
    check(rebuilt.get("model") == original["model"] and rebuilt["reasoning"]["effort"] == "max",
          "changed_model_or_effort")
    items = rebuilt["input"]
    if case != "missing_tool_parent":
        check(len(items) == 3 and [x["role"] for x in items] == ["user", "assistant", "user"],
              "missing_chat_history")
        check([x["content"][0]["text"] for x in items] == [FIRST, ANSWER, NEXT], "changed_history")
    else:
        check(len(delta["input"]) == 1 and delta["input"][0]["call_id"] == "call_outer",
              "wrong_delta_parent")
        packed = delta["input"][0]["output"]
        if isinstance(packed, list):
            packed = packed[-1]["text"]
        check(json.loads(packed) == ["FIRST", "SECOND"], "wrong_delta_order")
        check([x["type"] for x in items] == ["message", "function_call", "function_call",
                                             "function_call_output", "function_call_output"], "missing_tool_history")
        check(items[0]["content"][0]["text"] == FIRST, "changed_history")
        ids = [c["id"] for c in calls]
        check([x["call_id"] for x in items[1:]] == ids + ids, "wrong_rebuilt_call_order")
        check([x["output"] for x in items[3:]] == ["FIRST", "SECOND"], "wrong_rebuilt_results")
        check([json.loads(x["arguments"]) for x in items[1:3]] == [{"slot": 1}, {"slot": 2}],
              "wrong_rebuilt_arguments")
    check([t.get("name") for t in rebuilt.get("tools", [])] == ["lookup"], "wrong_rebuilt_declarations")


def exercise(client, mock, case):
    mock.scenario(case)
    lane = str(uuid.uuid4())
    streaming = case != "summary_buffered"
    history = [{"role": "user", "content": FIRST}]
    request = dict(model=local.MODEL, stream=streaming, service_tier="default", reasoning_effort="max",
                   messages=history, tools=[SCHEMA], parallel_tool_calls=case in ("missing_tool_parent", "custom_argument"))
    code, error, initial, end = submit(client, lane, request)
    check(code == 200 and not error, "first_turn_failed")
    tail = ["done"] if streaming else []
    calls = tools(initial)
    if case == "missing_tool_parent":
        check(len(calls) == 2 and end == ["tool_calls", *tail], "initial_batch_invalid")
        history += [assistant(calls), tool_result(calls[1], "SECOND"), tool_result(calls[0], "FIRST")]
    else:
        check(not calls and end == ["stop", *tail] and text(initial) == ANSWER, "initial_text_invalid")
        history += [{"role": "assistant", "content": ANSWER}, {"role": "user", "content": NEXT}]
    message_id = str(uuid.uuid4())
    code, error, chunks, end = submit(client, lane, request, message_id)
    observed = mock.observed[mock.offset:]
    retry = case in RECOVER or case == "missing_twice"
    check(len(observed) == 2 + int(retry), "wrong_create_count")
    first, delta = [r for _, r in observed[:2]]
    check(not first.get("previous_response_id") and delta.get("previous_response_id") == mock.tag + "_1",
          "not_a_real_continuation")
    check(observed[0][0] == observed[1][0] and len(delta["input"]) == 1, "not_a_socket_delta")
    check(mock.account_matches and len({r.get("prompt_cache_key") for _, r in observed}) == 1
          and first.get("prompt_cache_key"), "account_or_cache_changed")
    if retry:
        check(observed[2][0] != observed[1][0], "reused_rejected_socket")
        check_rebuild(case, first, delta, observed[2][1], calls)
    if case in RECOVER:
        issued = tools(chunks)
        check(code == 200 and not error and len(issued) == 1 and end == ["tool_calls", "done"],
              "tool_delivery_failed")
        check(issued[0]["function"]["name"] == "lookup" and json.loads(issued[0]["function"]["arguments"]) ==
              {"slot": 3} and issued[0]["id"] == "call_3", "invalid_recovered_tool")
        if case == "missing_tool_parent":
            history[-2:] = reversed(history[-2:])
        duplicate = submit(client, lane, request, message_id, reformat=True)
        check(duplicate == (409, "tool_already_released", [], []), "duplicate_delivery_not_blocked")
        check(len(mock.observed) == mock.offset + 3, "duplicate_reached_upstream")
        history += [assistant(issued), tool_result(issued[0], "THIRD")]
        status, err, final, finish = submit(client, lane, request, message_id)
        check(status == 200 and not err and text(final) == "finished" and not tools(final)
              and finish == ["stop", "done"], "valid_tool_result_blocked")
        check(len(mock.observed) == mock.offset + 4, "unexpected_followup_count")
        socket_id, wire = mock.observed[-1]
        check(socket_id == observed[2][0] and wire.get("previous_response_id") == mock.tag + "_3",
              "lost_recovered_parent")
        check(wire["input"] == [{"type": "function_call_output", "call_id": "call_3", "output": "THIRD"}],
              "incorrect_followup")
    else:
        check(not tools(chunks) and not end and error, "partial_or_missing_error")
        if case in ("summary", "text"):
            check(code == 200 and error == "upstream_response_failed", "stream_error_expected")
            field = "reasoning_content" if case == "summary" else "content"
            check([c.get(field) for c in chunks] == ["synthetic-" + case], "exposed_delta_mismatch")
        elif case == "disconnect":
            check(code == 409 and error == "websocket_closed_or_invalid", "ambiguous_disconnect")
        else:
            expected = ERROR if case == "missing_twice" else "upstream_response_failed"
            check(code == 502 and error == expected and not chunks, "rejection_mismatch")
    local.emit("recovery", case=case, passed=True, creates=len(mock.observed) - mock.offset,
               same_mock_account=mock.account_matches, rebuilds=int(retry), status=code,
               deduplicated=case in RECOVER)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--rust-mock", type=Path, required=True)
    args = p.parse_args()
    logging.getLogger("websockets.server").disabled = True
    passed = 0
    env = local.environment
    with tempfile.TemporaryDirectory(prefix="offline-recovery-") as tmp, patch.object(guard, "Probe", Recovery):
        for protocol in ("batch", "typed", "compact"):
            with patch.object(local, "environment", lambda root: {**env(root), "WB_RS_TOOL_PROTOCOL": protocol}):
                with guard.fixture(args.rust_mock.resolve(strict=True), Path(tmp), secrets.token_hex(24),
                                   "recovery") as (client, mock):
                    for case in CASES:
                        if (protocol == "compact") != (case == "custom_argument"):
                            continue
                        try:
                            exercise(client, mock, case)
                            passed += 1
                        except Exception as exc:
                            local.emit("recovery", case=case, passed=False,
                                       creates=len(mock.observed) - mock.offset,
                                       error=str(exc) if isinstance(exc, GuardFailure) else type(exc).__name__)
    total = 2 * len(CASES) - 1
    local.emit("summary", passed=passed, total=total, loopback_only=True)
    return int(passed != total)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        local.emit("error", reason=str(exc) if isinstance(exc, GuardFailure) else type(exc).__name__)
        sys.exit(2)
