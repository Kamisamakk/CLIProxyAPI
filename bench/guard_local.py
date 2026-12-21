"""Deterministic offline checks for the Rust bridge's mock-only build.

python -B bench/guard_local.py --rust-mock path/to/workbuddy-rs-020.exe
Add --expiry to wait out the actual 55-second standby lifetime or --reaper
to check the 15-second idle sweep after a duplicate tool request.
Add --dial for a controlled delayed-upgrade comparison with preconnect on and off.
Add --routing for model-specific upgrades and private tool-turn state checks.
Add --admission for rejected uploads, incomplete tool rounds and stable history matching.
Add --idle for passive ping replies and safe recovery after an upstream close.
Only synthetic data, loopback sockets and a temporary receipt database are used.
"""

import argparse
import concurrent.futures
import contextlib
import http.client
import json
import logging
from pathlib import Path
import secrets
import select
import socket
import tempfile
import threading
import time
import uuid

from websockets.sync.server import serve

import stress_local as local


class GuardFailure(Exception):
    pass


def check(condition, code):
    if not condition:
        raise GuardFailure(code)


def marker(lane, turn=0):
    return f"SYNTH_normal_{lane}_{turn}_lane{lane}"


def body(tag, tool=False):
    req = dict(model=local.MODEL, stream=False, service_tier="default",
               reasoning_effort="max", messages=[{"role": "user", "content": tag}])
    if tool:
        req.update(parallel_tool_calls=False, tools=[{"type": "function", "function": {
            "name": "lookup", "parameters": {"type": "object", "properties": {}}}}])
    return json.dumps(req, separators=(",", ":")).encode()


class Probe(local.Loopback):
    def __init__(self, mode):
        super().__init__("")
        self.mode = mode
        self.first_handshake = threading.Event()
        self.entered = threading.Event()
        self.release = threading.Event()
        self.sockets = {}
        self.bound = {}
        self.observed = []
        self.routing = {}
        self.route_states = {}

    def handle(self, ws):
        header_names = {k.lower().replace("-", "_") for k in ws.request.headers}
        with self.lock:
            n = len(self.sockets) + 1
            self.sockets[ws] = n
            self.bound[n] = bool(header_names.intersection({
                "session_id", "conversation_id", "x_session_id", "x_conversation_id"}))
            if self.mode in ("routing", "admission", "idle"):
                self.routing[n] = (ws.request.headers.get_all("x-codex-routing-hint"),
                                   ws.request.headers.get_all("x-responsesapi-include-timing-metrics"),
                                   "x_codex_turn_state" in header_names)
                self.route_states[n] = secrets.token_hex(16)
        if n == 1:
            if self.mode == "closed":
                ws.socket.shutdown(socket.SHUT_RDWR)
            elif self.mode == "stale":
                # This frame predates any client request. It makes the spare
                # unusable even though its TCP connection is still alive.
                ws.send(json.dumps({"type": "response.output_text.delta",
                                    "output_index": 0, "item_id": "stale", "delta": "stale"}))
            self.first_handshake.set()
        super().handle(ws)

    def respond(self, ws, request):
        with self.lock:
            self.observed.append((self.sockets[ws], request))
            attempt = len(self.observed)
        if self.mode == "routing":
            return self.route_response(ws, request)
        if self.mode in ("admission", "idle"):
            return self.admission_response(ws, request, attempt)
        if self.mode not in ("receipt", "reaper"):
            return super().respond(ws, request)
        if self.mode == "receipt" and attempt == 1:
            self.entered.set()
            if not self.release.wait(12):
                return False
        # A tool declaration only. Never invoke an external program.
        follow = self.mode == "reaper" and attempt > 1
        response = dict(id="resp_answer" if follow else "resp_guard",
                        status="in_progress", model=local.MODEL,
                        service_tier="default", output=[])
        item = dict(type="function_call", name="lookup", arguments="{}",
                    call_id="call_guard", id="fc_guard", status="completed")
        if follow:
            if request.get("previous_response_id"):
                response["previous_response_id"] = request["previous_response_id"]
            item = dict(type="message", role="assistant", id="msg_done", status="completed",
                        content=[dict(type="output_text", text="ack")])
        ws.send(json.dumps(dict(type="response.created", sequence_number=0, response=response)))
        ws.send(json.dumps(dict(type="response.output_item.done", sequence_number=1,
                                output_index=0, item=item)))
        response.update(status="completed", output=[item],
                        usage=dict(input_tokens=4, output_tokens=3, total_tokens=7))
        ws.send(json.dumps(dict(type="response.completed", sequence_number=2, response=response)))
        return True

    def route_response(self, ws, request):
        with self.lock:
            n = self.sockets[ws]
            turn = sum(socket_id == n for socket_id, _ in self.observed)
            state = self.route_states[n]
        rid = f"resp_{n}_{turn}"
        resp = dict(id=rid, model=request["model"], status="in_progress", output=[], service_tier="default")
        if "previous_response_id" in request:
            resp["previous_response_id"] = request["previous_response_id"]
        ws.send(json.dumps(dict(type="response.created", sequence_number=0, response=resp)))
        if turn == 1:
            ws.send(json.dumps(dict(type="response.metadata", response_id=rid,
                                    headers={"X-Codex-Turn-State": [state] if n == 1 else state})))
            item = dict(type="function_call", name="lookup", arguments="{}",
                        call_id=f"call_{n}", id=f"fc_{n}", status="completed")
        else:
            item = dict(type="message", role="assistant", id=f"msg_{n}_{turn}", status="completed",
                        content=[dict(type="output_text", text="ack")])
        ws.send(json.dumps(dict(type="response.output_item.done", sequence_number=1,
                                output_index=0, item=item)))
        ws.send(json.dumps(dict(type="responsesapi.websocket_timing", response_id=rid,
                                timing_metrics={"pre_inference_ms": 2, "num_engine_calls": 1})))
        resp.update(status="completed", output=[item],
                    usage=dict(input_tokens=4, output_tokens=3, total_tokens=7))
        ws.send(json.dumps(dict(type="response.completed", sequence_number=2, response=resp)))
        return True

    def admission_response(self, ws, request, attempt):
        items = request["input"]
        follow = any(i.get("type") == "function_call_output" for i in items)
        if not follow and not any(i.get("type") == "additional_tools" for i in items):
            return super().respond(ws, request)
        resp = dict(id=f"resp_admission_{attempt}", model=request["model"],
                    status="in_progress", service_tier="default", output=[])
        if request.get("previous_response_id"):
            resp["previous_response_id"] = request["previous_response_id"]
        ws.send(json.dumps(dict(type="response.created", sequence_number=0, response=resp)))
        if follow:
            item = dict(type="message", id="msg_answer", role="assistant", status="completed",
                        content=[dict(type="output_text", text="ack")])
        else:
            state = self.route_states[self.sockets[ws]]
            ws.send(json.dumps(dict(type="response.metadata", response_id=resp["id"],
                                    headers={"x-codex-turn-state": state})))
            calls = [dict(name="lookup", arguments=dict(key=k, version=1)) for k in ("a", "b")]
            item = dict(type="function_call", name="workbuddy_batch", status="completed",
                        arguments=json.dumps({"calls": calls}), call_id=f"call_outer_{attempt}", id="fc_batch")
        ws.send(json.dumps(dict(type="response.output_item.done", sequence_number=1,
                                item=item, output_index=0)))
        resp.update(status="completed", output=[item],
                    usage=dict(input_tokens=4, output_tokens=3, total_tokens=7))
        ws.send(json.dumps(dict(type="response.completed", sequence_number=2, response=resp)))
        return True

    def order(self):
        with self.lock:
            return [request["input"][-1]["content"][0]["text"] for _, request in self.observed]


def response(conn):
    try:
        with conn.getresponse() as res:
            return res.status, json.loads(res.read())
    finally:
        conn.close()


class Client:
    def __init__(self, port, key):
        self.port = port
        self.headers = {"Authorization": "Bearer " + key, "X-Client-Product": "WorkBuddy",
                        "Content-Type": "application/json"}

    def connection(self):
        return http.client.HTTPConnection(local.HOST, self.port, timeout=6)

    def post(self, tag, lane=None, idem=None):
        conn = self.connection()
        headers = dict(self.headers)
        if lane is not None:
            headers["X-Conversation-Id"] = lane
        if idem is not None:
            headers["Idempotency-Key"] = idem
        conn.request("POST", "/v1/chat/completions", body(tag, tool=idem is not None), headers)
        return conn

    def tool_turn(self, request, lane, message_id, *, reformat=False):
        conn = self.connection()
        headers = {**self.headers, "X-Conversation-Id": lane,
                   "X-Conversation-Message-Id": message_id, "X-Request-ID": str(uuid.uuid4())}
        payload = json.dumps(request, sort_keys=reformat, indent=2 if reformat else None).encode()
        conn.request("POST", "/v1/chat/completions", payload, headers)
        return response(conn)

    def hold_headers(self, tag, lane):
        conn = self.connection()
        payload = body(tag)
        conn.putrequest("POST", "/v1/chat/completions")
        for k, v in self.headers.items():
            conn.putheader(k, v)
        conn.putheader("X-Conversation-Id", lane)
        conn.putheader("Content-Length", str(len(payload)))
        conn.putheader("Expect", "100-continue")
        conn.endheaders()
        # Hyper writes 100 Continue when the handler first polls the body.
        # This proves the initial request already owns the lane.
        buf = bytearray()
        while not buf.endswith(b"\r\n\r\n"):
            data = conn.sock.recv(1024)
            check(data and len(buf) < 4096, "missing_continue")
            buf.extend(data)
        check(buf.startswith(b"HTTP/1.1 100 "), "expected_continue")
        return conn, payload


def echo(conn, expected):
    code, result = response(conn)
    check(code == 200, "unexpected_chat_status")
    choice = result["choices"][0]
    check(choice["finish_reason"] == "stop" and choice["message"]["content"] == expected,
          "incorrect_echo")
    check(result.get("service_tier") == "default", "unexpected_tier")


@contextlib.contextmanager
def fixture(binary, tmp, key, mode, preconnect=True, upgrade=None):
    mock = Probe(mode)
    with serve(mock.handle, local.HOST, 0, close_timeout=0.4, open_timeout=3, process_request=upgrade,
               max_size=4 << 20) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        port = local.free_port()
        upstream = server.socket.getsockname()[1]
        env = local.environment(tmp)
        env.update(WB_RS_MOCK_WS=f"ws://{local.HOST}:{upstream}/v1/responses",
                   WB_RS_STATE=str(tmp / "state"), WB_RS_KEY=key,
                   WB_RS_PORT=str(port), WB_RS_PRECONNECT=str(int(preconnect)))
        if mode == "admission":
            env.update(WB_RS_UPLOAD_MS="400")
        proc = local.child([str(binary)], tmp, env)
        try:
            local.ready(proc, port)
            if preconnect and mode != "joining":
                check(mock.first_handshake.wait(5), "missing_standby")
                check(not mock.bound[1], "session_header_on_standby")
            client = Client(port, key)
            for url in ("/healthz", "/v1/models"):
                conn = client.connection()
                conn.request("GET", url, headers=client.headers)
                status, _ = response(conn)
                check(status == 200, "fixture_unavailable")
            check(not mock.observed, "unsolicited_request")
            if not preconnect:
                check(not mock.sockets, "preconnect_not_disabled")
            yield client, mock
            check(not mock.snapshot()["mock_error"], "mock_error")
            check(all(r.get("type") == "response.create" and r.get("generate") is not False
                      and r.get("service_tier") == "default" for _, r in mock.observed),
                  "unexpected_create")
        finally:
            mock.release.set()
            local.close_child(proc)


def ordering(client, mock):
    for cancel in (False, True):
        lane = str(uuid.uuid4())
        start = len(mock.observed)
        n = 3 if cancel else 1
        first, follower, other = marker(n), marker(n, 1), marker(n+1)
        a, payload = client.hold_headers(first, lane)
        with contextlib.ExitStack() as stack:
            stack.callback(a.close)
            b = client.post(follower, lane=lane)
            stack.callback(b.close)
            echo(client.post(other, lane=str(uuid.uuid4())), other)
            check(mock.order()[start:] == [other] and not select.select([b.sock], [], [], 0)[0],
                  "follower_overtook_upload")
            if cancel:
                a.close()
            else:
                a.send(payload)
                echo(a, first)
            echo(b, follower)
            expected = [other, follower] if cancel else [other, first, follower]
            check(mock.order()[start:] == expected, "wrong_order_after_release")
    check(mock.observed[0][0] == 1, "ready_standby_not_used")
    with mock.lock:
        owners = {}
        for ws, req in mock.observed:
            lane = local.MARKER.fullmatch(req["input"][-1]["content"][0]["text"])[2]
            check(owners.setdefault(ws, lane) == lane, "socket_reassigned")
    local.emit("ordering", passed=True, scenarios=2, creates=len(mock.observed),
               standby_without_session=True, isolated=True)


def receipts(binary, tmp, key):
    idem = secrets.token_hex(20)
    tag = marker(5)
    with fixture(binary, tmp, key, "receipt") as (client, mock):
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            active = pool.submit(response, client.post(tag, idem=idem))
            try:
                check(mock.entered.wait(4), "no_first_create")
                status, result = response(client.post(tag, idem=idem))
                check(status == 409 and result["error"]["code"] == "request_in_flight",
                      "concurrent_duplicate_not_blocked")
            finally:
                mock.release.set()
            status, result = active.result(timeout=6)
            check(status == 200 and result["choices"][0]["finish_reason"] == "tool_calls"
                  and len(result["choices"][0]["message"]["tool_calls"]) == 1, "tool_not_delivered")
        check(len(mock.observed) == 1, "duplicate_create")
    # Keep the exact same state directory, synthetic caller and idempotency key.
    with fixture(binary, tmp, key, "restart") as (client, mock):
        status, result = response(client.post(tag, idem=idem))
        check(status == 409 and result["error"]["code"] == "tool_already_released"
              and not mock.observed, "receipt_lost_on_restart")
    local.emit("idempotency", passed=True, anonymous=True, creates=1,
               in_flight_status=409, after_restart_status=409)


def cross_version(previous, current, tmp, key):
    # Both boots use the same disposable database. Never use a real login.
    for label, writer, reader in (("upgrade", previous, current), ("rollback", current, previous)):
        lane, message = str(uuid.uuid4()), str(uuid.uuid4())
        request = json.loads(body(marker(7), tool=True))
        with fixture(writer, tmp, key, "reaper") as (client, mock):
            code, answer = client.tool_turn(request, lane, message)
            check(code == 200 and answer["choices"][0]["finish_reason"] == "tool_calls"
                  and len(mock.observed) == 1, "cross_version_not_written")
        with fixture(reader, tmp, key, "restart") as (client, mock):
            code, result = client.tool_turn(request, lane, message, reformat=True)
            check(code == 409 and result["error"]["code"] == "tool_already_released"
                  and not mock.observed, "cross_version_receipt_lost")
        local.emit("cross_version", direction=label, passed=True, creates=1, retry_status=code)


def metadata(client, mock):
    lane, message = str(uuid.uuid4()), str(uuid.uuid4())
    request = json.loads(body(marker(8), tool=True))
    msg = request["messages"][0]
    msg.update(agent="test", traceId="first", queuePosition=1, usage={"tokens": 0},
               content=[dict(type="text", text=marker(8), annotations=[])])
    status, answer = client.tool_turn(request, lane, message)
    check(status == 200 and answer["choices"][0]["finish_reason"] == "tool_calls",
          "metadata_rejected")
    initial_socket, first = mock.observed[0]
    check("traceId" not in json.dumps(first["input"]) and "annotations" not in json.dumps(first["input"]),
          "metadata_forwarded")
    msg.update(traceId="second", queuePosition=3)
    msg["content"][0]["annotations"] = [{"type": "url_citation", "url": "https://example.com"}]
    status, duplicate = client.tool_turn(request, lane, message)
    check(status == 409 and duplicate["error"]["code"] == "tool_already_released"
          and len(mock.observed) == 1, "metadata_replayed_tool")
    assistant = dict(answer["choices"][0]["message"], traceId="event", isMeta=False)
    request["messages"].extend([assistant, dict(role="tool", tool_call_id="call_guard",
        content=[dict(type="text", text="answer", annotations=[])], messageId="tool", stepSeq=3)])
    status, final = client.tool_turn(request, lane, message)
    check(status == 200 and final["choices"][0]["message"]["content"] == "ack"
          and len(mock.observed) == 2, "metadata_followup")
    sock, second = mock.observed[1]
    check(sock == initial_socket and second.get("previous_response_id") == "resp_guard"
          and len(second["input"]) == 1 and second["input"][0]["call_id"] == "call_guard",
          "metadata_lost_parent")
    # An unsupported semantic field must still be rejected before submission.
    request["messages"][0]["name"] = "not_supported"
    status, _ = client.tool_turn(request, lane, str(uuid.uuid4()))
    check(status == 422 and len(mock.observed) == 2, "semantic_field_dropped")
    local.emit("metadata", passed=True, retry=409, parent=True, creates=2, invalid_semantics=422)


def cancelled_history(client, mock):
    request = json.loads(body(marker(29)))
    request["messages"][:0] = [
        dict(role="user", content="Synthetic cancelled turn."),
        dict(role="assistant", content=None, reasoning_content="partial", isPartialAborted=True),
    ]
    status, _ = client.tool_turn(request, str(uuid.uuid4()), str(uuid.uuid4()))
    check(status == 200 and len(mock.observed) == 1, "cancelled_history_rejected")
    wire = mock.observed[0][1]
    check(len(wire["input"]) == 2 and all(item["role"] == "user" for item in wire["input"])
          and "partial" not in json.dumps(wire["input"]), "cancelled_reasoning_forwarded")
    local.emit("cancelled_history", passed=True, status=status, creates=1, visible_items=2)


def effort(client, mock):
    for i, (tools, requested, actual) in enumerate([
            (False, "none", "low"), (True, "none", "none"), (False, "max", "max")]):
        request = json.loads(body(marker(i + 20), tool=tools))
        request["reasoning_effort"] = requested
        request["messages"][0].update(messageId="external", isMeta=True)
        status, _ = client.tool_turn(request, str(uuid.uuid4()), str(uuid.uuid4()))
        check(status == 200 and mock.observed[-1][1]["reasoning"]["effort"] == actual,
              "wrong_effective_effort")
    local.emit("effort", passed=True, cases=3)


def reaper(client, mock):
    # The same user message spans the original tool call and the tool result.
    lane, message_id = str(uuid.uuid4()), str(uuid.uuid4())
    request = json.loads(body(marker(7), tool=True))
    status, first = client.tool_turn(request, lane, message_id)
    check(status == 200 and first["choices"][0]["finish_reason"] == "tool_calls",
          "missing_first_tool")
    status, duplicate = client.tool_turn(request, lane, message_id, reformat=True)
    check(status == 409 and duplicate["error"]["code"] == "tool_already_released"
          and len(mock.observed) == 1, "duplicate_changed_parent")
    # Cross a real reaper tick, well before the session's 150 s idle timeout.
    time.sleep(16)
    with mock.lock:
        sockets_before = len(mock.sockets)
    request["messages"].extend([first["choices"][0]["message"],
                                {"role": "tool", "tool_call_id": "call_guard", "content": "answer"}])
    status, final = client.tool_turn(request, lane, message_id)
    check(status == 200 and final["choices"][0]["message"]["content"] == "ack"
          and len(mock.observed) == 2, "bad_tool_followup")
    socket, wire = mock.observed[1]
    continued = (socket == mock.observed[0][0] and wire.get("previous_response_id") == "resp_guard"
                 and len(wire["input"]) == 1 and wire["input"][0]["type"] == "function_call_output"
                 and wire["input"][0].get("call_id") == "call_guard"
                 and wire["input"][0].get("output") == "answer")
    local.emit("reaper", passed=continued, duplicate_status=409, creates=len(mock.observed),
               same_socket=socket == mock.observed[0][0], previous_response=bool(wire.get("previous_response_id")),
               input_count=len(wire["input"]))
    check(continued, "live_parent_lost_after_409")
    # The delayed follow-up arrives long after the standby refill throttle.
    # It owns a live connection, so it must not open another unused socket.
    time.sleep(0.4)
    with mock.lock:
        added = len(mock.sockets) - sockets_before
    local.emit("standby_replenishment", new_handshakes=added, creates=len(mock.observed))
    check(added == 0, "unexpected_background_handshake")


def routing(client, mock):
    # Interleave three live parents, including two using the same model, so a
    # global, per-account or per-model state slot fails.
    sessions = []
    for i, model in enumerate((local.MODEL, "gpt-6.2-astra", local.MODEL)):
        request = json.loads(body(marker(10 + i), tool=True))
        request["model"] = model
        lane, message = str(uuid.uuid4()), str(uuid.uuid4())
        status, result = client.tool_turn(request, lane, message)
        check(status == 200 and result["choices"][0]["finish_reason"] == "tool_calls",
              "routing_initial_tool")
        sock, wire = mock.observed[-1]
        if i == 0:
            check(sock == 1 and not mock.bound[sock], "routing_unbound_standby")
        else:
            check(all(sock != prior[0] for prior in sessions), "routing_socket_reassigned")
        hints, timing, has_state = mock.routing[sock]
        check(hints == [f"model={model};tier=default"] and timing == ["true"] and not has_state,
              "routing_handshake")
        check("x-codex-turn-state" not in wire.get("client_metadata", {})
              and not wire.get("previous_response_id"), "routing_new_session")
        check(mock.route_states[sock] not in json.dumps(result), "routing_state_exposed")
        call = result["choices"][0]["message"]
        request["messages"].extend([call, {"role": "tool", "tool_call_id": call["tool_calls"][0]["id"],
                                          "content": "answer"}])
        sessions.append((sock, lane, message, request))

    for i, (sock, lane, message, request) in enumerate(sessions):
        status, result = client.tool_turn(request, lane, message)
        check(status == 200 and result["choices"][0]["message"]["content"] == "ack",
              "routing_tool_reply")
        returned_socket, wire = mock.observed[-1]
        check(returned_socket == sock and wire.get("previous_response_id") == f"resp_{sock}_1"
              and len(wire["input"]) == 1 and wire["input"][0].get("call_id") == f"call_{sock}"
              and wire.get("client_metadata", {}).get("x-codex-turn-state") == mock.route_states[sock],
              "routing_wrong_tool_state")
        check(mock.route_states[sock] not in json.dumps(result), "routing_state_exposed")
        request["messages"].extend([result["choices"][0]["message"],
                                    {"role": "user", "content": marker(10 + i, 1)}])
        status, result = client.tool_turn(request, lane, str(uuid.uuid4()))
        returned_socket, wire = mock.observed[-1]
        check(status == 200 and result["choices"][0]["message"]["content"] == "ack"
              and returned_socket == sock and wire.get("previous_response_id") == f"resp_{sock}_2"
              and "x-codex-turn-state" not in wire.get("client_metadata", {}), "routing_state_retained")
    check(len(mock.observed) == 3 * len(sessions), "routing_replayed")
    local.emit("routing", passed=True, sessions=len(sessions), creates=len(mock.observed), unbound_standby=True,
               model_hint=True, timing_requested=True, isolated_tool_states=True,
               new_user_state_cleared=True)


def admission_upload(client, lane, case):
    if case == "slow_upload":
        conn, _ = client.hold_headers(marker(15), lane)
        with contextlib.closing(conn):
            # The admitted upload never supplies a body. Another lane can
            # still complete and the original connection must receive 408.
            echo(client.post(marker(16), lane=str(uuid.uuid4())), marker(16))
            conn.sock.settimeout(1.8)
            try:
                with conn.getresponse() as res:
                    return res.status
            except TimeoutError:
                return 0
    with contextlib.closing(client.connection()) as conn:
        conn.putrequest("POST", "/v1/chat/completions")
        for name, value in client.headers.items():
            conn.putheader(name, value)
        conn.putheader("X-Conversation-Id", lane)
        conn.putheader("Content-Length", "invalid" if case == "bad_length" else str((32 << 20) + 1))
        conn.endheaders()
        conn.sock.settimeout(1.8)
        try:
            with conn.getresponse() as res:
                return res.status
        except TimeoutError:
            return 0


def open_tool_batch(client, mock):
    lane, message = str(uuid.uuid4()), str(uuid.uuid4())
    request = json.loads(body(marker(14), tool=True))
    request["parallel_tool_calls"] = True
    request["tools"][0]["function"]["parameters"] = {
        "type": "object", "properties": {"key": {"type": "string"}, "version": {"type": "integer"}},
        "required": ["key", "version"], "additionalProperties": False}
    before = len(mock.observed)
    status, first = client.tool_turn(request, lane, message)
    check(status == 200 and first["choices"][0]["finish_reason"] == "tool_calls"
          and len(mock.observed) == before + 1, "admission_initial_tool")
    sock, initial = mock.observed[-1]
    check(initial["input"][0]["tools"][0]["name"] == "workbuddy_batch", "admission_not_batch")
    assistant = first["choices"][0]["message"]
    calls = assistant["tool_calls"]
    check(len(calls) == 2, "admission_wrong_call_count")
    request["messages"].append(assistant)
    return lane, message, request, calls, sock, before + 1


def idle(client, mock):
    for fault in ("close", "ping"):
        lane, message, request, calls, sock, count = open_tool_batch(client, mock)
        with mock.lock:
            peer = next(conn for conn, number in mock.sockets.items() if number == sock)
        elapsed = None
        if fault == "ping":
            # A nonempty random payload requires a matching pong. No client
            # request can trigger the reply: tool results are withheld here.
            start = time.perf_counter()
            pong = peer.ping(secrets.token_bytes(12)).wait(3)
            elapsed = round((time.perf_counter() - start) * 1000, 2)
            if not pong:
                local.emit("idle", fault=fault, passed=False, pong=False, elapsed_ms=elapsed,
                           idle_creates=len(mock.observed) - count)
                raise GuardFailure("missing_idle_pong")
        else:
            # Complete a server-side close before the client submits results.
            peer.close(1000)
        check(len(mock.observed) == count, "unsolicited_idle_create")
        request["messages"].extend([
            dict(role="tool", tool_call_id=calls[1]["id"], content="B"),
            dict(role="tool", tool_call_id=calls[0]["id"], content="A")])
        status, final = client.tool_turn(request, lane, message)
        check(status == 200 and final["choices"][0]["message"]["content"] == "ack"
              and len(mock.observed) == count + 1, "idle_followup_failed")
        returned, wire = mock.observed[-1]
        items = wire["input"]
        state = wire.get("client_metadata", {}).get("x-codex-turn-state")
        if fault == "ping":
            safe = (sock == returned and wire.get("previous_response_id") == f"resp_admission_{count}"
                    and state == mock.route_states[sock] and len(items) == 1
                    and items[0].get("type") == "function_call_output"
                    and items[0].get("call_id") == f"call_outer_{count}"
                    and items[0].get("output") == '["A","B"]')
        else:
            safe = (sock != returned and not wire.get("previous_response_id") and state is None
                    and [i.get("type") for i in items] == ["message", "function_call", "function_call",
                                                          "function_call_output", "function_call_output"]
                    and items[0]["role"] == "user" and wire["tools"][0]["name"] == "lookup"
                    and all(items[i+1]["call_id"] == calls[i]["id"] == items[i+3]["call_id"]
                            and items[i+1]["name"] == "lookup" and items[i+3]["output"] == value
                            for i, value in enumerate(("A", "B"))))
        local.emit("idle", fault=fault, passed=safe, pong=elapsed is not None, elapsed_ms=elapsed,
                   same_socket=sock == returned, parent=bool(wire.get("previous_response_id")),
                   input_count=len(items), idle_creates=0, followup_creates=1)
        check(safe, "unsafe_idle_recovery")


def admission(client, mock):
    # Run every case even on old binaries so a baseline records each failure.
    passed = True
    for case, expected in (("partial_results", 422), ("argument_spaces", None),
                           ("argument_order", None), ("schema_order", None),
                           ("bad_length", 400), ("oversize", 413), ("slow_upload", 408),
                           ("changed_argument", None), ("changed_schema", None)):
        lane, message, request, calls, sock, count = open_tool_batch(client, mock)
        fn = request["tools"][0]["function"]
        if case in ("argument_spaces", "argument_order", "changed_argument"):
            for call in calls:
                args = json.loads(call["function"]["arguments"])
                if case == "argument_order":
                    args = dict(reversed(args.items()))
                elif case == "changed_argument":
                    args["version"] = 2
                call["function"]["arguments"] = json.dumps(
                    args, separators=(",", ":"), indent=2 if case == "argument_spaces" else None)
        if case == "schema_order":
            props = fn["parameters"]["properties"]
            fn["parameters"]["properties"] = dict(reversed(props.items()))
        if case == "changed_schema":
            fn["parameters"]["properties"]["version"]["description"] = "new constraint"
        # Return the second call first, preserving correlation by call ID.
        request["messages"].append(dict(role="tool", tool_call_id=calls[1]["id"], content="B"))
        rejected = None
        if case == "partial_results":
            rejected, _ = client.tool_turn(request, lane, message)
        elif expected is not None:
            rejected = admission_upload(client, lane, case)
        request["messages"].append(dict(role="tool", tool_call_id=calls[0]["id"], content="A"))
        status, final = client.tool_turn(request, lane, message)
        answered = status == 200 and final["choices"][0]["message"]["content"] == "ack"
        returned, follow = mock.observed[-1]
        linked = follow.get("previous_response_id") == f"resp_admission_{count}"
        state = follow.get("client_metadata", {}).get("x-codex-turn-state")
        items = follow["input"]
        on_wire = len(mock.observed) == count + 1 + int(case == "slow_upload")
        if case in ("changed_argument", "changed_schema"):
            valid = not follow.get("previous_response_id") and state is None and len(items) > 1
        else:
            valid = (returned == sock and linked and state == mock.route_states[sock] and len(items) == 1
                     and items[0].get("call_id") == f"call_outer_{count}"
                     and items[0].get("type") == "function_call_output"
                     and items[0].get("output") == '["A","B"]')
        ok = expected == rejected and answered and on_wire and valid
        local.emit("admission", case=case, passed=ok, rejection=rejected, same_socket=returned == sock,
                   parent=linked, state_restored=state == mock.route_states[sock],
                   input_count=len(items), no_replay=on_wire, answered=answered)
        passed &= ok
    check(passed, "admission_regression")


def dial_test(binary, tmp, key):
    # Delay the HTTP upgrade only. Time the application request separately
    # and require exactly one create, even if the caller joins a pending dial.
    delay = 0.45
    for mode in ("cold", "ready", "joining"):
        entered = threading.Event()

        def upgrade(_ws, _req):
            entered.set()
            time.sleep(delay)

        with fixture(binary, tmp, key, mode, mode != "cold", upgrade) as (client, mock):
            if mode == "joining":
                check(entered.wait(1), "absent_upgrade")
            elif mode == "cold":
                check(not entered.is_set(), "unexpected_upgrade")
            start = time.perf_counter()
            tag = marker(8)
            echo(client.post(tag, lane=str(uuid.uuid4())), tag)
            elapsed = round((time.perf_counter() - start) * 1000, 2)
            check(len(mock.observed) == 1 and mock.observed[0][0] == 1, "duplicate_dial_or_create")
            check(mock.bound[1] == (mode == "cold"), "bad_handshake_ownership")
            local.emit("upgrade", mode=mode, passed=True, simulated_ms=round(delay * 1000),
                       request_ms=elapsed, creates=1)


def run(args):
    logging.getLogger("websockets.server").disabled = True
    binary = args.rust_mock.resolve(strict=True)
    key = secrets.token_hex(24)
    with tempfile.TemporaryDirectory(prefix="wb-guard-") as root:
        tmp = Path(root)
        with fixture(binary, tmp, key, "order") as (client, mock):
            ordering(client, mock)
        receipts(binary, tmp, key)
        if args.previous_mock:
            cross_version(args.previous_mock.resolve(strict=True), binary, tmp, key)
        if args.idle:
            with fixture(binary, tmp, key, "idle") as (client, mock):
                idle(client, mock)
        if args.admission:
            with fixture(binary, tmp, key, "admission") as (client, mock):
                admission(client, mock)
        if args.routing:
            with fixture(binary, tmp, key, "routing") as (client, mock):
                routing(client, mock)
        if args.dial:
            dial_test(binary, tmp, key)
        if args.metadata:
            with fixture(binary, tmp, key, "reaper") as (client, mock):
                metadata(client, mock)
            with fixture(binary, tmp, key, "order") as (client, mock):
                effort(client, mock)
            with fixture(binary, tmp, key, "order") as (client, mock):
                cancelled_history(client, mock)
        if args.reaper:
            with fixture(binary, tmp, key, "reaper") as (client, mock):
                reaper(client, mock)
        for mode in ["closed", "stale"] + (["expired"] if args.expiry else []):
            with fixture(binary, tmp, key, mode) as (client, mock):
                if mode == "expired":
                    time.sleep(56)
                echo(client.post(marker(6), lane=str(uuid.uuid4())), marker(6))
                check(len(mock.observed) == 1 and mock.observed[0][0] != 1, "retired_socket_used")
                local.emit("standby", fault=mode, passed=True, creates=1, discarded=True)
    local.emit("guard", passed=True, loopback=True, paid_requests=0)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rust-mock", type=Path, required=True)
    parser.add_argument("--previous-mock", type=Path, help="test receipt compatibility in both directions")
    parser.add_argument("--expiry", action="store_true", help="include a 56-second standby expiry test")
    parser.add_argument("--metadata", action="store_true", help="check WorkBuddy metadata and effort compatibility")
    parser.add_argument("--reaper", action="store_true", help="test a live parent across an idle sweep")
    parser.add_argument("--dial", action="store_true", help="compare delayed upgrades with and without preconnect")
    parser.add_argument("--routing", action="store_true", help="check routing headers and tool-turn isolation")
    parser.add_argument("--admission", action="store_true", help="check admission errors and continuation safety")
    parser.add_argument("--idle", action="store_true", help="check idle ping and server close during tool calls")
    try:
        run(parser.parse_args())
    except Exception as exc:
        local.emit("guard", passed=False, error=str(exc) if isinstance(exc, GuardFailure)
                   else type(exc).__name__)
        raise SystemExit(1) from None
