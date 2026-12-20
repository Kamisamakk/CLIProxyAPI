"""Deterministic offline checks for the Rust bridge's mock-only build.

python -B bench/guard_local.py --rust-mock path/to/workbuddy-rs-020.exe
Add --expiry to wait out the actual 55-second standby lifetime or --reaper
to check the 15-second idle sweep after a duplicate tool request.
Add --dial for a controlled delayed-upgrade comparison with preconnect on and off.
Add --routing for model-specific upgrades and private tool-turn state checks.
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
            if self.mode == "routing":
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
        if args.routing:
            with fixture(binary, tmp, key, "routing") as (client, mock):
                routing(client, mock)
        if args.dial:
            dial_test(binary, tmp, key)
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
    parser.add_argument("--expiry", action="store_true", help="include a 56-second standby expiry test")
    parser.add_argument("--reaper", action="store_true", help="test a live parent across an idle sweep")
    parser.add_argument("--dial", action="store_true", help="compare delayed upgrades with and without preconnect")
    parser.add_argument("--routing", action="store_true", help="check routing headers and tool-turn isolation")
    try:
        run(parser.parse_args())
    except Exception as exc:
        local.emit("guard", passed=False, error=str(exc) if isinstance(exc, GuardFailure)
                   else type(exc).__name__)
        raise SystemExit(1) from None
