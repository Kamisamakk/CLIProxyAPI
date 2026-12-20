"""End-to-end checks for an ordinary release build, without Codex or a real account.

python -B bench/providers_local.py --rust-bin path/to/workbuddy-rs

Uses the Python dependencies of stress_local.py. All listeners are on IPv4
loopback. The child sees only an empty home and synthetic config, state and
credentials. No tool is executed. Only aggregate results are printed.
The second suite reopens a fresh temporary state directory across a restart
and waits for a real five-second Retry-After window to expire.
The third uses a temporary operator marker to test graceful draining.
"""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import contextlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import secrets
import tempfile
import threading
import time

import stress_local as local


class Failure(Exception):
    pass


def check(ok, code):
    if not ok:
        raise Failure(code)


ALPHA = "alpha/demo"
BETA = "beta/demo"
UPSTREAM = "upstream-demo"
TOOLS = [{"type": "function", "function": {
    "name": name, "parameters": {"type": "object", "properties": {"n": {"type": "integer"}}}}}
         for name in ("lookup", "inspect")]
USAGE = {"prompt_tokens": 9, "completion_tokens": 3, "total_tokens": 12}
PRIVATE = "fixture-secret-error-never-forward"


def call(index, name, arguments):
    return {"index": index, "type": "function", "id": f"call_{index}",
            "function": {"name": name, "arguments": arguments}}


def request(model, tag, stream=False, **options):
    body = dict(model=model, messages=[{"role": "user", "content": tag}],
                service_tier="default", stream=stream)
    if stream:
        body["stream_options"] = {"include_usage": True}
    body.update(options)
    return body


class Upstream(BaseHTTPRequestHandler):
    """Chat Completions peer with an independent key and request counter."""
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def handle(self):
        # Closing the temporary bridge resets pooled idle sockets on Windows.
        with contextlib.suppress(ConnectionResetError, BrokenPipeError):
            super().handle()

    def respond(self, payload, status=200, sse=False, pause=False, retry_after=None):
        raw = payload if sse else json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "text/event-stream" if sse else "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("X-Private-Upstream", PRIVATE)
        if retry_after is not None:
            self.send_header("Retry-After", str(retry_after))
        self.end_headers()
        if pause:
            # Occupy a permit after the response headers and first text delta.
            first, second, raw = raw.split(b"\r\n\r\n", 2)
            self.wfile.write(first + b"\r\n\r\n" + second + b"\r\n\r\n")
            self.server.entered.set()
            check(self.server.resume.wait(7), "slow_request_blocked_other_lanes")
        self.wfile.write(raw)

    def do_POST(self):
        peer = self.server
        with peer.lock:
            peer.attempts += 1
        try:
            check(peer.name != "trap", "environment_proxy_used")
            check(self.path == "/v1/chat/completions", "wrong_path")
            check(self.headers.get_all("Authorization") == ["Bearer " + peer.key], "wrong_auth")
            names = {k.lower().replace("_", "-") for k in self.headers}
            check(not names.intersection({
                "cookie", "proxy-authorization", "x-conversation-id", "x-request-id",
                "x-conversation-message-id",
                "x-agent-id", "idempotency-key", "session-id", "conversation-id",
                "chatgpt-account-id", "x-codex-turn-state", "x-codex-routing-hint",
            }), "forwarded_private_header")
            raw = self.rfile.read(int(self.headers["Content-Length"]))
            check(PRIVATE not in str(self.headers) and PRIVATE.encode() not in raw, "private_data")
            body = json.loads(raw)
            check(body["model"] == UPSTREAM, "model_not_mapped")
            check(not {"service_tier", "previous_response_id", "client_metadata",
                       "prompt_cache_key"}.intersection(body), "codex_option_leak")
            check(not body.get("stream") or peer.name == "alpha", "stream_capability")
            check(body.get("stream") or "stream_options" not in body, "stream_options_leaked")
            self.reply(body)
        except Exception as exc:
            peer.error = str(exc) if isinstance(exc, Failure) else "fixture_" + type(exc).__name__
            self.close_connection = True

    do_CONNECT = do_GET = do_POST

    def reply(self, body):
        peer = self.server
        messages = body["messages"]
        tag = messages[-1]["content"]
        if messages[-1]["role"] == "tool":
            tag = "results"
            check(len(messages) == 4 and messages[0]["content"] == "tools"
                  and messages[1]["role"] == "assistant", "lost_tool_history")
            check_calls(messages[1]["tool_calls"])
            check({m["tool_call_id"]: m["content"] for m in messages[2:]} ==
                  {"call_1": "res1", "call_0": "res0"}, "tool_result_mismatch")
        else:
            check(len(messages) == 1, "unexpected_history")
        if tag in ("401", "429"):
            self.respond({"error": {"message": PRIVATE, "code": tag}}, int(tag))
            return
        if tag == "cooldown":
            self.respond({"error": {"message": PRIVATE}}, 429, retry_after=5)
            return
        if tag == "redirect":
            self.send_response(307)
            self.send_header("Location", peer.redirect)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if tag.startswith("concurrent"):
            peer.barrier.wait(4)
        streaming = body.get("stream", False)
        if tag == "tools":
            check(streaming and body.get("parallel_tool_calls") is True and
                  body.get("reasoning_effort") == "high", "lost_options")
            check([t["function"]["name"] for t in body["tools"]] ==
                  ["lookup", "inspect"], "unexpected_wrapper")
        answer = f"{peer.name}/{tag}"
        base = dict(id="chatcmpl-local", created=1700000000, model=UPSTREAM)
        if tag == "paid_tier":
            base["service_tier"] = "priority"
        if not streaming:
            check(tag not in ("broken", "bad_tool", "no_done"), "wanted_stream")
            choice = dict(index=0, message=dict(role="assistant", content=answer), finish_reason="stop")
            self.respond(dict(base, object="chat.completion", choices=[choice], usage=USAGE))
            return

        frames = []

        def send(delta, finish=None):
            choice = dict(index=0, delta=delta, finish_reason=finish)
            frames.append(dict(base, object="chat.completion.chunk", choices=[choice]))

        send({"role": "assistant"})
        if tag in ("tools", "bad_tool", "no_done"):
            # Interleave announcements and completions. The invalid batch
            # starts with a valid call which must never reach WorkBuddy.
            second = "forbidden" if tag == "bad_tool" else "inspect"
            order = [(1, second), (0, "lookup")]
            if tag == "bad_tool":
                order.reverse()
            for i, name in order:
                send({"tool_calls": [call(i, name, '{"n":')]})
            for i in (0, 1):
                send({"tool_calls": [{"index": i, "function": {"arguments": str(i) + "}"}}]})
            send({}, "tool_calls")
        else:
            send({"content": answer[:4]})
            if tag != "broken":
                send({"content": answer[4:]})
                send({}, "stop")
        if tag != "broken":
            frames.append(dict(base, object="chat.completion.chunk", choices=[], usage=USAGE))
        payload = b"".join(b"data: " + json.dumps(f).encode() + b"\r\n\r\n" for f in frames)
        if tag not in ("broken", "no_done"):
            payload += b"data: [DONE]\n\n"
        self.respond(payload, sse=True, pause=tag == "slow")


@contextlib.contextmanager
def server(name):
    with ThreadingHTTPServer((local.HOST, 0), Upstream) as peer:
        peer.name = name
        peer.key = secrets.token_hex(24)
        peer.attempts = 0
        peer.lock = threading.Lock()
        peer.error = None
        peer.barrier = threading.Barrier(2)
        peer.entered, peer.resume = threading.Event(), threading.Event()
        thread = threading.Thread(target=peer.serve_forever, args=(0.05,), daemon=True)
        thread.start()
        try:
            yield peer
        finally:
            peer.shutdown()
            thread.join()


def provider(peer):
    demo = dict(id="demo", model=UPSTREAM, tools=True, parallel=True, images=False,
                reasoning=True, stream=peer.name == "alpha")
    models = [demo]
    if peer.name == "beta":
        models += [dict(demo, id="basic", tools=False, parallel=False, reasoning=False),
                   dict(demo, id="serial", parallel=False)]
    return dict(id=peer.name, base_url=f"http://{local.HOST}:{peer.server_port}/v1",
                api_key_env=f"TEST_{peer.name.upper()}_KEY", models=models)


class Client:
    def __init__(self, proc, port, key, peers):
        self.proc, self.port, self.key, self.peers = proc, port, key, peers

    def counts(self):
        for peer in self.peers:
            check(not peer.error, peer.error)
        return Counter({p.name: p.attempts for p in self.peers})

    def exchange(self, body=None, *, lane="one", idem=None, message=None, valid=True, stats=False):
        check(self.proc.poll() is None, "bridge_exited")
        headers = {"Authorization": "Bearer " + (self.key if valid else "invalid"),
                   "Cookie": PRIVATE, "Proxy-Authorization": PRIVATE,
                   "X-Codex-Turn-State": PRIVATE, "Content-Type": "application/json"}
        if lane is not None:
            headers.update({"X-Conversation-Id": lane, "X-Request-Id": secrets.token_hex(12),
                            "X-Agent-Id": "guard"})
        if idem:
            headers["Idempotency-Key"] = idem
        if message:
            headers["X-Conversation-Message-Id"] = message
        with contextlib.closing(http.client.HTTPConnection(local.HOST, self.port, timeout=9)) as conn:
            if body is None:
                conn.request("GET", "/v1/bridge/stats" if stats else "/v1/models", headers=headers)
            else:
                conn.request("POST", "/v1/chat/completions", json.dumps(body).encode(), headers)
            with conn.getresponse() as response:
                raw = response.read()
                self.counts()
                wire = str(response.headers).encode() + raw
                check(not any(s.encode() in wire for s in
                              [PRIVATE, self.key, UPSTREAM, *(p.key for p in self.peers)]),
                      "downstream_private_data")
                is_sse = response.headers.get_content_type() == "text/event-stream"
                if not is_sse:
                    return response.status, [json.loads(raw)], 0
                frames = [line[5:].strip() for line in raw.splitlines() if line.startswith(b"data:")]
                done = frames.count(b"[DONE]")
                check(not done or frames[-1] == b"[DONE]", "after_done")
                return response.status, [json.loads(v) for v in frames if v != b"[DONE]"], done

    def success(self, body, expected=None, **kwargs):
        status, frames, done = self.exchange(body, **kwargs)
        check(status == 200 and frames and done == int(body["stream"]), "bad_success_envelope")
        check(all(f.get("model") == body["model"] and "error" not in f for f in frames),
              "model_alias_missing")
        check(any(f.get("usage", {}).get("total_tokens") == 12 for f in frames if f.get("usage")),
              "usage_missing")
        choices = [c for f in frames for c in f["choices"]]
        reasons = [c["finish_reason"] for c in choices if c.get("finish_reason")]
        parts = [c["delta" if body["stream"] else "message"] for c in choices]
        tools = [p["tool_calls"] for p in parts if p.get("tool_calls")]
        if expected is None:
            check(reasons == ["tool_calls"] and len(tools) == 1, "non_atomic_tools")
            check_calls(tools[0])
            return [{k: v for k, v in c.items() if k != "index"} for c in tools[0]]
        check(reasons == ["stop"] and not tools, "bad_finish")
        check("".join(p.get("content") or "" for p in parts) == expected, "wrong_reply")

    def reject(self, body, status, code=None, **kwargs):
        before = self.counts()
        actual, frames, done = self.exchange(body, **kwargs)
        check(actual == status and not done and frames[0].get("error"),
              f"expected_local_{status}_got_{actual}")
        if code is not None:
            check(frames[0]["error"].get("code") == code, "wrong_rejection_reason")
        check(self.counts() == before, "unexpected_submission")

    def activity(self, draining, pending, completed):
        status, frames, done = self.exchange(stats=True, lane=None)
        check(status == 200 and not done, "stats_unavailable")
        stats = frames[0]
        activity = stats["activity"]
        check(activity["drain_configured"] is True and activity["draining"] is draining,
              "wrong_drain_state")
        check(activity["active_requests"] == 0 and activity["pending_tool_batches"] == pending,
              "wrong_activity_counts")
        check(stats["completed_tool_returns"] == completed and
              stats["providers"].get("alpha", {}).get("completed_tool_returns", 0) == completed,
              "wrong_provider_stats")


def check_calls(calls):
    check(len(calls) == 2, "wrong_call_count")
    for i, c in enumerate(calls):
        check(c.get("index", i) == i and c["type"] == "function" and c["id"] == f"call_{i}"
              and c["function"]["name"] == ("lookup", "inspect")[i]
              and json.loads(c["function"]["arguments"]) == {"n": i}, "wrong_tool")


def open_tools(client):
    body = request(ALPHA, "tools", True, tools=TOOLS, parallel_tool_calls=True,
                   reasoning_effort="high")
    key = secrets.token_hex(14)
    calls = client.success(body, idem=key, message="message-a")
    follow = request(ALPHA, "tools", tools=TOOLS)
    follow["messages"] += [{"role": "assistant", "content": None, "tool_calls": calls,
                            "reasoning_content": PRIVATE},
                           {"role": "tool", "tool_call_id": "call_1", "content": "res1"},
                           {"role": "tool", "tool_call_id": "call_0", "content": "res0"}]
    return body, key, follow


def suites(client):
    client.reject(None, 401, valid=False)
    client.reject(request(ALPHA, "auth"), 401, valid=False)
    status, frames, done = client.exchange()
    catalog = frames[0]["data"]
    models = [m["id"] for m in catalog]
    check(all(m["owned_by"] == m["id"].split("/")[0] for m in catalog), "wrong_model_owner")
    check(status == 200 and not done and sorted(models) ==
          sorted([ALPHA, BETA, "beta/basic", "beta/serial"]), "catalog")
    check(not sum(client.counts().values()), "startup_submission")
    local.emit("catalog", passed=True, providers=2, models=len(models), codex=False)

    client.reject(request("demo", "unknown"), 400)
    client.reject(request("trap/demo", "unavailable"), 400)
    client.reject(request(ALPHA, "tier", service_tier="priority"), 400)
    client.reject(request("beta/basic", "tools", tools=TOOLS), 422)
    client.reject(request("beta/basic", "reasoning", reasoning_effort="high"), 422)
    client.reject(request("beta/serial", "parallel", tools=TOOLS, parallel_tool_calls=True), 422)
    image = [{"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}}]
    client.reject(request(ALPHA, image), 422)
    local.emit("policy", passed=True, upstream_requests=0)

    body, key, follow = open_tools(client)
    client.reject(dict(follow, model=BETA), 409)
    client.success(follow, "alpha/results")
    client.reject(dict(body, model=BETA), 409, idem=key, message="message-b")
    client.success(request(BETA, "json"), "beta/json")
    client.success(request(BETA, "bridge", True), "beta/bridge")
    client.success(request(ALPHA, "switch", True), "alpha/switch")
    check(client.counts() == Counter(alpha=3, beta=2), "routing_or_replay")
    local.emit("delivery", passed=True, calls=2, cross_provider_duplicates=0)

    with ThreadPoolExecutor(max_workers=2) as pool:
        tasks = [pool.submit(client.success, request(ALPHA, name, True), "alpha/" + name,
                             lane=name) for name in ("concurrent_a", "concurrent_b")]
        for task in tasks:
            task.result()
    check(client.counts() == Counter(alpha=5, beta=2), "concurrent_attempts")
    local.emit("concurrency", passed=True, lanes=2)

    faults = (("401", 502), ("redirect", 502), ("broken", None), ("bad_tool", None),
              ("no_done", None), ("paid_tier", None), ("429", 429))
    for tag, expected in faults:
        before = client.counts()
        args = {"tools": TOOLS, "parallel_tool_calls": True} if tag in ("bad_tool", "no_done") else {}
        actual, frames, done = client.exchange(request(ALPHA, tag, True, **args), lane=tag)
        check(client.counts() - before == Counter(alpha=1), "automatic_retry")
        if expected:
            check(actual == expected, "upstream_status")
        check(not done and any(f.get("error") for f in frames), "missing_stream_error")
        check(not any(c.get("finish_reason") or c.get("delta", {}).get("tool_calls")
                      for f in frames for c in f.get("choices", [])), "unsafe_partial_delivery")
    local.emit("faults", passed=True, attempts=len(faults), retries=0)


@contextlib.contextmanager
def fixture(binary, limited=False, marker=None):
    with tempfile.TemporaryDirectory(prefix="wb-providers-") as root, \
            server("alpha") as alpha, server("beta") as beta, server("trap") as trap:
        tmp = Path(root)
        home = tmp / "home"
        home.mkdir()
        key = secrets.token_hex(24)
        config, providers = tmp / "config.yaml", tmp / "providers.yaml"
        config.write_text(json.dumps({"api-keys": [key], "proxy-url": "direct",
                                      "auth-dir": str(home)}), encoding="utf-8")
        # TEST_TRAP_KEY is deliberately absent. Its models must stay unavailable.
        entry = provider(alpha)
        if limited:
            entry["concurrency"] = 1
        providers.write_text(json.dumps({"codex": False, "providers": [
            entry, provider(beta), provider(trap)]}), encoding="utf-8")
        env = local.environment(home)
        trap_url = f"http://{local.HOST}:{trap.server_port}"
        alpha.redirect = trap_url + "/v1/chat/completions"
        env.update(WB_RS_STATE=str(tmp / "state"),
                   WB_RS_CONFIG=str(config), WB_RS_PROVIDERS=str(providers),
                   TEST_ALPHA_KEY=alpha.key, TEST_BETA_KEY=beta.key,
                   HTTP_PROXY=trap_url, HTTPS_PROXY=trap_url, NO_PROXY="", no_proxy="")
        if marker is not None:
            env["WB_RS_DRAIN_FILE"] = str(marker)

        @contextlib.contextmanager
        def start():
            port = local.free_port()
            proc = local.child([str(binary)], tmp, dict(env, WB_RS_PORT=str(port)))
            try:
                local.ready(proc, port)
                yield Client(proc, port, key, (alpha, beta, trap))
            finally:
                local.close_child(proc)

        yield start, alpha


def recovery(client, alpha, body, key, follow):
    client.reject(dict(follow, model=BETA), 409, "tool_route_conflict")
    appended = [*follow["messages"], {"role": "user", "content": "continue"}]
    client.reject(dict(follow, model=BETA, messages=appended), 409, "tool_route_conflict")
    client.reject(body, 409, "tool_already_released", idem=key, message="message-a")
    client.success(follow, "alpha/results")
    check(client.counts() == Counter(alpha=2), "restart_replay")
    local.emit("restart", passed=True, blocked=3, resumed=1)

    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(client.success, request(ALPHA, "slow", True), "alpha/slow", lane="slow")
        try:
            check(alpha.entered.wait(4), "slow_request_missing")
            client.reject(request(ALPHA, "overflow"), 429, "busy", lane="overflow")
            client.success(request(BETA, "free"), "beta/free", lane="free")
            check(not pending.done(), "premature_permit_release")
        finally:
            alpha.resume.set()
        pending.result()
    check(client.counts() == Counter(alpha=3, beta=1), "concurrency_limit")
    local.emit("provider_capacity", passed=True, limit=1, other_provider_available=True)

    status, frames, done = client.exchange(request(ALPHA, "cooldown"), lane="limited")
    received = time.monotonic()
    check(status == 429 and frames[0].get("error") and not done, "upstream_throttle")
    check(client.counts() == Counter(alpha=4, beta=1), "unexpected_throttle_retry")
    client.reject(request(ALPHA, "blocked"), 429, lane="blocked")
    client.success(request(BETA, "available"), "beta/available", lane="other")
    # Reject during the advertised interval, then recover without restarting.
    time.sleep(max(0, received + 3.5 - time.monotonic()))
    client.reject(request(ALPHA, "still_blocked"), 429, lane="blocked")
    time.sleep(max(0, received + 5.25 - time.monotonic()))
    client.success(request(ALPHA, "recovered"), "alpha/recovered", lane="blocked")
    local.emit("provider_cooldown", passed=True, retry_after_seconds=5, recovered=True)


def drain(binary):
    with tempfile.TemporaryDirectory(prefix="wb-drain-") as operator:
        marker = Path(operator).resolve() / "draining"
        with fixture(binary, marker=marker) as (start, _):
            with start() as client:
                client.reject(None, 401, stats=True, valid=False)
                client.activity(draining=False, pending=0, completed=0)
                client.reject(request(ALPHA, "tools", tools=TOOLS), 400,
                              "tool_identity_required", lane=None)
                _, _, follow = open_tools(client)
                marker.touch(exist_ok=False)
                try:
                    client.activity(draining=True, pending=1, completed=0)
                    client.reject(request(BETA, "new"), 503, "draining", lane="new")
                    client.reject(follow, 503, "draining", lane="unrelated")
                    client.success(follow, "alpha/results")
                    client.activity(draining=True, pending=0, completed=1)
                    # Historical tool bindings are not an active handoff.
                    client.reject(follow, 503, "draining")
                    client.reject(request(ALPHA, "new"), 503, "draining")
                finally:
                    marker.unlink()
                client.success(request(BETA, "resumed"), "beta/resumed", lane="new")
                client.activity(draining=False, pending=0, completed=1)
            check(client.counts() == Counter(alpha=2, beta=1), "unexpected_drain_submission")
    local.emit("provider_drain", passed=True, loopback=True, submissions=3, paid_requests=0,
               anonymous_rejected=True, pending_after=0, completed_tool_returns=1, resumed=True)


def run(binary):
    binary = binary.resolve(strict=True)
    with fixture(binary) as (start, _):
        with start() as client:
            suites(client)
        check(client.counts() == Counter(alpha=12, beta=2), "unexpected_late_request")
        local.emit("providers", passed=True, loopback=True, submissions=14, paid_requests=0)
    with fixture(binary, limited=True) as (start, alpha):
        with start() as first:
            body, key, follow = open_tools(first)
        with start() as second:
            recovery(second, alpha, body, key, follow)
        check(second.counts() == Counter(alpha=5, beta=2), "unexpected_recovery_request")
        local.emit("provider_recovery", passed=True, loopback=True, submissions=7, paid_requests=0)
    drain(binary)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rust-bin", type=Path, required=True)
    try:
        run(parser.parse_args().rust_bin)
    except Exception as exc:
        local.emit("providers", passed=False, error=str(exc) if isinstance(
            exc, (Failure, local.FixtureUnavailable)) else type(exc).__name__)
        raise SystemExit(1) from None
