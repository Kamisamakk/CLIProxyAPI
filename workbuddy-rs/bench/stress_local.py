"""Loopback-only WorkBuddy stress probe. Requires Python 3.10+ and websockets >= 14.

Example from repository root:
  python -B workbuddy-rs/bench/stress_local.py --rust-mock path/to/test-only/workbuddy-rs.exe
  Add --payload-kib 1024 for 1 MiB of first-turn user text, including its marker.

Go uses a temporary go test overlay exposing the production WebSocket executor
through a synthetic HTTP handler. It does not test the production auth router.
The Rust executable must be compiled with --features mock. Codex gets an empty
temporary home and an unauthenticated local provider. No production service,
credential or persistent model session is used. Output is anonymous JSONL.
"""

import argparse
from collections import Counter
import concurrent.futures
import contextlib
import http.client
import json
import logging
import os
from pathlib import Path
import queue
import re
import secrets
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import uuid

from websockets.sync.server import serve
from websockets.exceptions import ConnectionClosed

ROOT = Path(__file__).resolve().parents[2]
MODEL = "gpt-6.3-astra"
HOST = "127.0.0.1"
clock = time.perf_counter


def emit(event, **fields):
    print(json.dumps(dict(event=event, **fields), separators=(",", ":")), flush=True)


def environment(tmp):
    # Do not propagate caller credentials, provider URLs, proxy or debug settings.
    env = {k: os.environ[k] for k in ("PATH", "SYSTEMROOT", "WINDIR", "COMSPEC", "PATHEXT",
                                      "SystemDrive", "NUMBER_OF_PROCESSORS") if k in os.environ}
    for name in ("HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA", "XDG_CONFIG_HOME",
                 "XDG_CACHE_HOME", "TEMP", "TMP", "TMPDIR"):
        env[name] = str(tmp)
    env.update(NO_PROXY="*", no_proxy="*", CODEX_HOME=str(tmp / "codex-home"))
    return env


def free_port():
    while True:
        with socket.socket() as s:
            s.bind((HOST, 0))
            port = s.getsockname()[1]
        if port not in (8317, 8318):
            return port


def classify(actual, expected):
    if actual == expected:
        return "ok"
    if not actual:
        return "missing_text"
    if actual == expected[:6] + expected:
        return "duplicate_delta"
    return "cross_talk" if MARKER.fullmatch(actual) else "wrong_text"


# This test-only shim uses the same route injection as codex_workbuddy_batch_ws_test.go.
# The executor has no production account, control panel, callbacks or discovery.
GO_TEST = r'''
package executor
import (
    "context"
    "io"
    "net"
    "net/http"
    "os"
    "testing"
    "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
    _ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator"
    auth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
    core "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
    sdk "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)
func TestLoopbackOnlyStress(t *testing.T) {
    port := os.Getenv("BENCH_PORT")
    key := os.Getenv("BENCH_KEY")
    upstream := os.Getenv("BENCH_MOCK_PORT")
    if key == "" || port == "" || upstream == "" { t.Fatal("missing fixture") }
    listener, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1",port))
    if err != nil { t.Fatal("listener") }
    e := NewCodexAutoExecutor(&config.Config{})
    e.wsExec.store = &codexWebsocketSessionStore{}
    defer e.wsExec.closeAllExecutionSessions("done")
    a := &auth.Auth{ID:"loopback",Provider:"codex",ProxyURL:"direct",Attributes:map[string]string{
        "api_key":key,"base_url":"http://"+net.JoinHostPort("127.0.0.1",upstream)}}
    srv := &http.Server{Handler:http.HandlerFunc(func(w http.ResponseWriter,r *http.Request) {
        if r.Method != "POST" || r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer "+key {
            http.Error(w,"denied",403); return
        }
        raw, err := io.ReadAll(http.MaxBytesReader(w,r.Body,16<<20))
        if err!=nil { http.Error(w,"read",400); return }
        ctx := context.WithValue(r.Context(),workBuddyRouteKey{},"loopback:"+r.Header.Get("X-Conversation-Id"))
        req := core.Request{Model:"gpt-6.3-astra",Payload:raw}
        opts := core.Options{Stream:true,SourceFormat:sdk.FormatOpenAI,OriginalRequest:raw,Headers:r.Header,
            Metadata:map[string]any{core.RequestPathMetadataKey:"/v1/chat/completions"}}
        stream,err := e.wsExec.ExecuteStream(ctx,a,req,opts)
        if err!=nil || stream==nil { http.Error(w,"rejected",502); return }
        w.Header().Set("Content-Type","text/event-stream")
        for chunk := range stream.Chunks {
            if chunk.Err!=nil { _,_=io.WriteString(w,"data: {\"error\":true}\n\n");return }
            if len(chunk.Payload)==0 { continue }
            if _,err=io.WriteString(w,"data: "+string(chunk.Payload)+"\n\n");err!=nil { return }
            w.(http.Flusher).Flush()
        }
        _,_=io.WriteString(w,"data: [DONE]\n\n")
    })}
    go func(){ _,_=io.Copy(io.Discard,os.Stdin); _=srv.Close() }()
    if err := srv.Serve(listener);err!=nil && err!=http.ErrServerClosed { t.Fatal("serve") }
}
'''


def build_go(tmp, go, modcache=None):
    source = tmp / "synthetic_test.go"
    source.write_text(GO_TEST, encoding="utf-8")
    virtual = ROOT / "internal/runtime/executor/loopback_only_stress_test.go"
    overlay = tmp / "overlay.json"
    overlay.write_text(json.dumps({"Replace": {str(virtual): str(source)}}), encoding="utf-8")
    env = environment(tmp)
    env.update(GOCACHE=str(tmp / "cache"), GOPATH=str(tmp / "gopath"), GOENV="off", GOWORK="off",
               GOPROXY="off", GOTOOLCHAIN="local", CGO_ENABLED="0", GOTELEMETRY="off")
    if modcache:
        env["GOMODCACHE"] = str(Path(modcache).resolve())
    output = tmp / ("stress-go.exe" if os.name == "nt" else "stress-go")
    result = subprocess.run([go, "test", "-overlay", str(overlay), "-mod=readonly", "-vet=off",
                             "-c", "-o", str(output), "./internal/runtime/executor"],
                            cwd=ROOT, env=env, capture_output=True, timeout=420)
    if result.returncode:
        reason = "offline_modules_missing" if b"module lookup disabled" in result.stderr else "go_build_failed"
        raise FixtureUnavailable(reason)
    return output


class FixtureUnavailable(Exception):
    pass


SYSTEM = "Echo only the synthetic marker from the latest user question. Never use tools."
MARKER = re.compile(r"^SYNTH_([a-z]+)_(\d+)_(\d+)_(\w+)$")
FAULTS = ("disconnect", "reorder", "duplicate", "cancel", "late")


def synthetic_payload(kib):
    # Eight 128-byte ASCII lines per KiB, including their newline terminators.
    # Identical for all three clients and independent of the session markers.
    return "".join(
        (f"Synthetic observation {i:06d} | sensor {i % 127:03d} | reading {(i * 9973) % 1000000:06d}"
         f" | batch {i // 64:04d} | inert sample used only for local streaming tests").ljust(127, " ") + "\n"
        for i in range(kib * 8))


def user_text(payload, marker):
    # Budget the final echo marker inside the requested text size. The native
    # turn/start cap applies to the entire user message, including separators.
    if not payload:
        return marker
    return payload[:-(len(marker) + 1)] + "\n" + marker


class Loopback:
    def __init__(self, payload):
        self.payload = payload
        self.lock = threading.Lock()
        self.known = {}
        self.calls = Counter()
        self.counts = Counter()
        self.faults = Counter()

    def snapshot(self):
        with self.lock:
            return self.counts.copy()

    def handle(self, ws):
        try:
            for raw in ws:
                if not self.respond(ws, json.loads(raw)):
                    return
        except (ConnectionClosed, ConnectionError, OSError):
            pass
        except Exception:
            with self.lock:
                self.counts["mock_error"] += 1

    def respond(self, ws, request):
        rid = "resp_" + uuid.uuid4().hex
        mid = "msg_" + uuid.uuid4().hex
        parent = request.get("previous_response_id")
        stub = {"id": rid, "model": MODEL, "object": "response", "created_at": int(time.time()),
                "status": "in_progress", "service_tier": "default", "output": []}
        if parent:
            stub["previous_response_id"] = parent

        def send(kind, sequence, **fields):
            ws.send(json.dumps(dict(type=kind, sequence_number=sequence, **fields), separators=(",", ":")))

        def complete(seq, items):
            obj = dict(stub, status="completed", output=items, usage={
                "input_tokens": 10, "output_tokens": 3 if items else 0, "total_tokens": 13 if items else 10})
            send("response.completed", seq, response=obj)

        if request.get("generate") is False:
            with self.lock:
                self.counts["warmups_excluded"] += 1
                self.known[rid] = None
            send("response.created", 0, response=stub)
            complete(1, [])
            return True
        markers = []
        checked_payloads = 0
        for item in request.get("input", []):
            if item.get("role") != "user":
                continue
            content = item.get("content", [])
            for part in content if isinstance(content, list) else [content]:
                text = part.get("text", "") if isinstance(part, dict) else part
                if isinstance(text, str):
                    marker = text.rsplit("\n", 1)[-1]
                    if MARKER.fullmatch(marker):
                        markers.append(marker)
                        if self.payload and text == user_text(self.payload, marker):
                            checked_payloads += 1
        if not markers:
            with self.lock:
                self.counts["invalid_input"] += 1
            ws.close()
            return False
        marker = markers[-1]
        mode, lane, turn, token = MARKER.fullmatch(marker).groups()
        lane, turn = int(lane), int(turn)
        with self.lock:
            self.counts["creates"] += 1
            if mode == "normal" and self.payload:
                if turn == 0:
                    if checked_payloads == 1:
                        self.counts["verified_initial_payloads"] += 1
                    else:
                        self.counts["invalid_payload"] += 1
                elif checked_payloads:
                    self.counts["full_payload_replays"] += checked_payloads
                elif not parent:
                    self.counts["missing_history"] += 1
            self.calls[marker] += 1
            if self.calls[marker] > 1:
                self.counts["replays"] += 1
            if parent:
                prior = self.known.get(parent)
                if parent not in self.known:
                    self.counts["unknown_parent"] += 1
                elif prior is not None:
                    self.counts["incremental"] += 1
                    if prior[0] != lane or prior[2] != token:
                        self.counts["cross_session_parent"] += 1
                    elif mode == "normal" and prior[1] != turn - 1:
                        self.counts["stale_parent"] += 1
            if any(MARKER.fullmatch(m)[4] != token for m in markers):
                self.counts["cross_session_history"] += 1
            self.known[rid] = (lane, turn, token)
            if mode in FAULTS:
                self.faults[(mode, token)] += 1
        send("response.created", 0, response=stub)
        item = {"type": "message", "id": mid, "role": "assistant", "status": "in_progress",
                "content": [], "phase": "final_answer"}
        send("response.output_item.added", 1, item=item, output_index=0)
        position = dict(item_id=mid, output_index=0, content_index=0)
        send("response.content_part.added", 2, **position, part={"type": "output_text", "text": ""})
        # Alternate completion order to exercise concurrent, unrelated turns.
        time.sleep(0.003 * (1 + ((lane + turn) % 4)))
        send("response.output_text.delta", 3, **position, delta=marker[:6])
        if mode == "disconnect":
            ws.socket.shutdown(socket.SHUT_RDWR)
            return False
        if mode == "cancel":
            time.sleep(0.22)
        if mode == "duplicate":
            send("response.output_text.delta", 3, **position, delta=marker[:6])
        send("response.output_text.delta", 2 if mode == "reorder" else 4, **position, delta=marker[6:])
        part = {"type": "output_text", "text": marker}
        send("response.output_text.done", 5, **position, text=marker)
        send("response.content_part.done", 6, **position, part=part)
        item.update(status="completed", content=[part])
        send("response.output_item.done", 7, item=item, output_index=0)
        complete(8, [item])
        if mode == "late":
            time.sleep(0.012)
            complete(8, [item])
        return True


def child(args, tmp, env, stdout=subprocess.DEVNULL):
    return subprocess.Popen(args, stdin=subprocess.PIPE, stdout=stdout, stderr=subprocess.DEVNULL,
                            env=env, cwd=tmp, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))


def close_child(proc):
    with contextlib.suppress(OSError):
        proc.stdin.close()
    try:
        proc.wait(timeout=1.2)
    except subprocess.TimeoutExpired:
        proc.terminate()
        proc.wait(timeout=5)


def ready(proc, port):
    until = clock() + 12
    while clock() < until:
        if proc.poll() is not None:
            raise FixtureUnavailable("fixture_exited")
        try:
            with socket.create_connection((HOST, port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise FixtureUnavailable("fixture_not_ready")


class Chat:
    def __init__(self, proc, port, key):
        self.proc, self.port, self.key = proc, port, key
        self.sessions = {}

    def start(self, token):
        self.sessions[token] = (str(uuid.uuid4()), [{"role": "system", "content": SYSTEM}])

    def ask(self, marker, prefix):
        mode, _, _, token = MARKER.fullmatch(marker).groups()
        conversation, messages = self.sessions[token]
        if self.proc.poll() is not None:
            return "fixture_exited"
        conn = http.client.HTTPConnection(HOST, self.port, timeout=8)
        user = {"role": "user", "content": user_text(prefix, marker)}
        body = {"model": MODEL, "stream": True, "stream_options": {"include_usage": True},
                "reasoning_effort": "max", "service_tier": "default", "messages": [*messages, user]}
        headers = {"Authorization": "Bearer " + self.key, "Content-Type": "application/json",
                   "X-Client-Product": "WorkBuddy", "X-Conversation-Id": conversation,
                   "X-Request-Id": str(uuid.uuid4()), "Accept": "text/event-stream"}
        try:
            conn.request("POST", "/v1/chat/completions", json.dumps(body).encode(), headers)
            with conn.getresponse() as response:
                if response.status != 200:
                    return "rejected" if response.status not in (401, 403, 404) else "bad_fixture"
                pieces, finishes, ends = [], [], 0
                for line in response:
                    if not line.startswith(b"data:"):
                        continue
                    data = line[5:].strip()
                    if data == b"[DONE]":
                        ends += 1
                        continue
                    if not data:
                        continue
                    obj = json.loads(data)
                    if obj.get("error"):
                        return "rejected"
                    for choice in obj.get("choices", []):
                        delta = choice.get("delta") or {}
                        if delta.get("tool_calls"):
                            return "unexpected_tool"
                        if choice.get("finish_reason"):
                            finishes.append(choice["finish_reason"])
                        if delta.get("content"):
                            pieces.append(delta["content"])
                            if mode == "cancel":
                                return "cancelled" if not finishes and not ends else "cancel_missed"
                if finishes != ["stop"] or ends != 1:
                    return "incomplete" if not finishes or not ends else "duplicate_end"
            answer = "".join(pieces)
            if answer != marker:
                return classify(answer, marker)
            messages.extend([user, {"role": "assistant", "content": answer}])
            return "ok"
        except TimeoutError:
            return "timeout"
        except (OSError, http.client.HTTPException):
            return "disconnected"
        finally:
            conn.close()


class AppServer:
    """One unauthenticated CLI process with a JSON-RPC dispatcher for all threads."""
    def __init__(self, proc, tmp):
        self.proc, self.tmp = proc, tmp
        self.lock = threading.Lock()
        self.pending, self.threads, self.sessions = {}, {}, {}
        self.final_items = {}
        self.seq = 0
        threading.Thread(target=self.read, daemon=True).start()
        self.rpc("initialize", {"clientInfo": {"name": "offline_probe", "version": "1"},
                                "capabilities": {"experimentalApi": True}})
        self.write({"method": "initialized", "params": {}})

    def write(self, obj):
        with self.lock:
            self.proc.stdin.write(json.dumps(obj).encode() + b"\n")
            self.proc.stdin.flush()

    def read(self):
        try:
            for line in self.proc.stdout:
                ev = json.loads(line)
                if "id" in ev and "method" in ev:
                    self.write({"id": ev["id"], "error": {"code": -32601, "message": "Unavailable"}})
                    continue
                if "id" in ev:
                    dest = self.pending.get(ev["id"])
                else:
                    dest = self.threads.get((ev.get("params") or {}).get("threadId"))
                if dest is not None:
                    dest.put(ev)
        except (ValueError, OSError):
            pass

    def rpc(self, method, params):
        with self.lock:
            self.seq += 1
            seq = self.seq
            self.pending[seq] = mailbox = queue.Queue()
        try:
            self.write({"id": seq, "method": method, "params": params})
            answer = mailbox.get(timeout=10)
            if "error" in answer:
                detail = answer["error"]
                message = str(detail.get("message", "")).lower()
                if (detail.get("code") == -32602 and method == "turn/start"
                        and "characters" in message and "maximum" in message and "1048576" in message):
                    raise FixtureUnavailable("native_input_limit_1048576_characters")
                raise FixtureUnavailable("rpc_rejected")
            return answer["result"]
        finally:
            self.pending.pop(seq, None)

    def start(self, token):
        result = self.rpc("thread/start", {"model": MODEL, "serviceTier": "default",
                          "approvalPolicy": "never", "sandbox": "read-only", "ephemeral": True,
                          "cwd": str(self.tmp), "environments": [], "selectedCapabilityRoots": [],
                          "baseInstructions": SYSTEM, "developerInstructions": ""})
        if result["modelProvider"] != "localmock" or result["sandbox"]["type"] != "readOnly":
            raise FixtureUnavailable("unexpected_provider")
        thread = result["thread"]["id"]
        self.threads[thread] = queue.Queue()
        self.sessions[token] = thread

    def ask(self, marker, prefix):
        mode, _, _, token = MARKER.fullmatch(marker).groups()
        thread = self.sessions[token]
        answer = self.rpc("turn/start", {"threadId": thread, "model": MODEL, "serviceTier": "default",
                          "effort": "max", "summary": "auto", "environments": [],
                          "input": [{"type": "text", "text": user_text(prefix, marker), "text_elements": []}]})
        turn = answer["turn"]["id"]
        mailbox = self.threads[thread]
        pieces, interrupted = [], False
        deadline = clock() + 10
        while True:
            ev = mailbox.get(timeout=max(0, deadline - clock()))
            p = ev["params"]
            if p.get("turnId", turn) != turn:
                continue
            if ev["method"] == "item/agentMessage/delta":
                pieces.append(p["delta"])
                if mode == "cancel" and not interrupted:
                    self.rpc("turn/interrupt", {"threadId": thread, "turnId": turn})
                    interrupted = True
            if ev["method"] == "item/completed" and p.get("item", {}).get("type") == "agentMessage":
                self.final_items[marker] = classify(p["item"].get("text"), marker)
            if ev["method"] == "turn/completed" and p["turn"]["id"] == turn:
                if interrupted:
                    return "cancelled" if p["turn"]["status"] != "completed" else "cancel_missed"
                if p["turn"]["status"] != "completed":
                    return "rejected"
                return classify("".join(pieces), marker)


def launch(name, args, tmp, upstream, stack, go_bin):
    tmp.mkdir()
    env = environment(tmp)
    if name == "native":
        Path(env["CODEX_HOME"]).mkdir()
        binary = shutil.which("codex")
        if not binary:
            raise FixtureUnavailable("missing_codex")
        url = f"http://{HOST}:{upstream}/v1"
        provider = ('{name="offline",base_url="' + url + '",wire_api="responses",'
                    'requires_openai_auth=false,supports_websockets=true,'
                    'request_max_retries=0,stream_max_retries=0}')
        cmd = [binary, "app-server", "--listen", "stdio://", "-c", 'model_provider="localmock"',
               "-c", "model_providers.localmock=" + provider, "-c", 'model="' + MODEL + '"',
               "-c", 'model_reasoning_effort="max"', "-c", 'service_tier="default"',
               "-c", 'web_search="disabled"', "-c", "project_doc_max_bytes=0",
               "-c", 'sandbox_mode="read-only"', "-c", 'approval_policy="never"']
        for feature in ("apps", "plugins", "memories", "shell_tool", "shell_snapshot"):
            cmd.extend(["--disable", feature])
        proc = child(cmd, tmp, env, subprocess.PIPE)
        stack.callback(close_child, proc)
        return AppServer(proc, tmp)
    port = free_port()
    key = secrets.token_hex(24)
    if name == "rust":
        if not args.rust_mock or not args.rust_mock.is_file():
            raise FixtureUnavailable("missing_mock_build")
        env.update(WB_RS_MOCK_WS=f"ws://{HOST}:{upstream}/v1/responses", WB_RS_KEY=key,
                   WB_RS_STATE=str(tmp / "state"), WB_RS_PORT=str(port))
        cmd = [str(args.rust_mock.resolve())]
    else:
        env.update(BENCH_KEY=key, BENCH_PORT=str(port), BENCH_MOCK_PORT=str(upstream))
        cmd = [str(go_bin), "-test.run=^TestLoopbackOnlyStress$", "-test.timeout=10m"]
    proc = child(cmd, tmp, env)
    stack.callback(close_child, proc)
    ready(proc, port)
    return Chat(proc, port, key)


def send(client, case, lane, turn, token, prefix=""):
    start = clock()
    try:
        status = client.ask(f"SYNTH_{case}_{lane}_{turn}_{token}", prefix)
    except (TimeoutError, queue.Empty):
        status = "timeout"
    except FixtureUnavailable as exc:
        status = str(exc) if str(exc).startswith("native_input_limit_") else "rpc_error"
    except Exception:
        status = "probe_error"
    return status, round(1000 * (clock() - start), 3)


def stress(clients, mocks, lanes, turns, payload):
    identities = [secrets.token_hex(10) for _ in range(lanes)]
    schedules = list(clients)
    snapshots = {}
    samples = {name: [] for name in clients}
    for name, client in clients.items():
        snapshots[name] = mocks[name].snapshot()
        for token in identities:
            client.start(token)
    with concurrent.futures.ThreadPoolExecutor(max_workers=lanes) as pool:
        for i in range(turns):
            offset = i % len(schedules)
            for name in schedules[offset:] + schedules[:offset]:
                barrier = threading.Barrier(lanes)

                def run(j):
                    barrier.wait(timeout=8)
                    if i and samples[name][(i - 1) * lanes + j][0] != "ok":
                        return "skipped_after_failure", 0.0
                    return send(clients[name], "normal", j, i, identities[j], payload if i == 0 else "")

                samples[name].extend(pool.map(run, range(lanes)))
    all_ok = True
    for name, results in samples.items():
        counts = Counter(status for status, _ in results)
        stats = mocks[name].snapshot() - snapshots[name]
        times = sorted(elapsed for status, elapsed in results if status == "ok")
        first = [ms for status, ms in results[:lanes] if status == "ok"]
        rest = [ms for status, ms in results[lanes:] if status == "ok"]
        passed = (len(times) == lanes * turns and stats["creates"] == len(results)
                  and (not payload or stats["verified_initial_payloads"] == lanes)
                  and not any(stats[k] for k in ("cross_session_history", "cross_session_parent",
                                                "unknown_parent", "stale_parent", "replays",
                                                "mock_error", "invalid_input", "missing_history", "invalid_payload")))
        emit("load", client=name, sessions=lanes, turns=turns, requests=len(results),
             status="pass" if passed else "fail", outcomes=counts,
             median_ms=round(statistics.median(times), 3) if times else None,
             first_median_ms=round(statistics.median(first), 3) if first else None,
             followup_median_ms=round(statistics.median(rest), 3) if rest else None,
             p95_ms=times[(len(times) * 95 - 1) // 100] if times else None, upstream=stats)
        all_ok &= passed
    return all_ok


def faults(name, client, mock):
    for case in FAULTS:
        token = secrets.token_hex(10)
        client.start(token)
        before = mock.snapshot()
        attempts = 3 if case == "cancel" else 1
        statuses = [send(client, case, 0, i, token)[0] for i in range(attempts)]
        # Follow up on the same local conversation after the fault.
        if case in ("late", "cancel"):
            time.sleep(0.3)
        recovery_marker = f"SYNTH_recover_0_{attempts}_{token}"
        recovery = send(client, "recover", 0, attempts, token)[0]
        stats = mock.snapshot() - before
        injected = mock.faults[case, token]
        if not injected:
            result = "not_tested"
        elif case == "cancel":
            result = "cancelled" if statuses == ["cancelled"] * attempts else "not_confirmed"
        elif case == "late":
            result = "isolated" if statuses == ["ok"] and recovery == "ok" else "interrupted"
        elif statuses[0] in ("rejected", "incomplete", "disconnected"):
            result = "rejected"
        elif statuses[0] == "ok":
            result = "accepted_exact_text"
        else:
            result = statuses[0]
        detail = {}
        if name == "native":
            detail["native_final_items"] = [
                client.final_items.get(f"SYNTH_{case}_0_{i}_{token}", "not_observed")
                for i in range(attempts)]
            detail["native_recovery_item"] = client.final_items.get(recovery_marker, "not_observed")
        if mock.calls[recovery_marker] == 0:
            # The provider fixture only implements WebSocket. A CLI falling
            # back to HTTP cannot be assessed as a recovery failure here.
            detail["recovery_client_outcome"] = recovery
            recovery = "not_tested_no_websocket_request"
        emit("fault", client=name, case=case, status=result, outcomes=statuses,
             injected=injected, recovery=recovery, upstream=stats, **detail)


def run(args):
    logging.getLogger("websockets.server").disabled = True
    clients, mocks = {}, {}
    payload = synthetic_payload(args.payload_kib)
    if len(payload) != args.payload_kib * 1024 or not payload.isascii():
        raise FixtureUnavailable("invalid_payload_size")
    emit("config", sessions=args.sessions, turns=args.turns, order="rotate_each_turn",
         payload_kib=args.payload_kib, payload_bytes_per_session=len(payload),
         loopback=True, paid_requests=0, mock_delay_ms=[3, 6, 9, 12],
         go_scope="httptest shim + production executor", rust_scope="mock-feature server",
         native_scope="app-server + unauthenticated local Responses WebSocket provider")
    with tempfile.TemporaryDirectory(prefix="loopback-stress-") as directory, contextlib.ExitStack() as stack:
        tmp = Path(directory)
        for name in args.clients:
            try:
                go_bin = None
                if name == "go":
                    if args.go_test_bin:
                        go_bin = args.go_test_bin.resolve()
                    else:
                        compiler = shutil.which(args.go)
                        if not compiler:
                            raise FixtureUnavailable("missing_go")
                        go_bin = build_go(tmp, compiler, args.modcache)
                mock = Loopback(payload)
                server = stack.enter_context(serve(mock.handle, HOST, 0, max_size=8 << 20,
                                                   close_timeout=0.5, open_timeout=3))
                threading.Thread(target=server.serve_forever, daemon=True).start()
                port = server.socket.getsockname()[1]
                client = launch(name, args, tmp / name, port, stack, go_bin)
                clients[name], mocks[name] = client, mock
                emit("ready", client=name)
            except (FixtureUnavailable, OSError, queue.Empty, subprocess.TimeoutExpired) as exc:
                emit("unavailable", client=name, status="not_tested",
                     reason=str(exc) if isinstance(exc, FixtureUnavailable) else type(exc).__name__)
        if not clients:
            return 2
        passed = stress(clients, mocks, args.sessions, args.turns, payload)
        for name, client in clients.items():
            try:
                faults(name, client, mocks[name])
            except Exception as exc:
                emit("fault", client=name, status="not_tested", reason=type(exc).__name__)
        return int(not passed or len(clients) != len(args.clients))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--clients", default="go,rust,native", help="comma-separated subset")
    parser.add_argument("--sessions", type=int, default=4)
    parser.add_argument("--turns", type=int, default=10)
    parser.add_argument("--payload-kib", type=int, default=0, help="first-turn user text size including the marker")
    parser.add_argument("--go", default="go", help="local Go compiler (no module downloads)")
    parser.add_argument("--modcache", type=Path, help="populated offline Go module cache")
    parser.add_argument("--go-test-bin", type=Path, help="already compiled loopback test fixture")
    parser.add_argument("--rust-mock", type=Path, help="Rust binary built with --features mock")
    args = parser.parse_args()
    args.clients = args.clients.split(",")
    if len(set(args.clients)) != len(args.clients) or not set(args.clients) <= {"go", "rust", "native"}:
        parser.error("choose each client at most once")
    if not 1 <= args.sessions <= 16 or not 1 <= args.turns <= 100:
        parser.error("sessions must be 1..16 and turns 1..100")
    if not 0 <= args.payload_kib <= 4096:
        parser.error("payload-kib must be 0..4096")
    try:
        return run(args)
    except Exception as exc:
        emit("error", reason=str(exc) if isinstance(exc, FixtureUnavailable) else type(exc).__name__)
        return 2


if __name__ == "__main__":
    sys.exit(main())
