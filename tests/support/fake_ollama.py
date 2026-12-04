"""In-process fake Ollama HTTP server for tests.

Implements the endpoints dgxq uses:
  GET  /api/version
  GET  /api/tags      -> available models with sizes
  GET  /api/ps        -> resident models
  POST /api/generate  -> keep_alive 0 unloads (verified by /api/ps), anything else loads.
                         A request with no prompt is a warm-up/unload with no generation.
  POST /api/show      -> model details with size
  POST /api/pull      -> streams progress as JSON lines, then success, and the model becomes installed.
                         `pullable` maps names to sizes; `pull_error` fails every pull with that message.

Failure switches on the object: down (503 for everything), refuse_unload (ignore keep_alive 0),
load_delay (seconds before a load completes).
"""

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class FakeOllama:
    def __init__(self, available=None):
        self.available = dict(available or {"qwen3.5:122b": 80 * 2**30, "small:1b": 2**30})
        self.resident = {}
        self.digests = {}  # model name -> digest, to simulate a model changing under the same name
        self.down = False
        self.refuse_unload = False
        self.load_delay = 0.0
        self.pullable = {}
        self.pull_error = None
        self.requests = []
        self.lock = threading.Lock()
        fake = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt, *args):
                pass

            def _send(self, code, payload):
                body = json.dumps(payload).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _pull(self, model):
                if fake.pull_error:
                    return self._send(200, {"error": fake.pull_error})
                if model not in fake.pullable and model not in fake.available:
                    return self._send(200, {"error": f"pull model manifest: file does not exist: {model}"})
                size = fake.pullable.get(model, fake.available.get(model))
                self.send_response(200)
                self.send_header("Content-Type", "application/x-ndjson")
                self.send_header("Connection", "close")
                self.end_headers()
                self.close_connection = True
                lines = [{"status": "pulling manifest"}]
                for step in range(0, 101, 10):
                    lines.append({"status": "pulling layer", "digest": "sha256:aaaa", "total": size,
                                  "completed": size * step // 100})
                fake.available[model] = size
                lines += [{"status": "verifying sha256 digest"}, {"status": "success"}]
                for line in lines:
                    self.wfile.write(json.dumps(line).encode() + b"\n")
                    self.wfile.flush()

            def do_GET(self):
                if fake.down:
                    return self._send(503, {"error": "down"})
                if self.path == "/api/version":
                    return self._send(200, {"version": "0.0-fake"})
                if self.path == "/api/tags":
                    return self._send(200, {"models": [
                        {"name": n, "size": s, "digest": fake.digests.get(n, "sha256:" + n.encode().hex().ljust(64, "0")),
                         "details": {"family": "fake", "parameter_size": "1B", "quantization_level": "Q4_K_M"}}
                        for n, s in fake.available.items()]})
                if self.path == "/api/ps":
                    with fake.lock:
                        return self._send(200, {"models": [
                            {"name": n, "model": n, "size": s} for n, s in fake.resident.items()]})
                return self._send(404, {"error": "not found"})

            def do_POST(self):
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length) or b"{}")
                fake.requests.append((self.path, body))
                if fake.down:
                    return self._send(503, {"error": "down"})
                model = body.get("model", "")
                if self.path == "/api/pull":
                    return self._pull(model)
                if self.path == "/api/show":
                    if model not in fake.available:
                        return self._send(404, {"error": "model not found"})
                    return self._send(200, {"details": {"parameter_size": "fake"},
                                            "size": fake.available[model]})
                if self.path == "/api/generate":
                    keep_alive = body.get("keep_alive", "5m")
                    if str(keep_alive) == "0":
                        # Like Ollama: unloading works for any resident model, installed or not.
                        if not fake.refuse_unload:
                            with fake.lock:
                                fake.resident.pop(model, None)
                        return self._send(200, {"done": True, "unloaded": not fake.refuse_unload})
                    if model not in fake.available:
                        return self._send(404, {"error": "model not found"})
                    if fake.load_delay:
                        time.sleep(fake.load_delay)
                    with fake.lock:
                        fake.resident[model] = fake.available[model]
                    return self._send(200, {"done": True, "response": "", "model": model})
                return self._send(404, {"error": "not found"})

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def start(self):
        self.thread.start()
        return self

    def stop(self):
        self.server.shutdown()
        self.server.server_close()
