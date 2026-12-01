"""MOCK do G1 (Service Registry) para testes do G2. NÃO é o G1 real.
Implementa os 4 endpoints do resumo do G1, com lease/TTL. Formatos de corpo são suposição."""
import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

REQUIRED = ("service_id", "service_name", "zone_id", "ip_address", "port", "ttl_seconds")


class Registry:
    def __init__(self):
        self._lock = threading.Lock()
        self._items = {}  # service_id -> (registro, expira_em)

    def register(self, rec):
        with self._lock:
            self._items[rec["service_id"]] = (rec, time.monotonic() + rec["ttl_seconds"])

    def heartbeat(self, sid):
        with self._lock:
            self._purge()
            if sid not in self._items:
                return False
            rec, _ = self._items[sid]
            self._items[sid] = (rec, time.monotonic() + rec["ttl_seconds"])
            return True

    def unregister(self, sid):
        with self._lock:
            return self._items.pop(sid, None) is not None

    def discover(self, zone=None, service=None):
        with self._lock:
            self._purge()
            return [r for r, _ in self._items.values()
                    if (not zone or r["zone_id"] == zone)
                    and (not service or r["service_name"] == service)]

    def clear(self):  # simula reinício do G1 sem persistência
        with self._lock:
            self._items.clear()

    def _purge(self):
        now = time.monotonic()
        for sid in [s for s, (_, exp) in self._items.items() if exp <= now]:
            del self._items[sid]


def make_server(port=0, registry=None):
    reg = registry or Registry()

    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, code, obj):
            body = json.dumps(obj).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _body(self):
            n = int(self.headers.get("Content-Length") or 0)
            try:
                return json.loads(self.rfile.read(n)) if n else {}
            except json.JSONDecodeError:
                return None

        def do_GET(self):
            u = urlparse(self.path)
            q = {k: v[0] for k, v in parse_qs(u.query).items()}
            if u.path == "/api/v1/discover":
                self._send(200, reg.discover(q.get("zone"), q.get("service")))
            elif u.path == "/health":
                self._send(200, {"status": "UP"})
            else:
                self._send(404, {"error": "not found"})

        def do_POST(self):
            u, body = urlparse(self.path), self._body()
            if body is None:
                return self._send(400, {"error": "json inválido"})
            if u.path == "/api/v1/register":
                if any(k not in body for k in REQUIRED):
                    return self._send(400, {"error": f"campos obrigatórios: {REQUIRED}"})
                reg.register(body)
                self._send(200, {"status": "registered"})
            elif u.path == "/api/v1/heartbeat":
                ok = reg.heartbeat(body.get("service_id"))
                self._send(200 if ok else 404, {"status": "ok" if ok else "unknown service"})
            else:
                self._send(404, {"error": "not found"})

        def do_DELETE(self):
            u = urlparse(self.path)
            q = {k: v[0] for k, v in parse_qs(u.query).items()}
            sid = q.get("service_id") or (self._body() or {}).get("service_id")
            if u.path != "/api/v1/unregister":
                return self._send(404, {"error": "not found"})
            ok = reg.unregister(sid)
            self._send(200 if ok else 404, {"status": "removed" if ok else "unknown service"})

    srv = ThreadingHTTPServer(("0.0.0.0", port), H)
    srv.registry = reg
    return srv


if __name__ == "__main__":
    port = int(os.getenv("PORT", "8500"))
    print(f"MOCK G1 em :{port}", flush=True)
    make_server(port).serve_forever()