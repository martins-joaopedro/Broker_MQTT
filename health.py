"""Servidor HTTP mínimo (só biblioteca padrão) com /health e /metrics.
Usado pelo healthcheck do Docker (T) e pelo dashboard do G8."""
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def start_health_server(port, estado_fn):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):  # silencia o log de acesso
            pass

        def _enviar(self, codigo, obj):
            corpo = json.dumps(obj).encode()
            self.send_response(codigo)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(corpo)))
            self.end_headers()
            self.wfile.write(corpo)

        def do_GET(self):
            estado = estado_fn()
            if self.path == "/health":
                ok = estado["mqtt_conectado"]
                self._enviar(200 if ok else 503,
                             {"status": "UP" if ok else "DEGRADED", "mqtt_conectado": ok})
            elif self.path == "/metrics":
                self._enviar(200, estado)
            else:
                self._enviar(404, {"erro": "nao encontrado"})

    servidor = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    threading.Thread(target=servidor.serve_forever, name="health", daemon=True).start()
    return servidor