"""Cliente de registro no G1 (Service Registry): registra, renova (heartbeat),
re-registra se o lease expirou e remove o registro no desligamento.

Só biblioteca padrão (o protótipo do G2 é síncrono com threads, como o paho).

Endpoints (confirmados no resumo do G1):
    POST   /api/v1/register     registra ou renova
    POST   /api/v1/heartbeat    renova o TTL
    GET    /api/v1/discover     consulta
    DELETE /api/v1/unregister   remove

SUPOSIÇÃO a confirmar com o G1 (docs/interfaces.md): formato dos corpos.
Aqui usamos os nomes de campo do ServiceRegistration do README, em snake_case.
"""
import json
import threading
import urllib.error
import urllib.parse
import urllib.request


class RegistryClient:
    def __init__(self, base_url, service_id, service_name, zone_id, ip_address, port,
                 ttl_seconds=15, attributes=None, log=print, timeout=3.0):
        self.base = base_url.rstrip("/")
        self.service_id = service_id
        self.payload = {
            "service_id": service_id,
            "service_name": service_name,
            "zone_id": zone_id,
            "ip_address": ip_address,
            "port": port,
            "ttl_seconds": ttl_seconds,
        }
        if attributes:
            self.payload["attributes"] = attributes
        self.ttl = ttl_seconds
        self.log = log
        self.timeout = timeout
        self._stop = threading.Event()
        self._thread = None
        self._registered = False
        self._lock = threading.Lock()  # protege stats/_registered (lidos por outras threads)
        self.stats = {"registers": 0, "heartbeats": 0, "reregisters": 0, "errors": 0}

    # ---------- HTTP ----------
    def _request(self, method, path, body=None, query=None):
        url = self.base + path
        if query:
            url += "?" + urllib.parse.urlencode(query)
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(url, data=data, method=method,
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return resp.status
        except urllib.error.HTTPError as e:   # 4xx/5xx: devolve o status
            return e.code

    # ---------- operações ----------
    def _register(self):
        status = self._request("POST", "/api/v1/register", self.payload)
        if not 200 <= status < 300:
            raise RuntimeError(f"register respondeu {status}")
        with self._lock:
            self.stats["registers"] += 1
            self._registered = True
        self.log(f"[G1] registrado como {self.service_id}")

    def _heartbeat(self):
        status = self._request("POST", "/api/v1/heartbeat", {"service_id": self.service_id})
        if status == 404:
            return False                       # G1 não nos conhece (lease expirou ou G1 reiniciou)
        if not 200 <= status < 300:
            raise RuntimeError(f"heartbeat respondeu {status}")
        with self._lock:
            self.stats["heartbeats"] += 1
        return True

    def _unregister(self):
        # Formato do DELETE (query ou corpo) é suposição: enviamos os dois.
        try:
            self._request("DELETE", "/api/v1/unregister",
                          {"service_id": self.service_id}, {"service_id": self.service_id})
            self.log("[G1] registro removido")
        except OSError as e:
            self.log(f"[G1] não consegui remover o registro: {e}")

    # ---------- ciclo de vida ----------
    def _run(self):
        interval = max(self.ttl / 3, 1)        # renova bem antes de vencer
        backoff = 1.0
        while not self._stop.is_set():
            wait = interval
            try:
                if not self._registered:
                    self._register()
                    backoff = 1.0
                elif not self._heartbeat():
                    with self._lock:
                        self._registered = False
                        self.stats["reregisters"] += 1
                    self.log("[G1] lease perdido; registrando de novo")
                    wait = 0
            except (OSError, RuntimeError) as e:   # G1 fora do ar: continua operando
                with self._lock:
                    self.stats["errors"] += 1
                self.log(f"[G1] indisponível ({type(e).__name__}: {e}); nova tentativa em {backoff:.0f}s")
                wait = backoff
                backoff = min(backoff * 2, 10)
            self._stop.wait(wait)

    def start(self):
        self._thread = threading.Thread(target=self._run, name="registry-client", daemon=True)
        self._thread.start()

    def stop(self):
        """Chamar no SIGTERM."""
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=self.timeout + 1)
        self._unregister()

    @property
    def registered(self):
        with self._lock:
            return self._registered