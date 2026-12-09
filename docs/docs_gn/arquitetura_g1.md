# Arquitetura — Service Registry (Grupo 1)

SmartCity-FogNet · Sistemas Distribuídos (DCC064 — UFJF) · v1.1

## 1. Topologia de Contêineres e Redes

O Service Registry utiliza **uma única imagem Docker** (`python:3.12-slim`, multi-stage) parametrizada pela variável `ROLE=gateway|catalog`:

- **1 Gateway sem estado (`registry`)**: expõe `http://registry:8500/api/v1` para todos os módulos da cidade (G2 a G8). Roteia escritas por zona, agrega leituras, aplica memória de falha (`DOWN_MEMORY`), fallback entre zonas de bairro e sorteio aleatório (`select`) de até `n` instâncias por `service_name`.
- **3 Catálogos regionais (`registry-norte`, `registry-sul`, `registry-centro`)**: cada catálogo é o **único escritor** das entradas de sua zona (`zona-centro` também é o `GLOBAL_OWNER`, guardando a zona `global`). Trocam snapshots assíncronos entre si pela rede privada `registry-net` e persistem estado atomicamente em `/data/registry.json`.

```mermaid
flowchart TB
    subgraph Clientes["Demais Módulos SmartCity-FogNet (Redes do G6)"]
        G2["G2: MQTT Broker"]
        G3["G3: Timeseries DB"]
        G4["G4: Sync & Election"]
        G5["G5: Quorum Replica"]
        G6["G6: Ingress NGINX"]
        G7["G7: CEP & Actuators"]
        G8["G8: Dashboard & Chaos Monkey"]
    end

    subgraph RegistryCluster["Cluster Grupo 1 (Service Registry)"]
        GW["registry (ROLE=gateway)<br/>Stateless · Porta 8500<br/>Roteamento + DOWN_MEMORY + select(n)"]

        subgraph InternalNet["Rede Interna (registry-net)"]
            CN["registry-norte<br/>(ROLE=catalog, ZONE=zona-norte)"]
            CS["registry-sul<br/>(ROLE=catalog, ZONE=zona-sul)"]
            CC["registry-centro<br/>(ROLE=catalog, ZONE=zona-centro + global)"]
        end

        VN[("Volume<br/>registry-norte-data")]
        VS[("Volume<br/>registry-sul-data")]
        VC[("Volume<br/>registry-centro-data")]
    end

    G2 & G3 & G4 & G5 & G6 & G7 & G8 -->|"HTTP REST /api/v1"| GW
    GW -->|"Escritas e Leituras (/api/v1/*)<br/>Réplicas (/internal/replica)"| CN & CS & CC

    CN <-->|"Push Snapshot a cada 5s<br/>(/internal/replicate & /internal/snapshot)"| CS
    CS <-->|"Push Snapshot a cada 5s"| CC
    CN <-->|"Push Snapshot a cada 5s"| CC

    CN --- VN
    CS --- VS
    CC --- VC
```

---

## 2. Fluxo de Registro (Lease) e Replicação Assíncrona

Cada serviço registrado recebe um lease baseado em `time.monotonic()` (imune a ajustes de NTP ou dessincronia de relógio entre contêineres). Na replicação entre catálogos, trafega apenas `remaining_seconds` (tempo restante relativo).

```mermaid
sequenceDiagram
    participant Svc as Serviço Cliente (ex.: G2 Sul)
    participant GW as registry (Gateway)
    participant CS as registry-sul (Dono)
    participant CN as registry-norte (Vizinho)
    participant CC as registry-centro (Vizinho)

    Svc->>GW: POST /api/v1/register (zone_id="zona-sul", ttl=15)
    GW->>CS: POST /api/v1/register
    Note over CS: Atualiza expires_at = monotonic() + 15<br/>Protegido por threading.Lock
    CS-->>GW: 200 {"status":"REGISTERED", "heartbeat_interval_seconds":5}
    GW-->>Svc: 200 OK

    par A cada REPLICATION_INTERVAL (5s)
        CS->>CN: POST /internal/replicate (owner="zona-sul", entries + remaining_seconds)
        CS->>CC: POST /internal/replicate (owner="zona-sul", entries + remaining_seconds)
    and Persistência Atômica (5s)
        CS->>CS: tempfile + fsync + os.replace(/data/registry.json)
    end
```

---

## 3. Fluxo de Descoberta Tolerante a Falhas (`GET /api/v1/discover`)

```mermaid
flowchart TD
    Req["GET /api/v1/discover?zone_id=&service_name=&fallback=&n="] --> Val{"Parâmetros válidos?<br/>(zone_id conhecido, 1 <= n <= 100)"}
    Val -- Não --> E400["HTTP 400 {'detail': '... zonas válidas ...'}"]
    Val -- Sim --> HasZone{"zone_id informado?"}

    HasZone -- "Não (ex.: G4, G8)" --> All["Consulta os 3 catálogos em paralelo<br/>(usa réplica stale se algum dono falhou)<br/>n_eff = n ou sem limite"]
    All --> DedupAll["Deduplica por service_id + select(n_eff)"]
    DedupAll --> Resp200["HTTP 200 {count, total, fallback_used: false, services}"]

    HasZone -- "Sim (n_eff = n ou 5)" --> CheckDown{"Dono marcado em<br/>DOWN_MEMORY (10s)?"}
    CheckDown -- Não --> FetchOwner["GET /api/v1/discover no catálogo dono<br/>(sempre filtrando por zone_id)"]
    FetchOwner -- "200 OK" --> HasItems
    FetchOwner -- "Falha (timeout/rede/5xx)" --> MarkDown["Marca dono em DOWN_MEMORY (10s)"]
    CheckDown -- Sim --> AskReplica
    MarkDown --> AskReplica["Consulta /internal/replica nos vizinhos<br/>Marca entradas com stale: true"]

    AskReplica --> HasItems{"Encontrou entradas<br/>na zona pedida?"}
    HasItems -- "Sim (>= 1 entrada)" --> SelectOwn["select(itens, n_eff)<br/>(não mistura com outras zonas)"]
    SelectOwn --> RespOwn["HTTP 200 {fallback_used: false}"]

    HasItems -- "Não (0 entradas)" --> CanFB{"fallback == true e<br/>zone_id != 'global'?"}
    CanFB -- Não --> CheckAvail{"Algum catálogo/vizinho<br/>respondeu?"}
    CheckAvail -- Sim --> Empty200["HTTP 200 {count: 0, total: 0, services: []}"]
    CheckAvail -- Não --> E503["HTTP 503 + Retry-After: 1"]

    CanFB -- Sim --> FetchOthers["Consulta demais zonas de bairro em paralelo<br/>(zona-norte, zona-sul, zona-centro — exclui global)"]
    FetchOthers --> SelectFB["Deduplica + select(itens, n_eff)"]
    SelectFB --> RespFB["HTTP 200 {fallback_used: bool(itens)}"]
```

---

## 4. Ciclo de Recuperação de Catálogo (`recovering` → `ready`)

Para impedir que um catálogo recém-reiniciado envie um snapshot vazio e apague a réplica que os vizinhos guardam dele, o laço de replicação permanece bloqueado enquanto `recovery_state == "recovering"`.

```mermaid
stateDiagram-v2
    [*] --> Recovering: Uvicorn sobe (já aceita POST /register)
    Recovering --> Compare: Lê /data/registry.json + consulta GET /internal/snapshot nos vizinhos (timeout 3s)
    Compare --> Restore: Escolhe fonte mais recente (idade <= RECOVERY_MAX_AGE = 300s)
    Restore --> Ready: Restaura entradas com lease novo de 1 TTL (sem sobrescrever re-registros novos)
    Ready --> Ready: Inicia loops de Replicação (5s) e Persistência JSON (5s)
```
