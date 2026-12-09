# Guia de Integração — Service Registry (Grupo 1)

SmartCity-FogNet · Sistemas Distribuídos (DCC064) · v1.1 · 07/12/2026

## 1. Em 30 segundos

- **URL única para todos:** `http://registry:8500/api/v1` (de qualquer contêiner na rede do compose). Você não precisa saber qual catálogo atende qual zona.
- **Para ser encontrado:** faça `POST /register` periodicamente (a cada `heartbeat_interval_seconds`, padrão 5 s). Isso cria o registro na primeira vez e renova o lease nas seguintes.
- **Para encontrar alguém:** `GET /discover?zone_id=zona-sul&service_name=mqtt-broker`. Você recebe até 5 instâncias em ordem aleatória, então pode usar a primeira (`services[0]`).
- **Se qualquer chamada falhar:** espere 1 segundo e tente de novo.

É só isso. O resto deste documento traz convenções, exemplos prontos de código e notas específicas por grupo.

---

## 2. Convenções (valem para todos os grupos)

### Zonas (`zone_id`)

| `zone_id` | Uso |
| --- | --- |
| `zona-norte` | Componentes do nó de névoa Norte |
| `zona-sul` | Componentes do nó de névoa Sul |
| `zona-centro` | Componentes do nó de névoa Centro |
| `global` | Quem não pertence a um bairro específico (ex.: `dashboard` do G8) |

Qualquer outro valor de `zone_id` retorna erro `400` listando as zonas válidas na mensagem.

### Nomes de serviço (`service_name`)

| `service_name` | Grupo | Porta de referência (matriz do README) |
| --- | --- | --- |
| `mqtt-broker` | G2 | 1883 |
| `timeseries-db` | G3 | 8080 |
| `sync-node` | G4 | 50052 |
| `quorum-replica` | G5 | 50053 |
| `cep-engine` | G7 | 50054 |
| `dashboard` | G8 (zona `global`) | 3000 |
| `sensor` | G8, opcional (simulador de sensores) | livre |

Use exatamente estes nomes: é assim que os outros grupos vão procurar vocês. A porta registrada deve ser a que o seu serviço realmente usa. Se o seu módulo expõe uma segunda porta (ex.: o gRPC do G2 na 50051), registre outra entrada com sufixo no nome, como `mqtt-broker-grpc`, e avise o G1 para incluirmos na tabela.

### Identificador (`service_id`)

Formato `<service_name>-<zona>-<n>`, por exemplo `mqtt-broker-zona-sul-1`. O `service_id` deve ser estável: ao reiniciar, o contêiner registra o mesmo id. Não mude o `zone_id` de um `service_id` já existente.

### Endereço (`ip_address`)

Use o nome do contêiner/serviço Docker (ex.: `broker-sul`) em vez de um IP numérico. Funciona pelo DNS interno do Docker e não quebra quando o contêiner reinicia.

---

## 3. Registrar-se e continuar registrado

### `POST /api/v1/register`

Upsert idempotente: cria o registro ou renova o lease se ele já existir. Os campos seguem o `ServiceRegistration` do `smartcity.proto`.

```json
{
  "service_id": "mqtt-broker-zona-sul-1",
  "service_name": "mqtt-broker",
  "zone_id": "zona-sul",
  "ip_address": "broker-sul",
  "port": 1883,
  "ttl_seconds": 15
}
```

Todos os campos são obrigatórios, exceto `ttl_seconds` (padrão 15; aceito de 5 a 300). `port` deve estar entre 1 e 65535.

Resposta `200`:

```json
{
  "status": "REGISTERED",
  "ttl_seconds": 15,
  "heartbeat_interval_seconds": 5
}
```

`heartbeat_interval_seconds` é o intervalo recomendado entre renovações (`ttl_seconds // 3`). Use o valor devolvido pela resposta em vez de fixar 5 no código.

### O loop do cliente

```text
enquanto o serviço estiver rodando:
    tente POST /register
    se der certo: espere heartbeat_interval_seconds
    se der erro:  espere 1 segundo e tente de novo
```

O próprio `register` renova o lease, então não é preciso chamar `/heartbeat` separado, e o loop também se recupera sozinho se o registry perder o seu registro após uma falha catastrófica. Se o lease expirar, o seu serviço some do `discover` até a próxima chamada bem-sucedida.

Ao encerrar de forma limpa (`SIGTERM`), chame `DELETE /unregister/{service_id}?zone_id=...` (opcional; sem isso o registro expira sozinho em até 15 s).

### Exemplo em `curl`

```bash
curl -X POST http://registry:8500/api/v1/register \
  -H "Content-Type: application/json" \
  -d '{"service_id":"cep-engine-zona-sul-1","service_name":"cep-engine","zone_id":"zona-sul","ip_address":"cep-sul","port":50054}'
```

### Exemplo em Python

```python
import threading, time, requests

REGISTRY = "http://registry:8500/api/v1"
ME = {
    "service_id": "cep-engine-zona-sul-1",
    "service_name": "cep-engine",
    "zone_id": "zona-sul",
    "ip_address": "cep-sul",
    "port": 50054,
}

def keep_registered():
    while True:
        try:
            r = requests.post(f"{REGISTRY}/register", json=ME, timeout=2)
            r.raise_for_status()
            time.sleep(r.json()["heartbeat_interval_seconds"])
        except requests.RequestException as e:
            print(f"[registry] falha ao registrar: {e}; nova tentativa em 1s")
            time.sleep(1)

threading.Thread(target=keep_registered, daemon=True).start()
```

### Exemplo em Go

```go
type registerResp struct {
    HeartbeatInterval int `json:"heartbeat_interval_seconds"`
}

func keepRegistered(entry map[string]any) {
    body, _ := json.Marshal(entry)
    client := &http.Client{Timeout: 2 * time.Second}
    for {
        resp, err := client.Post("http://registry:8500/api/v1/register",
            "application/json", bytes.NewReader(body))
        if err != nil || resp.StatusCode != http.StatusOK {
            if resp != nil {
                resp.Body.Close()
            }
            time.Sleep(1 * time.Second)
            continue
        }
        var parsed registerResp
        _ = json.NewDecoder(resp.Body).Decode(&parsed)
        resp.Body.Close()
        interval := parsed.HeartbeatInterval
        if interval <= 0 {
            interval = 5
        }
        time.Sleep(time.Duration(interval) * time.Second)
    }
}

// no main: go keepRegistered(entry)
```

### Exemplo em Node.js (18+)

```javascript
const REGISTRY = "http://registry:8500/api/v1";
const sleep = (ms) => new Promise((res) => setTimeout(res, ms));

async function keepRegistered(entry) {
  for (;;) {
    try {
      const r = await fetch(`${REGISTRY}/register`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(entry),
        signal: AbortSignal.timeout(2000),
      });
      if (!r.ok) throw new Error(`HTTP ${r.status}`);
      const data = await r.json();
      await sleep((data.heartbeat_interval_seconds || 5) * 1000);
    } catch (e) {
      console.error("[registry] falha:", e.message);
      await sleep(1000);
    }
  }
}
```

---

## 4. Encontrar outros serviços

### `GET /api/v1/discover`

| Parâmetro | Obrigatório | Descrição |
| --- | --- | --- |
| `zone_id` | não | Zona desejada. Sem ele, devolve as entradas de todas as zonas (incluindo `global`). |
| `service_name` | não | Nome do serviço (tabela da seção 2). |
| `n` | não | Máximo de instâncias devolvidas por `service_name`, de 1 a 100. Padrão `5` quando `zone_id` é informado; sem `zone_id` e sem `n`, devolve todas. |
| `fallback` | não | Padrão `true`. Veja abaixo. |

Resposta `200`:

```json
{
  "count": 1,
  "total": 1,
  "fallback_used": false,
  "services": [
    {
      "service_id": "mqtt-broker-zona-sul-1",
      "service_name": "mqtt-broker",
      "zone_id": "zona-sul",
      "ip_address": "broker-sul",
      "port": 1883,
      "ttl_seconds": 15,
      "expires_in_seconds": 11,
      "stale": false
    }
  ]
}
```

`count` é quantas instâncias vieram na resposta e `total` é quantas existiam antes do sorteio. Se `total > count`, o registry limitou o resultado por causa do `n`. Lista vazia não é erro: volta `200` com `count: 0`.

### Quais instâncias você recebe

- O registry procura as instâncias vivas da **zona pedida**. Se houver mais que `n` com o mesmo `service_name`, ele **sorteia `n`** delas.
- A **ordem da lista é aleatória** e não tem significado. Pegar o primeiro item (`services[0]`) já distribui a carga entre as instâncias em média, sem lógica extra no cliente.
- Se a zona tem menos instâncias que `n`, você recebe só essas. O registry não completa a lista com outras zonas.
- Sem `service_name`, o limite `n` vale para cada nome separadamente (até `n` de cada serviço da zona).
- Se você precisa do conjunto completo (ex.: **G4** procurando todos os pares `sync-node` ou **G8** exibindo toda a cidade), omita o `zone_id` ou passe um `n` maior.

### Fallback entre zonas (`fallback=true` por padrão)

O fallback só entra quando a zona pedida **não tem nenhuma instância** que atenda ao filtro. Nesse caso o registry procura nas outras zonas de bairro (`zona-norte`, `zona-sul`, `zona-centro`), sorteia até `n` instâncias do conjunto encontrado e devolve com `"fallback_used": true`.

- Se a zona pedida tem pelo menos uma instância, nunca vem nada de outra zona, mesmo que sejam menos que `n`.
- Entradas da zona `global` nunca entram no fallback de uma zona de bairro.
- Pedir `zone_id=global` não usa fallback: se não houver resultado, a lista vem vazia.
- **Quando usar `fallback=false`:** se o seu componente só pode falar com a própria zona (ex.: um trabalhador local que não pode atravessar zonas).

### O campo `stale`

Se o catálogo responsável por uma zona estiver fora do ar, o registry responde com a última cópia conhecida das entradas dessa zona guardada nos catálogos vizinhos, marcadas com `"stale": true`. Provavelmente os serviços continuam de pé (o que caiu foi apenas o catálogo), mas não há confirmação recente. Trate como: tente conectar; se falhar, tente a próxima instância ou faça novo `discover`. Essas cópias pertencem à própria zona pedida, então também chegam com `fallback=false`.

### Exemplo em Python

```python
def find(service_name, zone_id=None, fallback=True, n=None):
    params = {"service_name": service_name, "fallback": str(fallback).lower()}
    if zone_id:
        params["zone_id"] = zone_id
    if n:
        params["n"] = n
    r = requests.get(f"{REGISTRY}/discover", params=params, timeout=3)
    r.raise_for_status()
    return r.json()["services"]

brokers = find("mqtt-broker", "zona-sul")
if brokers:
    b = brokers[0]  # ordem aleatória: o primeiro já distribui a carga
    addr = f"{b['ip_address']}:{b['port']}"
```

---

## 5. Outros endpoints

### `POST /api/v1/heartbeat/{service_id}?zone_id=zona-sul`

Só renova o lease. Resposta `200` `{"status": "HEARTBEAT_ACK"}`. Se o serviço não estiver registrado, devolve `404` e o cliente deve chamar `/register`. Existe por compatibilidade; o loop de `register` da seção 3 é a forma recomendada.

### `DELETE /api/v1/unregister/{service_id}?zone_id=zona-sul`

Remove o registro imediatamente. Resposta `200` `{"status": "UNREGISTERED"}`, ou `404` se não existir.

### `GET /api/v1/health` (também disponível em `GET /health`)

Devolve o estado do registry. Serve como healthcheck do Docker e para o painel do **G8**.

Resposta do **gateway** (`http://registry:8500/api/v1/health`):

```json
{
  "role": "gateway",
  "status": "ok",
  "global_owner": "zona-centro",
  "catalogs": {
    "zona-norte": "up",
    "zona-sul": "up",
    "zona-centro": "up"
  }
}
```

Resposta individual de um **catálogo**:

```json
{
  "role": "catalog",
  "zone": "zona-sul",
  "entries": 4,
  "replica_ages_seconds": {
    "zona-norte": 1.8,
    "zona-centro": 1.9
  },
  "recovery_state": "ready"
}
```

---

## 6. Códigos de erro

Todos os erros têm o formato `{"detail": "mensagem"}` (erros 422 de validação são convertidos automaticamente em 400).

| Código | Quando | O que fazer |
| --- | --- | --- |
| `400` | JSON inválido, campo faltando, `ttl_seconds` (5..300) ou `port` (1..65535) fora do intervalo, `n` fora de 1 a 100 ou não inteiro, ou `zone_id` desconhecido (a mensagem lista as zonas válidas) | Corrigir a requisição |
| `404` | `heartbeat` ou `unregister` de um serviço inexistente ou expirado | Chamar `/register` |
| `503` | Escrita: o catálogo da zona está fora do ar (inclui cabeçalho `Retry-After: 1`). Leitura: nenhum catálogo nem réplica respondeu. | Esperar 1 s e tentar de novo |

---

## 7. O que acontece quando algo falha

| Falha | Efeito para você |
| --- | --- |
| Um serviço para de renovar (caiu) | Some do `discover` em até 15 s (o TTL) |
| Um catálogo regional cai | `register` das zonas dele devolve `503` até ele voltar; `discover` continua respondendo normalmente com dados `stale: true`; ao voltar, ele recupera os registros dos vizinhos e o seu loop renova o lease |
| O gateway (`registry`) cai | Requisições falham brevemente até o Docker reiniciá-lo (`restart: always`). Como não guarda estado, volta imediatamente |
| Os três catálogos caem juntos | Ao subir, recarregam o último estado salvo em `/data/registry.json`; o seu loop de `register` cobre qualquer diferença |

---

## 8. O que o registry não faz

- Não faz ping/healthcheck ativo nos serviços registrados (trabalha exclusivamente por expiração de lease).
- Não balanceia por CPU/memória/latência: devolve amostra aleatória de até `n` instâncias vivas.
- Não envia notificações push/watch: quem precisa atualizar endereços consulta `discover`.
- Não cria redes de bairro no compose mestre (responsabilidade do **G6**).

---

## 9. Notas Rápidas por Grupo

- **Grupo 2 (Broker), Grupo 3 (Timeseries), Grupo 5 (Quorum), Grupo 7 (CEP):** usem os nomes exatos da tabela da Seção 2 e `ip_address` com o nome DNS do contêiner. Caso exponham uma segunda porta (ex.: gRPC além de MQTT/HTTP), registrem um segundo `service_id` com sufixo no `service_name` (ex.: `mqtt-broker-grpc`).
- **Grupo 4 (Sync & Leader Election):** para descobrir todos os nós `sync-node` de todas as zonas na eleição/sincronização, chamem `GET http://registry:8500/api/v1/discover?service_name=sync-node` **sem `zone_id`** (assim não há corte de `n=5`).
- **Grupo 6 (Orquestração & Gateway):** usem o arquivo `grupo1/compose.registry.yml` como referência. O serviço `registry` deve estar conectado às redes onde rodam os clientes (`fog-backbone-net`, `zone-north-net`, `zone-south-net`, `zone-center-net`, `cloud-public-net`), enquanto `registry-norte`, `registry-sul` e `registry-centro` ficam isolados em `registry-net` com seus volumes `registry-*-data:/data`. No `nginx.conf`, apontar `/api/v1/registry/` para `http://registry:8500/api/v1/`.
- **Grupo 8 (Dashboard & Chaos Monkey):**
  - Contêineres do G1 para o Chaos Monkey: `registry`, `registry-norte`, `registry-sul`, `registry-centro`.
  - Para listar todos os serviços da cidade no painel sem limite de 5 por tipo, consultem `GET http://registry:8500/api/v1/discover` **sem `zone_id`**.
  - Para exibir a saúde dos catálogos regionais no painel, consultem `GET http://registry:8500/api/v1/health`.

---

## 10. Checklist de integração

1. Seu contêiner está na rede Docker que alcança o serviço `registry` (combine com o G6).
2. Você usa `service_name` e `zone_id` das tabelas da seção 2.
3. `ip_address` é o nome do contêiner, e `port` é a porta real.
4. Existe um loop de `POST /register` usando `heartbeat_interval_seconds` e retentativa de 1 s em caso de erro.
5. Ao perder a conexão com outro serviço, você chama `discover` de novo.
6. Você usa `fallback=false` onde a zona precisa ser estritamente a sua.
7. Se precisa de todas as instâncias de um serviço, omite `zone_id` ou passa `n` maior (o padrão é 5 com `zone_id`).
