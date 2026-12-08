# Grupo 3 — Timeseries Storage (SmartCity-FogNet)

Este documento é para **todos os grupos**. Ele explica o que o G3 faz, como ele funciona por dentro e **exatamente o que cada grupo precisa fazer** para usar o G3. Quem só quer saber o que fazer pode ir direto para a seção 2.

Nomes de serviços e IPs marcados como "proposta" ainda precisam ser confirmados com o G6.

## Índice

1. O que é o G3
2. Resumo: o que cada grupo precisa fazer
3. Como funciona por dentro
   - 3.1 Como um G3 liga
   - 3.2 Como o G3 se inscreve nos brokers
   - 3.3 Como o banco de cada nó é criado
   - 3.4 Como as 3 cópias ficam iguais (réplica)
   - 3.5 O que acontece quando algo cai
4. Passo a passo de cada grupo
   - 4.1 G2 — brokers
   - 4.2 Quem publica as leituras dos sensores
   - 4.3 G6 — docker-compose mestre
   - 4.4 G7 — atuadores
   - 4.5 G8 — dashboard e Chaos Monkey
   - 4.6 G1 e G5
5. Referência da API
6. Variáveis de ambiente
7. Como conferir e demonstrar
8. Limites conhecidos
9. Estrutura da pasta

---

## 1. O que é o G3

O G3 é o **banco de dados de séries temporais** da cidade. Ele guarda cada leitura de sensor (nível do rio, chuva, temperatura…) e cada registro de atuador (sirene, comporta), com a hora em que aconteceu, e responde perguntas como "qual foi o maior nível do rio nos últimos 10 minutos?".

- Roda **um G3 em cada nó de névoa**: sul, norte e centro. É o mesmo programa nos três.
- **Cada G3 guarda os dados da cidade inteira**, não só os da sua zona. Por isso qualquer G3 responde sobre qualquer zona, e se um cair os outros dois continuam respondendo.
- Guarda **do jeito que chegou**: não valida nem altera o JSON, e devolve o mesmo JSON nas consultas.
- **Recebe** dados de dois jeitos: por **MQTT** (leituras dos sensores, pelos brokers do G2) e por **REST** (registros dos atuadores, enviados pelo G7).
- **Entrega** dados por **REST** (G7 e G8 consultam).

```mermaid
flowchart LR
    SS[Sensores da zona sul] --> BS[broker-sul]
    SN[Sensores da zona norte] --> BN[broker-norte]
    SC[Sensores da zona centro] --> BC[broker-centro]
    G3S[(G3 sul)]
    G3N[(G3 norte)]
    G3C[(G3 centro)]
    BS --> G3S & G3N & G3C
    BN --> G3S & G3N & G3C
    BC --> G3S & G3N & G3C
    G7[G7 da zona sul] -->|POST grava| G3S
    G3S -.->|réplica no tópico g3/zona-sul-jf/events| BS
    G8[G8 dashboard] -->|GET consulta qualquer um| G3N
```

Cada seta de broker para G3 é uma assinatura MQTT: cada G3 ouve os 3 brokers. A seta pontilhada é a réplica (seção 3.4).

---

## 2. Resumo: o que cada grupo precisa fazer

| Grupo | O que precisa fazer | Detalhes |
|---|---|---|
| **G2** (brokers) | Ter 3 brokers (sul, norte, centro), cada um também na `fog-backbone-net`, com a configuração do `mosquitto/mosquitto.conf` | Seção 4.1 |
| **Quem publica os sensores** (simulador do G8 ou G2) | Publicar um JSON com `event_id` único e `timestamp` em milissegundos, com QoS 1, nos tópicos `city/…`; só começar depois que os 3 G3 estiverem prontos | Seção 4.2 |
| **G6** (orquestração) | Copiar os 3 serviços do G3 para o compose mestre (o trecho está pronto) | Seção 4.3 |
| **G7** (atuadores) | Configurar `G3_URL` e continuar mandando os registros para `POST /api/v1/actuator-events`, como já fazem | Seção 4.4 |
| **G8** (dashboard) | Consultar qualquer G3 por REST; trocar de G3 se um não responder; dar `docker start` depois do Chaos Monkey | Seção 4.5 |
| **G1** e **G5** | Nada | Seção 4.6 |

---

## 3. Como funciona por dentro

### 3.1 Como um G3 liga

Cada G3 é **um contêiner Docker** feito a partir do `Dockerfile` desta pasta. Os 3 nós rodam o mesmo programa. O que muda de um para outro são as **variáveis de ambiente** (seção 6), principalmente:

- `ZONE_ID`: a zona deste nó (`zona-sul-jf`, `zona-norte-jf` ou `zona-centro-jf`);
- `MQTT_HOST`: a lista dos brokers, **com o da própria zona em primeiro**.

Quando o contêiner sobe, ele roda `python -m app.main` (arquivo `app/main.py`), que faz isto, nesta ordem:

1. **Lê as variáveis de ambiente.**
2. **Abre o banco.** Na primeira vez, cria o arquivo e as tabelas (seção 3.3).
3. **Cria um "ouvinte" MQTT para cada broker** de `MQTT_HOST` e manda cada um se conectar em segundo plano (seção 3.2). O G3 **não espera** os brokers: se um estiver fora do ar, o G3 sobe assim mesmo e fica tentando até conseguir.
4. **Liga a thread de réplica**, que passa para os outros G3 o que chegar por REST (seção 3.4).
5. **Liga a thread de faxina**, que a cada 5 minutos apaga as leituras com mais de `RETENTION_HOURS` horas (padrão: 24).
6. **Sobe a API REST** na porta `HTTP_PORT` (padrão: 8080), num único processo.
7. **O Docker passa a checar a saúde** a cada 15 s, chamando `GET /health`. Quando a resposta é 200, o contêiner fica `healthy`, uns 15 a 30 s depois de subir.

No log do contêiner (`docker logs <nome do contêiner>`) isso aparece assim (a ordem das linhas pode variar um pouco):

```
[MQTT] Conectando a broker-sul:1883
[MQTT] Conectando a broker-norte:1883
[MQTT] Conectando a broker-centro:1883
[STORAGE OK] G3 da zona zona-sul-jf no ar: porta 8080, banco /data/timeseries_fog.db, brokers broker-sul:1883, broker-norte:1883, broker-centro:1883
[MQTT] Conectado a broker-sul:1883, assinando city/+/telemetry/+, city/+/alerts/+, g3/+/events
[MQTT] Conectado a broker-norte:1883, assinando city/+/telemetry/+, city/+/alerts/+, g3/+/events
[MQTT] Conectado a broker-centro:1883, assinando city/+/telemetry/+, city/+/alerts/+, g3/+/events
Uvicorn running on http://0.0.0.0:8080
```

Depois de ligado, cada G3 tem estas threads trabalhando ao mesmo tempo:

| Thread | Quantas | O que faz |
|---|---|---|
| Ouvinte MQTT | Uma por broker (3) | Recebe as mensagens daquele broker e grava no banco |
| API REST | Uma por requisição | Grava (POST) e consulta (GET) |
| Réplica | 1 | Publica a fila `outbox` no broker da própria zona |
| Faxina | 1 | Apaga as leituras antigas a cada 5 minutos |

Todas usam o mesmo arquivo de banco. Para não brigarem, **só uma grava por vez** (um `threading.Lock`), e as consultas conseguem ler enquanto alguém grava (modo WAL do SQLite). Por causa desse lock, a API roda num único processo (`workers=1`).

**Desligar:**
- Com `docker stop`, o G3 fecha as conexões e o banco direitinho.
- Com `docker kill`, nada disso roda, e mesmo assim nada confirmado se perde (seção 3.5).

### 3.2 Como o G3 se inscreve nos brokers

Para **cada broker** da lista `MQTT_HOST`, o G3 cria um cliente MQTT (biblioteca `paho-mqtt`, arquivo `app/mqtt_in.py`) com esta configuração:

| Configuração | Valor | Por quê |
|---|---|---|
| Endereço | O nome do broker na lista, porta 1883 (ou a porta escrita na lista: `broker-sul:1884`) | — |
| `client_id` | `g3-timeseries-<zona>` (ex.: `g3-timeseries-zona-sul-jf`), o mesmo nos 3 brokers | É o "nome" do G3 dentro do broker. Precisa ser sempre o mesmo para o broker reconhecer o G3 quando ele volta. |
| Sessão persistente | `clean_session=False` | O broker guarda as mensagens enquanto o G3 está fora do ar. |
| QoS da assinatura | 1 | O broker só esquece uma mensagem quando o G3 responde "recebi" (PUBACK). |
| Protocolo | MQTT 3.1.1 | — |
| Keepalive | 30 s | Se a conexão morrer sem aviso, os dois lados percebem em até uns 45 s. |
| Reconexão | Automática, esperando de 1 s a 30 s entre as tentativas | O G3 nunca desiste. |

Assim que conecta (e **de novo a cada reconexão**), o G3 assina 3 tópicos naquele broker:

| Tópico | O que chega por ele | Quem publica |
|---|---|---|
| `city/+/telemetry/+` | Leituras de rotina (ex.: `city/zona-sul-jf/telemetry/river_level_cm`) | Sensores |
| `city/+/alerts/+` | Alertas (ex.: `city/zona-sul-jf/alerts/critical`) | Sensores |
| `g3/+/events` | Cópias do que outro G3 recebeu por REST (ex.: `g3/zona-sul-jf/events`) | Os próprios G3 |

O `+` quer dizer "qualquer coisa neste pedaço do tópico": `city/+/telemetry/+` pega todas as zonas e todas as métricas.

**O que acontece com cada mensagem que chega:**

1. O G3 tenta ler a mensagem como JSON. Se ela não for um objeto JSON (`{…}`), o G3 escreve um aviso no log e descarta a mensagem.
2. Se for um objeto, o G3 grava no banco (seção 3.3) e faz o COMMIT.
3. **Só depois de gravado**, o "recebi" (PUBACK) é enviado ao broker. Se o G3 morrer antes, o broker não recebeu o "recebi" e entrega a mensagem de novo quando o G3 voltar. A cópia repetida é ignorada (seção 3.3).

**Importante:** o broker só guarda mensagens para quem **já assinou**. O que for publicado antes da **primeira** conexão de um G3 a um broker não chega a esse G3. Depois dessa primeira vez, o broker guarda tudo para ele, mesmo com ele fora do ar. Por isso os sensores precisam começar depois dos G3 (seções 4.2 e 4.3).

No log de cada broker (Mosquitto), cada G3 aparece assim:

```
New client connected from 172.18.0.7:50721 as g3-timeseries-zona-sul-jf (p4, c0, k30).
```

`p4` é MQTT 3.1.1, `c0` é sessão persistente e `k30` é o keepalive de 30 s.

### 3.3 Como o banco de cada nó é criado

- Cada G3 tem **o seu próprio arquivo de banco** SQLite: `/data/timeseries_fog.db` (o caminho muda com a variável `DB_PATH`). Ao lado dele aparecem `timeseries_fog.db-wal` e `timeseries_fog.db-shm`, que são arquivos de trabalho do SQLite.
- `/data` é um **volume do Docker**, um por G3. O volume fica fora do contêiner: sobrevive a `docker stop`, `docker kill`, `docker rm` e a uma imagem nova. Só é apagado com `docker volume rm` ou `docker compose down -v`.
- **Ninguém precisa criar nada na mão.** Na primeira vez que o G3 liga, o SQLite cria o arquivo e o G3 cria as tabelas (`CREATE TABLE IF NOT EXISTS`). Nas outras vezes, ele só abre o que já existe.
- Os 3 bancos começam vazios e ficam iguais porque **recebem as mesmas mensagens** (seção 3.4). Nenhum G3 copia o arquivo de outro.

O banco tem duas tabelas.

**Tabela `events`**: uma linha por leitura ou registro.

| Coluna | De onde vem | Para que serve |
|---|---|---|
| `event_id` | O `event_id` do JSON. Se não tiver, o `command_id` (registros do G7). Se não tiver nenhum dos dois, a impressão digital (SHA-256) do próprio JSON. | Identifica a leitura. **É a chave**: um `event_id` que já existe é ignorado. |
| `zone_id` | `zone_id` | Filtro das consultas |
| `metric_type` | `metric_type`. Se não tiver, `actuator_type` (G7). | Filtro das consultas e das contas |
| `sensor_id` | `sensor_id`. Se não tiver, `actuator_id` (G7). | Filtro e "última leitura de cada sensor" |
| `value` | `value`, só se for número (`true`/`false` viram 1/0). Texto vira vazio. | As contas (média, soma, …) |
| `unit` | `unit` | — |
| `status` | `status` (`NORMAL`, `WARNING`, `CRITICAL_ALERT`, …) | Filtro de alertas |
| `ts` | `timestamp` (em milissegundos). Se não tiver, a hora em que o G3 recebeu. | As janelas de tempo |
| `received_ms` | O relógio do G3 na hora em que recebeu | A faxina (apaga pelo tempo de chegada) |
| `payload` | **O JSON inteiro, como chegou** | É o que as consultas devolvem |
| `checksum` | SHA-256 de todas as colunas acima | Descobrir se alguém alterou a linha no disco |

**Tabela `outbox`**: a fila de réplica. Guarda o que chegou por REST e ainda não foi passado aos outros G3 (seção 3.4). Fica vazia quase o tempo todo.

**Exemplo.** Este JSON, chegando por MQTT:

```json
{"event_id": "evt-20261210-99411", "sensor_id": "sensor-rio-paraibuna-01", "zone_id": "zona-sul-jf",
 "metric_type": "river_level_cm", "value": 420.5, "unit": "cm", "timestamp": 1787002741893, "status": "CRITICAL_ALERT"}
```

vira esta linha da tabela `events`:

| event_id | zone_id | metric_type | sensor_id | value | unit | status | ts | received_ms | payload | checksum |
|---|---|---|---|---|---|---|---|---|---|---|
| evt-20261210-99411 | zona-sul-jf | river_level_cm | sensor-rio-paraibuna-01 | 420.5 | cm | CRITICAL_ALERT | 1787002741893 | hora da chegada | o JSON acima | a impressão digital |

**Regras de gravação:**

- A gravação é `INSERT OR IGNORE`: se o `event_id` já existe, nada acontece e a mensagem conta como duplicata. É isso que deixa reenviar sem medo.
- Cada gravação é uma transação com COMMIT. Uma resposta `201` do REST ou um "recebi" do MQTT só saem **depois** do COMMIT.
- A cada 5 minutos, a faxina apaga as linhas cujo `received_ms` tem mais de `RETENTION_HOURS` horas (padrão: 24).

### 3.4 Como as 3 cópias ficam iguais (réplica)

Não existe "banco principal". Cada G3 tem o seu banco completo, e os 3 ficam iguais porque **recebem as mesmas coisas**. Há dois caminhos.

**Caminho 1: leituras dos sensores (MQTT).**

1. Um sensor da zona sul publica no `broker-sul`.
2. Os 3 G3 assinam o `broker-sul` (cada G3 ouve os 3 brokers).
3. O `broker-sul` entrega a leitura aos 3 G3, e cada um grava no seu banco.

Pronto: as 3 cópias têm a leitura, sem mais nada.

**Caminho 2: registros que chegam por REST (G7).**

O G7 manda cada registro para **um** G3 só (o da zona dele). Os outros dois não receberiam esse registro pelos brokers. Por isso:

1. O G3 sul recebe o `POST`. Na **mesma transação**, grava o registro na tabela `events` e um "bilhete" na tabela `outbox`. Depois responde `201`.
2. A thread de réplica do G3 sul olha o `outbox` (a cada 1 s, quando está vazio) e publica cada registro no **broker da própria zona** (o primeiro de `MQTT_HOST`), no tópico `g3/zona-sul-jf/events`, com QoS 1.
3. O bilhete só sai do `outbox` quando o broker responde "recebi". Se a conexão cair antes, o bilhete fica e o registro é publicado de novo depois.
4. Os 3 G3 assinam `g3/+/events` nesse broker e gravam o registro. O próprio G3 sul também recebe a cópia e a ignora, porque o `event_id` já existe.
5. Quem recebe pelo tópico `g3/…` **não publica de novo**. Não há eco nem loop.

**Por que nunca há conflito:** nenhum dado é alterado depois de gravado, e um `event_id` repetido é ignorado. Juntar as cópias é só acrescentar o que falta, em qualquer ordem. Não precisa de líder, de votação nem de relógio vetorial.

**Consistência eventual:** as cópias podem ficar diferentes por um tempo. No normal são milissegundos; durante uma queda ou uma partição de rede, mais. Quando tudo volta, os brokers entregam o que ficou guardado e as cópias se igualam sozinhas. Escolhemos **disponibilidade**: qualquer G3 responde, mesmo isolado, mesmo que ainda não tenha as últimas leituras.

**Como ver se as cópias estão iguais:** em cada G3, `GET /health` mostra `replication_pending` (quantos bilhetes faltam mandar) e `GET /api/v1/integrity` mostra `checked` (o total de linhas). Com as cópias em dia, os 3 G3 mostram o mesmo `checked` e `replication_pending` igual a 0.

### 3.5 O que acontece quando algo cai

| O que acontece | O que o G3 faz | Perde algo? |
|---|---|---|
| Um G3 morre (`docker kill`, o Chaos Monkey) | Os outros dois continuam respondendo por todas as zonas. Os 3 brokers guardam as mensagens do G3 morto. Quando ele volta (`docker start`), recebe em segundos tudo o que perdeu. | Não |
| O G3 morre no meio de uma gravação | Sem COMMIT, o broker não recebeu o "recebi" e entrega de novo; o G7 não recebeu o `201` e reenvia. | Não |
| O G3 morre com bilhetes no `outbox` | O `outbox` está no disco. Os bilhetes são publicados quando o G3 voltar. | Não |
| Um broker cai | O G3 continua funcionando com os outros dois brokers e tenta reconectar sozinho. Se for o broker da própria zona, as réplicas esperam no `outbox` (`replication_pending` no `/health`) até ele voltar. | Não, se o broker for desligado com `docker stop`. Num `docker kill` do broker, o que ele guardou nos últimos 60 s pode se perder (`autosave_interval 60`); isso é um limite do broker. |
| Um G3 fica isolado da rede (partição) | O G3 isolado continua respondendo com o que já tem. Quando a rede volta, ele reconecta e os brokers entregam o que ficou guardado. | Não, até o limite de `max_queued_messages` por broker |
| Uma leitura é publicada antes de o G3 assinar pela primeira vez | O broker não guardou essa leitura para o G3. | **Sim**: essa leitura não chega a esse G3 |

---

## 4. Passo a passo de cada grupo

### 4.1 G2 — brokers

O G3 se conecta como **cliente** nos brokers de vocês. Vocês não precisam chamar o G3.

**Checklist:**

1. **3 brokers, um por zona**, com estes nomes de serviço: `broker-sul`, `broker-norte` e `broker-centro`. Na última versão do compose de vocês que vimos, **faltava o do centro**. Se quiserem outros nomes, avisem o G3: eles vão na variável `MQTT_HOST` de cada G3.
2. **Cada broker na rede da sua zona e também na `fog-backbone-net`.** É pela backbone que os G3 das outras zonas chegam até ele.
3. **Porta 1883, sem usuário e senha.**
4. **A configuração abaixo em cada broker.** O arquivo pronto, com comentários, está em `mosquitto/mosquitto.conf`; basta copiar.

   | Linha | Por quê |
   |---|---|
   | `listener 1883` | Aceita conexões vindas de outros contêineres. Sem ela, o Mosquitto 2 só aceita a própria máquina. |
   | `allow_anonymous true` | Sem usuário e senha. |
   | `persistence true` e `persistence_location /mosquitto/data/` | Grava em disco as sessões e as mensagens guardadas, para sobreviverem a um reinício do broker. |
   | `autosave_interval 60` | Salva em disco a cada 60 s. O padrão é 30 minutos, que é muito para perder num `docker kill`. |
   | `queue_qos0_messages true` | Guarda também as mensagens QoS 0 para quem está fora do ar. |
   | `max_inflight_messages 100` | Quantas mensagens o broker manda ao G3 antes de esperar o "recebi". O padrão (20) deixa tudo mais lento. |
   | `max_queued_messages 100000` | Quantas mensagens guarda para cada cliente fora do ar (uns 8 minutos a 200 mensagens/s). |
   | `log_dest stdout` | Os logs aparecem no `docker logs`. |

   No arquivo do Mosquitto, comentário só pode ficar **sozinho na linha** (começando com `#`), nunca depois de um valor.
5. **Um volume em `/mosquitto/data`** para cada broker, para a persistência sobreviver a um contêiner novo.
6. **Não bloquear tópicos para os G3.** Eles assinam `city/+/telemetry/+`, `city/+/alerts/+` e `g3/+/events`, e publicam em `g3/<zona>/events`.
7. Se vocês ligarem os brokers entre si (bridge), não tem problema: o G3 ignora as mensagens repetidas.

**Sugestão para o broker do centro** (IPs como proposta; os de norte e sul seguem o que vocês já têm):

```yaml
  broker-centro:
    image: eclipse-mosquitto:2
    container_name: broker-centro
    volumes:
      - ./<pasta de vocês>/mosquitto.conf:/mosquitto/config/mosquitto.conf:ro
      - broker-centro-data:/mosquitto/data
    networks:
      zone-center-net:
        ipv4_address: 172.24.0.20
      fog-backbone-net:
        ipv4_address: 172.22.0.22
    restart: unless-stopped
```

**Como conferir que deu certo:** no log de cada broker (`docker logs broker-sul`) aparecem os 3 G3:

```
New client connected from ... as g3-timeseries-zona-sul-jf (p4, c0, k30).
New client connected from ... as g3-timeseries-zona-norte-jf (p4, c0, k30).
New client connected from ... as g3-timeseries-zona-centro-jf (p4, c0, k30).
```

E o `GET /health` de qualquer G3 mostra os 3 brokers como `connected`.

### 4.2 Quem publica as leituras dos sensores

Vale para quem fizer os sensores (o simulador do G8 ou o G2).

**Checklist:**

1. **Publique no broker da sua zona**, e só nele. O G3 já ouve os 3 brokers.
2. **Use estes tópicos:**
   - leituras de rotina: `city/<zone_id>/telemetry/<metric_type>` (ex.: `city/zona-sul-jf/telemetry/river_level_cm`);
   - alertas: `city/<zone_id>/alerts/<tipo>` (ex.: `city/zona-sul-jf/alerts/critical`).

   Publicar a mesma leitura nos dois (rotina e alerta) não tem problema: com o mesmo `event_id`, ela é gravada uma vez só.
3. **Use QoS 1.** Com QoS 0 não há confirmação, e uma leitura pode se perder se o G3 morrer no instante em que ela chega.
4. **Mande um objeto JSON no formato do contrato do projeto:**

   ```json
   {
     "event_id": "evt-20261210-99411",
     "sensor_id": "sensor-rio-paraibuna-01",
     "zone_id": "zona-sul-jf",
     "metric_type": "river_level_cm",
     "value": 420.5,
     "unit": "cm",
     "timestamp": 1787002741893,
     "status": "CRITICAL_ALERT"
   }
   ```

   | Campo | Regra | Se errar |
   |---|---|---|
   | `event_id` | **Um diferente para cada leitura** (ex.: um uuid) | Uma leitura nova com um `event_id` já usado é ignorada |
   | `zone_id` | `zona-sul-jf`, `zona-norte-jf` ou `zona-centro-jf` | A leitura não aparece nas consultas da zona certa |
   | `metric_type` | Ex.: `river_level_cm`, `rain_gauge_mm`, `temperature_c` | A leitura não aparece no filtro da métrica |
   | `sensor_id` | O nome do sensor | A leitura não aparece no filtro do sensor nem no mapa |
   | `value` | Um número | Texto é guardado, mas não entra nas contas |
   | `timestamp` | **Milissegundos** desde 1970 (UTC) | Em segundos, a leitura fica em 1970 e some das janelas de tempo |
   | `status` | `NORMAL`, `WARNING` ou `CRITICAL_ALERT` | A leitura não aparece no filtro de alertas |

   Outros campos (por exemplo, `vector_clock`) são guardados e devolvidos como vieram.
5. **Só comece a publicar depois que os 3 G3 estiverem prontos (`healthy`).** O broker só guarda mensagens para quem já assinou; o que sair antes disso não chega aos G3. No compose, isso se faz com `depends_on` e `condition: service_healthy` (seção 4.3).

**Exemplo em Python** (paho-mqtt 2.x):

```python
import json
import time
import uuid

import paho.mqtt.client as mqtt

client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2)
client.connect("broker-sul", 1883)
client.loop_start()

reading = {
    "event_id": f"evt-{uuid.uuid4().hex}",        # um diferente para cada leitura
    "sensor_id": "sensor-rio-paraibuna-01",
    "zone_id": "zona-sul-jf",
    "metric_type": "river_level_cm",
    "value": 420.5,
    "unit": "cm",
    "timestamp": time.time_ns() // 1_000_000,      # milissegundos
    "status": "NORMAL",
}
client.publish("city/zona-sul-jf/telemetry/river_level_cm", json.dumps(reading), qos=1).wait_for_publish()
```

**Exemplo com `mosquitto_pub`** (Linux):

```bash
mosquitto_pub -h broker-sul -p 1883 -q 1 -t city/zona-sul-jf/telemetry/river_level_cm \
  -m '{"event_id":"evt-teste-1","sensor_id":"sensor-rio-01","zone_id":"zona-sul-jf","metric_type":"river_level_cm","value":420.5,"unit":"cm","timestamp":'"$(date +%s%3N)"',"status":"NORMAL"}'
```

### 4.3 G6 — docker-compose mestre

**Checklist:**

1. **Copie os 3 serviços abaixo** para o `docker-compose.yml` mestre. Ajuste o caminho do `build` para a nossa pasta a partir do compose de vocês. O arquivo `docker-compose.example.yml`, nesta pasta, tem tudo junto (os 3 brokers, os 3 G3, as redes e os volumes) e sobe sozinho para testes.
2. **Os IPs são proposta.** Usamos o `.30` que vocês reservaram para o timeseries em cada rede de zona e `.30`, `.31` e `.32` na backbone. Se algum colidir, troquem e nos avisem.
3. **O volume de cada G3 é obrigatório:** é nele que fica o banco. Sem volume, um `docker rm` apaga tudo.
4. **As duas redes são obrigatórias:**
   - a da zona: é por ela que o G7 da zona chega ao G3;
   - a `fog-backbone-net`: é por ela que o G3 chega aos brokers das outras zonas e o G8 chega ao G3.
5. **`MQTT_HOST` com o broker da própria zona em primeiro:** é nele que o G3 publica as réplicas.
6. **Um contêiner por serviço.** Não usem `deploy.replicas` nem `--scale`: dois contêineres com o mesmo banco e o mesmo `client_id` atrapalham um ao outro.
7. **Os sensores sobem depois dos G3** (trecho mais abaixo).

```yaml
services:
  timeseries-db-south:
    build: ./grupo3
    container_name: timeseries-db-south
    environment:
      ZONE_ID: zona-sul-jf
      MQTT_HOST: broker-sul,broker-norte,broker-centro    # o da própria zona primeiro
    expose:
      - "8080"
    volumes:
      - timeseries-south-data:/data
    networks:
      zone-south-net:
        ipv4_address: 172.21.0.30
      fog-backbone-net:
        ipv4_address: 172.22.0.30
    depends_on: [broker-sul, broker-norte, broker-centro]
    cpus: 0.5
    mem_limit: 256m
    restart: unless-stopped

  timeseries-db-north:
    build: ./grupo3
    container_name: timeseries-db-north
    environment:
      ZONE_ID: zona-norte-jf
      MQTT_HOST: broker-norte,broker-sul,broker-centro    # o da própria zona primeiro
    expose:
      - "8080"
    volumes:
      - timeseries-north-data:/data
    networks:
      zone-north-net:
        ipv4_address: 172.20.0.30
      fog-backbone-net:
        ipv4_address: 172.22.0.31
    depends_on: [broker-sul, broker-norte, broker-centro]
    cpus: 0.5
    mem_limit: 256m
    restart: unless-stopped

  timeseries-db-center:
    build: ./grupo3
    container_name: timeseries-db-center
    environment:
      ZONE_ID: zona-centro-jf
      MQTT_HOST: broker-centro,broker-sul,broker-norte    # o da própria zona primeiro
    expose:
      - "8080"
    volumes:
      - timeseries-center-data:/data
    networks:
      zone-center-net:
        ipv4_address: 172.24.0.30
      fog-backbone-net:
        ipv4_address: 172.22.0.32
    depends_on: [broker-sul, broker-norte, broker-centro]
    cpus: 0.5
    mem_limit: 256m
    restart: unless-stopped

volumes:
  timeseries-south-data:
  timeseries-north-data:
  timeseries-center-data:
```

**No serviço que simula os sensores**, acrescente:

```yaml
    depends_on:
      timeseries-db-south: {condition: service_healthy}
      timeseries-db-north: {condition: service_healthy}
      timeseries-db-center: {condition: service_healthy}
```

A imagem do G3 já tem um `HEALTHCHECK`: o contêiner fica `healthy` uns 15 a 30 s depois de subir. Com os brokers no ar, nesse tempo o G3 já se conectou e assinou os tópicos.

**Se o dashboard do G8 chamar o G3 direto do navegador**, o navegador não enxerga os nomes dos contêineres. Uma saída é uma rota no nginx de vocês, com os 3 G3 atrás. Se um G3 não responder, o nginx tenta o próximo. Isto é uma sugestão que **ainda não testamos**; o nginx precisa estar na `fog-backbone-net`:

```nginx
upstream g3 {
    server 172.22.0.30:8080;   # sul
    server 172.22.0.31:8080;   # norte
    server 172.22.0.32:8080;   # centro
}

# dentro do bloco server { ... }
location /g3/ {
    proxy_pass http://g3/;           # /g3/api/v1/events -> /api/v1/events
    proxy_connect_timeout 2s;
    proxy_next_upstream error timeout http_502 http_503;
}
```

**Como conferir:**

- `docker compose ps`: os 3 G3 aparecem como `healthy`.
- `docker logs timeseries-db-south`: aparecem as 3 linhas "Conectado a broker-…".

### 4.4 G7 — atuadores

**1. Configuração.** Cada G7 aponta para o G3 da própria zona:

| G7 da zona | `G3_URL` (nomes como proposta) |
|---|---|
| sul | `http://timeseries-db-south:8080` |
| norte | `http://timeseries-db-north:8080` |
| centro | `http://timeseries-db-center:8080` |

O G7 precisa estar numa rede em que enxergue o G3: a da zona ou a `fog-backbone-net`.

**2. Gravar.** É o que vocês já fazem: `POST {G3_URL}/api/v1/actuator-events` com o registro como vocês montam. Pode ser um objeto ou uma lista de objetos.

```python
response = requests.post(f"{G3_URL}/api/v1/actuator-events", json=registro, timeout=2.0)
```

Exemplo de registro:

```json
{
  "alert_id": "zona-sul-jf:FLOOD_SIREN_RULE:2978337",
  "zone_id": "zona-sul-jf",
  "actuator_id": "siren-zona-sul-jf-01",
  "actuator_type": "SIREN_ALARM",
  "action": "ACTIVATE_MAX_VOLUME",
  "actuator_status": "ACTIVE",
  "command_id": "cmd-3f9a1c2b7d",
  "attempts": 2,
  "quorum_committed": true,
  "timestamp": 1787002745000
}
```

O G3 guarda o registro inteiro e usa `command_id` como identificador, `actuator_id` como sensor e `actuator_type` como métrica.

**3. O que cada resposta quer dizer:**

| Resposta | Quer dizer | O que fazer |
|---|---|---|
| `201 {"stored": 1, "duplicates": 0}` | Gravado no disco. Os outros G3 recebem uma cópia em seguida. | Nada |
| `201 {"stored": 0, "duplicates": 1}` | O G3 já tinha esse `command_id` | Nada: o reenvio foi inofensivo |
| `422` | O corpo não é um objeto JSON nem uma lista de objetos | Corrigir o envio |
| `500`, `503`, timeout ou sem conexão | Não dá para saber se gravou | Reenviar **o mesmo registro** depois (a fila `pending_retry` de vocês já faz isso) |

**4. Regras:**

- `command_id` **diferente para cada comando** e **igual nos reenvios** do mesmo comando. É assim que o reenvio não vira duplicata.
- `timestamp` em **milissegundos**.
- Se o G3 da zona estiver fora do ar, mandar para o G3 de outra zona também funciona: o registro chega aos 3 do mesmo jeito.

**5. Consultas para a regra de enchente:**

```
GET {G3_URL}/api/v1/metrics/max?zone_id=zona-sul-jf&metric_type=river_level_cm&window_minutes=10
GET {G3_URL}/api/v1/metrics/sum?zone_id=zona-sul-jf&metric_type=rain_gauge_mm&window_minutes=10
```

```json
{"zone_id": "zona-sul-jf", "metric_type": "river_level_cm", "agg": "max",
 "window_minutes": 10, "value": 430.0, "samples": 120}
```

Sem nenhuma leitura na janela, `value` vem `null` (zero seria uma leitura válida).

**6. Histórico de um atuador:** `GET {G3_URL}/api/v1/events?zone_id=zona-sul-jf&sensor_id=siren-zona-sul-jf-01` (filtre pelo `actuator_id`).

### 4.5 G8 — dashboard e Chaos Monkey

**1. Endereços.** Qualquer G3 responde por qualquer zona: `http://timeseries-db-south:8080`, `http://timeseries-db-north:8080` e `http://timeseries-db-center:8080` (nomes como proposta).

- De dentro do Docker (o servidor do dashboard), use esses nomes.
- Do navegador, os nomes não funcionam: use a rota do nginx (seção 4.3) ou uma porta publicada, combinando com o G6.

**2. O que chamar para cada parte do dashboard:**

| Parte | Rota |
|---|---|
| Mapa (última leitura de cada sensor) | `GET /api/v1/events/latest?zone_id=zona-sul-jf&metric_type=river_level_cm` |
| Painel de alertas | `GET /api/v1/events?zone_id=zona-sul-jf&status=CRITICAL_ALERT&minutes=60` |
| Gráfico de uma métrica | `GET /api/v1/events?zone_id=zona-sul-jf&metric_type=river_level_cm&minutes=30` |
| Indicadores (média, pico, …) | `GET /api/v1/metrics/avg?zone_id=zona-sul-jf&metric_type=river_level_cm&window_minutes=15` |
| Histórico de um atuador | `GET /api/v1/events?zone_id=zona-sul-jf&sensor_id=siren-zona-sul-jf-01` |
| Saúde de cada nó | `GET /health` em cada G3 |

Os itens das respostas são **os JSONs como chegaram**: leituras no formato do contrato (seção 4.2) ou registros do G7 (seção 4.4). A referência completa está na seção 5.

**3. Se um G3 não responder, pergunte a outro.** Os 3 têm os mesmos dados.

```python
import requests

G3_URLS = ["http://timeseries-db-south:8080", "http://timeseries-db-north:8080", "http://timeseries-db-center:8080"]

def g3_get(path, params=None):
    for base in G3_URLS:
        try:
            response = requests.get(base + path, params=params, timeout=2)
            if response.ok:
                return response.json()
        except requests.RequestException:
            pass  # este G3 está fora do ar: tenta o próximo
    raise RuntimeError("nenhum G3 respondeu")

latest = g3_get("/api/v1/events/latest", {"zone_id": "zona-sul-jf", "metric_type": "river_level_cm"})["items"]
```

Depois de uma queda, um G3 pode ficar alguns segundos sem as leituras mais recentes, até os brokers entregarem o que ficou guardado.

**4. Chaos Monkey:**

- `docker kill timeseries-db-south` derruba o G3 sul. O contêiner **não volta sozinho**: fica `Exited (137)`, porque o `restart: unless-stopped` não religa um contêiner morto por `docker kill`.
- Enquanto ele está fora, o norte e o centro respondem por todas as zonas, inclusive a sul.
- `docker start timeseries-db-south` religa o G3 sul. Em segundos ele recebe dos brokers tudo o que perdeu.
- Para mostrar na apresentação: chame `GET /health` e `GET /api/v1/integrity` (campo `checked`, o total de linhas) nos 3 G3 antes e depois. No fim, os 3 totais são iguais.

**5.** Se o G8 fizer o simulador de sensores, siga a seção 4.2.

**6.** A API aceita chamadas de qualquer origem (CORS liberado).

### 4.6 G1 e G5

- **G1** (Service Registry): nada. O registro no G1 é opcional e não foi feito.
- **G5**: nada. O G5 não conversa com o G3.

---

## 5. Referência da API

- **Base:** `http://<G3>:8080`.
- **Documentação interativa:** `http://<G3>:8080/docs`.
- **Tempos:** sempre em **milissegundos desde 1970 (UTC)**.
- **Respostas:** em JSON.

### `POST /api/v1/events` e `POST /api/v1/actuator-events`

As duas rotas fazem a mesma coisa: gravam. A segunda tem o nome que o G7 já usa.

- **Corpo:** um objeto JSON ou uma lista de objetos. Qualquer campo é aceito e guardado como veio.
- **`201`:** `{"stored": 2, "duplicates": 1}`. `stored` é quantos eram novos e `duplicates` quantos o G3 já tinha (mesmo `event_id`). A resposta só sai depois de gravado no disco, e os outros G3 recebem uma cópia logo depois.
- **`422`:** o corpo não é JSON, está vazio ou tem algum item que não é objeto.

### `GET /api/v1/events`: histórico

| Parâmetro | Obrigatório | Padrão | O que faz |
|---|---|---|---|
| `zone_id` | Sim | — | A zona |
| `metric_type` | Não | — | Só esta métrica |
| `sensor_id` | Não | — | Só este sensor (ou atuador) |
| `status` | Não | — | Só este status (ex.: `CRITICAL_ALERT`) |
| `minutes` | Não | `60` | Só os últimos N minutos (pelo `timestamp` da leitura) |
| `limit` | Não | `1000` | No máximo N itens (de 1 a 10000) |

Resposta, do mais novo para o mais antigo:

```json
{"items": [{"event_id": "evt-2", "zone_id": "zona-sul-jf", "metric_type": "river_level_cm", "value": 420.0, "...": "..."}], "count": 1}
```

### `GET /api/v1/events/latest`: última leitura de cada sensor

Parâmetros: `zone_id` (obrigatório) e `metric_type` (opcional). A resposta `{"items": [...]}` traz um item por `sensor_id`, em ordem alfabética.

### `GET /api/v1/metrics/{agg}`: uma conta sobre uma janela de tempo

| Parâmetro | Obrigatório | Padrão | O que faz |
|---|---|---|---|
| `{agg}` (no caminho) | Sim | — | `avg` (média), `sum` (soma), `min` (mínimo), `max` (máximo) ou `count` (contagem) |
| `zone_id` | Sim | — | A zona |
| `metric_type` | Sim | — | A métrica |
| `window_minutes` | Não | `15` | A janela: de "agora − N minutos" até agora, pelo relógio do G3 |

```json
{"zone_id": "zona-sul-jf", "metric_type": "rain_gauge_mm", "agg": "sum", "window_minutes": 10, "value": 42.5, "samples": 120}
```

`samples` é quantas leituras com `value` numérico entraram na conta. Sem nenhuma, `value` é `null`; só `count` devolve `0`.

### `GET /api/v1/integrity`: alguma linha foi alterada?

```json
{"ok": false, "quick_check": "ok", "checked": 4726, "corrupted": ["sim-6c7b0f-1"]}
```

| Campo | O que quer dizer |
|---|---|
| `ok` | `true` = nada alterado |
| `quick_check` | A checagem do próprio SQLite: `"ok"` = o arquivo do banco não está quebrado |
| `checked` | Quantas linhas foram conferidas (é o total de linhas do banco) |
| `corrupted` | Os `event_id` das linhas cuja impressão digital não bate mais (até 100) |

A checagem lê o banco inteiro na hora: cerca de 1 milhão de linhas a cada 10 s.

### `GET /health`: o G3 está bem?

```json
{"status": "ok", "db": "ok",
 "mqtt": {"broker-sul:1883": "connected", "broker-norte:1883": "connected", "broker-centro:1883": "disconnected"},
 "replication_pending": 0}
```

| Campo | O que quer dizer |
|---|---|
| `status`, `db` | `"ok"`, ou `"error"` se o banco falhar (aí a resposta é `503`) |
| `mqtt` | Cada broker que este G3 ouve (o primeiro é o da própria zona) e se está conectado. Um broker `disconnected` não para o G3. |
| `replication_pending` | Quantos registros recebidos por REST ainda não foram passados aos outros G3 |

---

## 6. Variáveis de ambiente

| Variável | Padrão | Para quê |
|---|---|---|
| `ZONE_ID` | `zona-sul-jf` | Zona deste nó. Entra no `client_id` do MQTT e no tópico de réplica. |
| `HTTP_PORT` | `8080` | Porta da API |
| `DB_PATH` | `/data/timeseries_fog.db` | Arquivo do banco (fica no volume) |
| `MQTT_HOST` | `localhost` | Os brokers, separados por vírgula, **com o da própria zona primeiro** (ex.: `broker-sul,broker-norte,broker-centro`). Aceita `host:porta`. Com um broker só, o G3 guarda só o que passa por ele. |
| `MQTT_PORT` | `1883` | A porta dos brokers que aparecem sem porta em `MQTT_HOST` |
| `MQTT_CLIENT_ID` | `g3-timeseries-{ZONE_ID}` | O nome do G3 nos brokers. Não pode mudar entre reinícios, e cada G3 precisa de um diferente. Normalmente não se mexe. |
| `MQTT_TOPICS` | `city/+/telemetry/+,city/+/alerts/+,g3/+/events` | Os tópicos assinados em cada broker |
| `RETENTION_HOURS` | `24` | As leituras mais velhas que isso são apagadas |
| `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING` ou `ERROR` |

---

## 7. Como conferir e demonstrar

Com o compose do projeto no ar (nomes da seção 4.3). Os G3 não publicam porta no computador, então as consultas abaixo rodam **de dentro** do contêiner, com o Python que já está na imagem.

**Conferir que está tudo de pé:**

```bash
# Os 3 G3 estão prontos? Devem aparecer como "healthy".
docker compose ps

# Cada G3 está ligado aos 3 brokers? Devem aparecer 3 linhas "Conectado a broker-…".
docker logs timeseries-db-south

# A saúde e o total de linhas (campo "checked") de um G3
docker exec timeseries-db-south python -c "import urllib.request; print(urllib.request.urlopen('http://localhost:8080/health').read().decode())"
docker exec timeseries-db-south python -c "import urllib.request; print(urllib.request.urlopen('http://localhost:8080/api/v1/integrity').read().decode())"
```

**Demonstração para a apresentação:**

1. **Réplica.** Depois que o G7 gravar um registro no G3 sul, ele aparece no G3 norte:

   ```bash
   docker exec timeseries-db-north python -c "import urllib.request; print(urllib.request.urlopen('http://localhost:8080/api/v1/events?zone_id=zona-sul-jf&sensor_id=siren-zona-sul-jf-01').read().decode())"
   ```

2. **Queda de um nó (Chaos Monkey).** Derrube o G3 sul e consulte a zona sul no G3 norte. Depois religue o sul e, em alguns segundos, os 3 G3 voltam a ter o mesmo `checked` no `/api/v1/integrity`.

   ```bash
   docker kill timeseries-db-south
   docker exec timeseries-db-north python -c "import urllib.request; print(urllib.request.urlopen('http://localhost:8080/api/v1/events/latest?zone_id=zona-sul-jf').read().decode())"
   docker start timeseries-db-south
   ```

3. **Adulteração.** Altere uma linha direto no arquivo do banco do G3 sul e peça a checagem: ela responde `"ok": false` e mostra a linha em `corrupted`.

   ```bash
   docker exec timeseries-db-south python -c "import sqlite3; c = sqlite3.connect('/data/timeseries_fog.db'); c.execute('UPDATE events SET value = 12345 WHERE rowid = (SELECT MIN(rowid) FROM events WHERE value IS NOT NULL)'); c.commit()"
   docker exec timeseries-db-south python -c "import urllib.request; print(urllib.request.urlopen('http://localhost:8080/api/v1/integrity').read().decode())"
   ```

   A linha continua marcada como adulterada depois da demonstração, então deixe esta parte por último.

---

## 8. Limites conhecidos

- **O G3 só recebe o que foi publicado depois da primeira vez que assinou os tópicos num broker.** Por isso os sensores precisam começar depois dos G3.
- **Dado malformado é guardado assim mesmo.** Uma leitura com o `timestamp` em segundos fica em 1970 e não aparece nas janelas de tempo.
- **Espaço:** cada nó guarda os dados da cidade inteira (3 vezes mais disco que um banco por zona), e cada broker guarda uma fila para cada G3 que estiver fora do ar (até `max_queued_messages`).
- **Broker da própria zona fora do ar:** o que chega por REST fica na fila (`replication_pending` no `/health`) até ele voltar.
- **Integridade:** a checagem detecta uma linha alterada, mas não uma linha apagada.
- **Desempenho medido fora do Docker:** cerca de 7.800 gravações por segundo; a checagem de integridade lê cerca de 1 milhão de linhas a cada 10 s.

---

## 9. Estrutura da pasta

| Caminho | Conteúdo |
|---|---|
| `README.md` | Este documento |
| `app/main.py` | Liga tudo: lê as variáveis, abre o banco, cria os ouvintes MQTT, a réplica, a faxina e a API (seção 3.1) |
| `app/mqtt_in.py` | Ouve os brokers, grava cada mensagem e publica a fila de réplica (seções 3.2 e 3.4) |
| `app/storage.py` | O banco: tabelas, gravação com lock, fila de réplica, consultas, faxina e integridade (seção 3.3) |
| `app/api.py` | As rotas REST (seção 5) |
| `requirements.txt` | As 3 bibliotecas que a imagem instala: `fastapi`, `uvicorn` e `paho-mqtt` |
| `Dockerfile` | A imagem do G3: dois estágios, sem pip, com um usuário sem privilégios |
| `.dockerignore` | O que fica fora da imagem |
| `.gitignore` | O que o git ignora (ambiente virtual do Python e arquivos de banco) |
| `mosquitto/mosquitto.conf` | A configuração de broker que o G3 precisa (seção 4.1) |
| `docker-compose.example.yml` | Exemplo com os 3 brokers e os 3 G3, para o G6 copiar e para testes (seção 4.3) |
