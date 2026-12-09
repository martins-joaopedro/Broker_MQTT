# Grupo 7 — Complex Event Processing (CEP) & Controlador de Atuadores

**Disciplina:** Sistemas Distribuídos (DCC064) — UFJF  
**Projeto:** SmartCity-FogNet  
**Porta do Serviço (gRPC):** `50054`  
**Linguagem:** Python 3.11+

---

## 1. Visão Geral

Este repositório contém a implementação base (**~75% do módulo**) do **Grupo 7**, responsável pelo processamento concorrente de eventos climáticos/ambientais em tempo real (**CEP**) e pelo acionamento síncrono e confirmado de **atuadores** (sirenes de evacuação e cancelas de tráfego).

Nesta etapa, o sistema funciona **de forma autônoma e local**, utilizando substitutos (*mocks*) para os serviços externos dos outros grupos (Broker MQTT do G2, Quórum do G5 e Timeseries Storage do G3). Isso permite testar toda a lógica de concorrência, janelas deslizantes em *event-time*, regras de desastre, idempotência e retentativas com confirmação (*ACK/Retry*) antes da integração no `docker-compose` mestre.

---

## 2. Estrutura de Arquivos e O Que Cada Um Faz

```text
grupo7/
├── src/
│   ├── cep_engine.py       # Janelas por zona/métrica, regras 1 e 2, cooldown e estados
│   ├── workers.py          # Dispatcher por hash(zone_id), filas limitadas e worker pool
│   ├── integrations.py     # Mocks/adaptadores locais para G5(Quórum),Atuadores(ACK) e G3(Storage)
│   └── main.py             # Ponto de entrada, orquestração do fluxo, simulação, graceful shutdown
└── README.md               # Esta documentação
```

### `src/cep_engine.py`
É o **motor de regras** do sistema. Ele corrige limitações de uma abordagem ingênua global (que misturaria bairros e usaria o relógio local da máquina):
* **`Reading` e `AlertEvent`:** Estruturas de dados (*dataclasses*) que representam uma leitura validada e um alerta pronto para ser disparado.
* **`FloodSirenRule` (Regra 1 — Alagamento):** Avalia simultaneamente o nível do rio e o volume de chuva acumulada nos últimos 10 minutos para acionar a sirene da zona.
* **`TunnelFloodGateRule` (Regra 2 — Túnel):** Avalia o sensor de água no túnel para fechar a cancela automática imediatamente.
* **`ComplexEventProcessor`:**
  * Valida o formato e os tipos dos eventos recebidos (`validate_event`).
  * Mantém **janelas deslizantes separadas por `zone_id` e por `metric_type`**.
  * Usa ***event-time*** (o `timestamp` vindo do próprio evento) e mantém um *watermark* (maior timestamp já visto na zona) para limpar leituras antigas e tolerar eventos levemente fora de ordem (`allowed_lateness_ms`).
  * Implementa **máquina de estados do atuador** (`IDLE` $\rightarrow$ `PENDING` $\rightarrow$ `ACTIVE` ou `FAILED`), **cooldown** (evita disparos repetidos em sequência) e **idempotência** via `alert_id` determinístico.

### `src/workers.py`
É a camada de **concorrência e isolamento de memória**:
* **`ZoneWorkerPool`:** Cria $N$ filas limitadas (`queue.Queue(maxsize=...)`) e $N$ *threads* trabalhadoras (`cep-worker-0`, `cep-worker-1`, ...).
* **Particionamento por `zone_id`:** O método `_worker_index_for_zone` usa um hash determinístico sobre o `zone_id` para garantir que **todos os eventos de uma mesma zona caiam sempre na mesma fila e no mesmo worker**.
  * *Vantagem:* Preserva a ordem temporal por zona e elimina condições de corrida dentro das janelas sem precisar travar o sistema inteiro com `Lock` global.
* **Backpressure:** Se os workers ficarem sobrecarregados, a fila atinge `queue_maxsize` e `enqueue_event` bloqueia/recusa com log em vez de consumir toda a RAM do contêiner.
* **Execução dentro de cada worker (_worker_loop):** Retira o próximo evento da fila (ordem FIFO) e entrega para sua instância do `ComplexEventProcessor` validar, atualizar a janela de 10 minutos e avaliar as regras.
* **Graceful Shutdown (`stop`):** Ao receber sinal de parada (SIGTERM/SIGINT), o método stop() bloqueia novas entradas, aguarda os workers drenarem o que já estava nas filas (até um timeout) e encerra as threads com segurança.

### `src/integrations.py`
Contém as **camadas de comunicação externa** (atualmente implementadas como *mocks* locais para desenvolvimento independente):
* **`MockQuorumClient` (Simula o Grupo 5):** Simula a chamada `WriteAlert` de replicação por quórum com latência e taxa de falha configuráveis. Implementa a política de segurança (`allow_bypass_on_failure=True`): se o quórum falhar ou der *timeout*, a sirene ainda é acionada com `quorum_committed=False` (priorizando disponibilidade/vidas sobre consistência estrita — trade-off do Teorema CAP).
* **`ActuatorControllerWithAck` (Controlador de Atuadores):** Implementa o padrão *Request-Reply* com `command_id` único, *timeout* por tentativa (`ack_timeout_s`) e retentativas com **backoff exponencial** (`max_retries`, `base_backoff_s`).
* **`LocalStateRecorder` (Simula o Grupo 3):** Registra em memória as mudanças de estado dos atuadores e possui uma fila local (`pending_retry`) para segurar registros caso o banco de séries temporais fique temporariamente indisponível.

### `src/main.py`
É o **orquestrador principal**:
* **`build_pipeline`:** Conecta o `ZoneWorkerPool` ao fluxo completo de reação (`handle_alert`: Quórum $\rightarrow$ Atuador com ACK $\rightarrow$ Atualização de estado no CEP $\rightarrow$ Gravação no Storage).
* **`run_local_simulation`:** Registra tratamento de sinais do sistema operacional (`SIGTERM` e `SIGINT`) e injeta uma bateria de eventos simulados (chuva + rio alto, evento duplicado para testar cooldown/idempotência, água no túnel e evento malformado).

---

## 3. Métricas Escolhidas e de Onde Foram Tiradas

Todas as métricas, unidades e limiares utilizados no código foram extraídos diretamente da **Especificação Geral do Projeto**, do **Descritivo do Grupo 7** e do **Planejamento de Integração (`PLANEJAMENTO.md`)**:

| Métrica / Parâmetro | Nome no Código (`metric_type` / var) | Valor Padrão | Fonte / Justificativa |
| :--- | :--- | :--- | :--- |
| **Nível do Rio** | `river_level_cm` | Limiar: `> 400.0` (`cm`) | **Especificação Geral (Seção 2.1)** e **Descritivo do G7 (Regra 1)**: `Nível do Rio > 4.0m` ($400\text{ cm}$). |
| **Chuva (Pluviômetro)** | `rain_gauge_mm` | Limiar: `> 40.0` (`mm/h`) | **Descritivo do G7 (Regra 1)** (`Chuva > 40mm/h nos últimos 10 min`) + **Seção 4 do `PLANEJAMENTO.md`**: cada leitura traz os `mm` acumulados; na janela de $10\text{ min}$ ($\frac{1}{6}$ de hora), multiplica-se a soma por $6$ para obter a taxa horária em $\text{mm/h}$. |
| **Água no Túnel** | `tunnel_water_detected` | Disparo: `>= 1.0` (`bool`) | **Descritivo do G7 (Regra 2)** (`Sensor de Água no Túnel = TRUE`) + **Seção 4, item 2 do `PLANEJAMENTO.md`** (padronizado como `1.0` ou `0.0`, unidade `"bool"`). |
| **Janela Deslizante** | `window_minutes` | `10` minutos ($600.000\text{ ms}$) | **Descritivo do G7 (Seção 1 e código de exemplo)**: janela móvel de 10 minutos. |
| **Tolerância a Atraso** | `allowed_lateness_ms` | `15.000` ms ($15\text{ s}$) | **Boas práticas de CEP em *event-time*** (`PLANEJAMENTO.md`, Seção 2.C): permite absorver eventos que chegam fora de ordem pela rede sem descartá-los prematuramente. |
| **Cooldown do Atuador** | `cooldown_seconds` | `30` s (prod: `60` s) | **Seção 2.C do `PLANEJAMENTO.md`**: impede que o mesmo atuador fique sendo reacionado continuamente durante o mesmo episódio de chuva. |
| **Timeout e Retries ACK** | `ack_timeout_s` / `max_retries` | `0.4` s / `3` tentativas | **Seção 2.D do `PLANEJAMENTO.md`**: entrega *at-least-once* com backoff exponencial até receber confirmação do atuador. |
| **Zonas Padronizadas** | `zone_id` | `zona-{norte,sul,centro}-jf` | **Contrato JSON (Seção 2.1)** e **Seção 4, item 3 do `PLANEJAMENTO.md`**. |

---

## 4. O Que Falta Para a Integração (Os 25% Restantes)

Para sair do ambiente local simulado e rodar integrado no `docker-compose` mestre com os demais grupos:

1. **Consumidor MQTT Real (Grupo 2):** Substituir o loop estático de eventos do `main.py` por um cliente `paho-mqtt` conectado ao broker da zona (`city/{zona}/telemetry/+`) com `QoS 1`, `client_id` fixo, `clean_session=False` e reconexão automática com *backoff*.
2. **Atuador Real / Simulador via MQTT:** Trocar o método simulado `_send_and_wait_ack` em `integrations.py` por publicação real em `city/{zona}/actuators/{id}` e assinatura de confirmação em `city/{zona}/actuators/{id}/ack` (além de publicar status com `retain=True` em `city/{zona}/actuators/{id}/status`).
3. **Cliente gRPC Real do Quórum (Grupo 5):** Gerar os stubs Python a partir de `smartcity.proto` / `quorum_replication.proto` e substituir `MockQuorumClient` por uma chamada gRPC real (`WriteAlert`) na porta `50053`, tratando redirecionamento caso a resposta aponte outro `leader_id`.
4. **Cliente HTTP/gRPC Real do Storage (Grupo 3):** Substituir/estender `LocalStateRecorder` para enviar o histórico de estado ao serviço do Grupo 3 na porta `8080`, mantendo o fallback local caso o G3 caia.
5. **Servidor gRPC do Grupo 7 (Porta `50054` para o Grupo 8):** Criar `proto/cep_actuators.proto` (no pacote `smartcity.cep`) e subir um servidor gRPC *thread-safe* expondo `Health`, `ListActuators`, `GetActuatorStatus`, `ListRecentAlerts` e `StreamActuatorEvents` para o Dashboard (G8).
6. **Service Discovery (Grupo 1):** Adicionar registro e *heartbeat* periódico na porta `8500` com fallback automático para variáveis de ambiente.
7. **Empacotamento Docker:** Criar `requirements.txt`, `.env.example` e `Dockerfile` *multi-stage* (usuário não-root, escutando em `0.0.0.0:50054`) e registrar o serviço nas redes `zone-{zona}-net` e `fog-backbone-net` do Grupo 6.

---

## 5. Guia de Modificação Pós-Integração (Onde Mexer em Cada Arquivo)

Quando os serviços dos outros grupos estiverem disponíveis, siga este mapa de alterações:

### 1. `src/cep_engine.py` — **Praticamente NENHUMA alteração necessária**
* Este arquivo é **100% independente de rede e protocolos**.
* **O que mexer (apenas se o contrato mudar):**
  * Se o Grupo 8 ou Grupo 2 definirem outro nome para a métrica do túnel ou outra unidade para chuva, altere apenas os nomes das strings em `FloodSirenRule.evaluate` (`"river_level_cm"`, `"rain_gauge_mm"`) e `TunnelFloodGateRule.evaluate` (`"tunnel_water_detected"`).
  * Se quiser expor a lista de estados atuais (`self.actuator_states`) para a API gRPC da porta `50054`, adicione um `threading.Lock` ao ler `actuator_states` a partir da thread do servidor gRPC.

### 2. `src/workers.py` — **Praticamente NENHUMA alteração necessária**
* A fila particionada por `zone_id` e o desligamento limpo já estão prontos para receber eventos de qualquer fonte.
* **O que mexer:** Apenas ler `num_workers` e `queue_maxsize` a partir de variáveis de ambiente (`NUM_WORKERS`, `QUEUE_MAXSIZE`) ao instanciar `ZoneWorkerPool`.

### 3. `src/integrations.py` — **Principal ponto de substituição**
* **`MockQuorumClient` $\rightarrow$ `GrpcQuorumClient`:**
  * Trocar o `time.sleep` e o `random.random()` pela chamada ao stub gRPC gerado (`stub.WriteAlert(...)`), mantendo exatamente a mesma assinatura do método `write_alert_with_quorum(alert)` e a mesma lógica de *bypass* de segurança (`allow_bypass_on_failure`).
* **`ActuatorControllerWithAck._send_and_wait_ack`:**
  * Manter intacto o loop de *retry* e *backoff* de `execute_confirmed_command`.
  * Alterar **apenas** o método interno `_send_and_wait_ack`: publicar o JSON com `command_id` no tópico MQTT `city/{zone_id}/actuators/{actuator_id}` e aguardar em um `threading.Event` (indexado por `command_id`) até que o callback MQTT do tópico `.../ack` sinalize a chegada da confirmação dentro de `ack_timeout_s`.
* **`LocalStateRecorder` $\rightarrow$ `G3HttpStateRecorder`:**
  * Manter a estrutura de fila `pending_retry` (ela garante resiliência se o G3 reiniciar durante testes de caos), mas trocar `self.records.append(payload)` por um `requests.post(f"{G3_URL}/api/v1/actuator-events", json=payload, timeout=2.0)`.

### 4. `src/main.py` — **Substituir a simulação pelos servidores reais**
* **Remover** a função `run_local_simulation()` e a lista fixa `events = [...]`.
* **Adicionar** no lugar:
  1. Leitura das variáveis de ambiente (`ZONE_ID`, `MQTT_HOST`, `MQTT_PORT`, `G5_ADDR`, `G3_URL`, `GRPC_PORT`, etc.).
  2. Inicialização do servidor gRPC na porta `50054` (em *thread* separada ou *ThreadPoolExecutor*).
  3. Inicialização do cliente `paho-mqtt` cujo callback `on_message` faz `json.loads(msg.payload)` e chama `pool.enqueue_event(event)`.
  4. No `_graceful_exit`, encerrar também o cliente MQTT e o servidor gRPC além do `pool.stop()`.

---

## 6. O Que Pode Ser Apagado Após a Integração?

Nenhum arquivo inteiro precisa ser jogado fora — a estrutura modular foi desenhada para ser **evoluída no lugar**. Porém, dentro dos arquivos existentes, **você deve apagar**:

1. **Em `src/main.py`:**
   * A função `run_local_simulation()` e os eventos fictícios (`evt-001` a `evt-bad`). Esse cenário deve ser movido para um script de teste automatizado (ex.: `tests/cenario_enchente.py`) e não ficar no ponto de entrada de produção.
2. **Em `src/integrations.py`:**
   * A classe `MockQuorumClient` (após substituí-la pelo cliente gRPC real do Grupo 5, ou movê-la para a pasta `tests/` para testes unitários).
   * Os parâmetros `sim_actuator_fail_rate` e `simulate_storage_down`, além dos `random.random()` usados apenas para simular falhas artificiais em memória.

---

## 7. Como Executar Localmente Agora

Não é necessária nenhuma biblioteca externa para rodar esta versão base (usa apenas a biblioteca padrão do Python 3.11+):

```bash
cd grupo7/src
python main.py
```

### O que esperar na saída do terminal:
1. O evento de chuva (`evt-001`) e o evento de nível do rio (`evt-002`) na `zona-sul-jf` ativam a **Regra 1**, disparando a sirene (`siren-zona-sul-jf-01`), passando pelo mock de quórum, tentando confirmação (`ACK` com eventuais retentativas) e gravando no mock do G3.
2. O evento repetido (`evt-003`) na mesma zona é **ignorado** pela proteção de idempotência e cooldown.
3. O evento de água no túnel (`evt-004`) na `zona-centro-jf` é processado em paralelo e aciona o fechamento da cancela (`gate-zona-centro-jf-tunnel-01`).
4. O evento malformado (`evt-bad`) é descartado com aviso (`[CEP SKIP]`) sem interromper nenhum worker.