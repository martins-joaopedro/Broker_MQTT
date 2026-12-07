# Runbook de failover do G2 (por zona)

Dono: T. Vale para cada zona (norte, sul, centro); os exemplos usam **sul**.

## 1. Visão geral

```
produtores / consumidores ──> mqtt-g2 (proxy HAProxy, :1883) ──> mosquitto-a  (principal)
                                                             └─> mosquitto-b  (backup)
```

- Só o **proxy** é o ponto de entrada. A e B não são alcançáveis fora da rede da zona.
- Contêineres: `mosquitto-a-sul`, `mosquitto-b-sul`, `mqtt-g2-sul`, `g2-sul`, `g2-tools-sul` (ferramentas, perfil `test`).
- IPs propostos (a confirmar com o G6): proxy `.20`, A `.21`, B `.22` na rede da zona.

## 2. Ver o estado

```bash
docker compose -f compose.g2.yml ps                                           # saúde dos contêineres
docker exec mqtt-g2-sul wget -qO- "http://127.0.0.1:8404/stats;csv"           # estado do proxy (CSV)
docker exec mqtt-g2-sul wget -qO- http://127.0.0.1:8404/health                # saúde do próprio proxy
```

No CSV, procure as linhas `mqtt_g2,a` e `mqtt_g2,b`: `status` (UP/DOWN), `bck` (1 = backup),
`scur` (conexões abertas agora) e `stot` (total). Quem tem `scur` > 0 está atendendo.

## 3. O que acontece sozinho quando A cai

1. O proxy testa cada broker a cada 3 s (`inter 3s`) e marca DOWN após 2 falhas: cerca de **6 s**.
2. Ao marcar A como DOWN, derruba as conexões dele (`on-marked-down shutdown-sessions`).
3. Os clientes reconectam pelo mesmo endereço e caem em B (a espera do paho vai de 1 s a 30 s).
4. Mensagens novas passam a ser aceitas por B.

**O que NÃO é garantido pelo broker:**

- A sessão persistente de um cliente fica no broker onde ele estava. Em B nasce uma sessão nova; as filas de A e B **não se fundem**.
- Um `docker kill` perde o que o Mosquitto recebeu desde o último autosave (`autosave_interval`, hoje 30 s).
- Por isso a garantia ponta a ponta vem do **outbox do produtor + ACK de aplicação + deduplicação por `event_id`**.

## 4. Quando A volta (failback)

- **Padrão do proxy (`backup`): failback automático para conexões novas.** As conexões que já estão em B continuam em B.
  Isso pode deixar a zona em estado misto (parte dos clientes em A, parte em B) até as conexões antigas caírem.
- **O esboço recomenda não fazer failback automático.** Para isso, faça a **troca controlada de papéis** (abaixo).

### Troca controlada de papéis (B vira o principal)

Pré-checagens:

1. A e B saudáveis (`docker compose ps`) e o proxy marcando os dois como UP.
2. Pendências encaminhadas: confira com o I se a bridge B→A já esvaziou a fila.
3. Os consumidores processaram o que precisavam (sem backlog).

Passos:

1. Em `proxy/haproxy.cfg`, mova a palavra `backup` de B para A:
   ```
   server a mosquitto-a:1883 check backup
   server b mosquitto-b:1883 check
   ```
2. Recarregue o proxy da zona: `docker compose -f compose.g2.yml kill -s HUP mqtt-g2-sul`.
   Se não recarregar, use `docker compose -f compose.g2.yml restart mqtt-g2-sul` (derruba as conexões; os clientes reconectam).
3. Confirme no CSV que B tem `bck=0` e A `bck=1`.

Atenção: o `haproxy.cfg` é **compartilhado pelas 3 zonas**. Para trocar só uma zona, use uma cópia do arquivo para ela.

## 5. A e B caem

- Nada retém mensagens: a publicação falha de imediato. Só o **outbox durável do produtor** guarda os eventos.
- Religue os dois: `docker start mosquitto-a-sul mosquitto-b-sul`. O proxy os marca UP em cerca de 4 s.
- Os produtores esvaziam o outbox; os consumidores deduplicam por `event_id`.

## 6. Demonstração e Chaos Monkey

- Os brokers têm `restart: unless-stopped`: um `docker kill` é desfeito pelo Docker em segundos. Se A voltar antes de o proxy
  marcá-lo como DOWN (~6 s), não há failover visível; as conexões caem e reconectam em A. É o comportamento correto, mas não demonstra B.
- Para demonstrar o failover:
  ```bash
  docker update --restart=no mosquitto-a-sul && docker kill mosquitto-a-sul
  # ... demonstração ...
  docker update --restart=unless-stopped mosquitto-a-sul && docker start mosquitto-a-sul
  ```
- `docker pause` também serve: o proxy detecta pelo health check e derruba as conexões ao marcar DOWN.
- Combine com o G8 os nomes dos contêineres que o Chaos Monkey pode derrubar.
- **Nunca** use `docker compose down -v` antes da demonstração: apaga os volumes (persistência).

## 7. Sintomas e causas prováveis

| Sintoma | Causa provável |
|---|---|
| Mosquitto `unhealthy` | O usuário `healthcheck` não existe, ou a ACL não permite escrever em `healthcheck/#` |
| Proxy com `backend ... has no server available` | A e B fora do ar, ou o alias `mosquitto-a`/`mosquitto-b` não resolve (contêiner fora da rede da zona) |
| `mosquitto_pub` recusado pelo proxy | Usuário ou senha incorretos (ver `.env`), ou ACL |
| Failover não aparece no teste | O Docker religou A rápido demais: use `docker update --restart=no` antes |
| O G2 não conecta | `MQTT_USERNAME`/`MQTT_PASSWORD` ainda não são lidos pelo `broker.py` (tarefa do J) |

## 8. Teste automatizado

`python testa_failover.py` (com `docker compose -f compose.g2.yml --profile test up -d`). Ele derruba e religa os brokers.
Variáveis: `ZONA`, `RTO_MAX`, `TESTE_BRIDGE=1` (inclui a bridge B→A, depende do trabalho do I), `TEST_USER`/`TEST_PASSWORD`.
