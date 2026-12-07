# Perguntas ao G6 (D1) — proxy, endereços e redes do G2

Responsável: T. Cada item tem a proposta do G2 para o G6 só confirmar ou corrigir.

| # | Pergunta | Proposta do G2 |
|---|---|---|
| 1 | **Quem fornece o proxy TCP com failover**: o G6 ou o G2? | O G2 entrega `proxy/haproxy.cfg` (A principal, B backup). Se o G6 oferecer o proxy, descartamos o nosso e passamos a ele a regra |
| 2 | **Endereço estável por zona** | `mqtt-g2:1883` dentro da rede da zona (alias do proxy); `mqtt-g2-<zona>` como nome do serviço, usado na backbone |
| 3 | **IPs** (o G6 reservou `.20` para o broker) | `.20` = proxy (o endereço que os outros grupos usam), `.21` = A, `.22` = B, na rede da zona. IP do proxy na `fog-backbone-net`: o G6 define |
| 4 | **Rede do bairro Centro** | Provisório `zone-center-net` `172.24.0.0/16` (o G6 ainda não definiu) |
| 5 | **Alcance** | A e B só na rede da zona; só o proxy na `fog-backbone-net`. Os outros grupos nunca falam com A ou B |
| 6 | **Health check do proxy** | No nível MQTT (envia CONNECT, espera qualquer CONNACK). Se o G6 usar um proxy próprio: pedir o mesmo, porque um check TCP puro não detecta um broker travado |
| 7 | **Política de failback** | Padrão do `backup`: automático para conexões novas. O esboço recomenda não fazer failback: decidir com o G6 se a troca de papéis é manual (runbook) |
| 8 | **Integração do compose** | O G6 inclui `compose.g2.yml`, apaga o bloco `networks:` (usa as próprias redes) e remove as portas publicadas no host |
| 9 | **Chaos Monkey (G8)** | Quais contêineres ele pode derrubar e por qual comando (`kill`, `stop`, `pause`). Com `restart: unless-stopped`, um `kill` é desfeito em segundos |
| 10 | **Nomes dos contêineres** | `mosquitto-a-<zona>`, `mosquitto-b-<zona>`, `mqtt-g2-<zona>`, `g2-<zona>`. Pode colidir com nomes de outros grupos? |
