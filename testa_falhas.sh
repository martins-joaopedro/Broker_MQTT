#!/usr/bin/env bash
# Testes de resiliência do G2 (parte do T).
# Pré-requisito: docker compose up -d --build   (e esperar os mosquitto ficarem healthy)
# Uso: ./testa_falhas.sh
set -u
cd "$(dirname "$0")"

OK=0; FALHAS=0
passou() { echo "[PASSOU] $1"; OK=$((OK+1)); }
falhou() { echo "[FALHOU] $1"; FALHAS=$((FALHAS+1)); }

espera_saudavel() {   # $1=container  $2=timeout(s)
  local i=0
  while [ $i -lt "${2:-60}" ]; do
    [ "$(docker inspect -f '{{.State.Health.Status}}' "$1" 2>/dev/null)" = "healthy" ] && return 0
    sleep 1; i=$((i+1))
  done
  return 1
}

status_sensor() {     # lê o status retido do sensor no mosquitto-sul
  docker exec mosquitto-sul mosquitto_sub \
    -t 'city/zona-sul-jf/sensors/sensor-rio-01/status' -C 1 -W 3 2>/dev/null
}

espera_status() {     # $1=ONLINE|OFFLINE  $2=timeout(s)
  local i=0
  while [ $i -lt "$2" ]; do
    status_sensor | grep -q "\"$1\"" && return 0
    sleep 1; i=$((i+1))
  done
  return 1
}

# ------------------------------------------------------------------------------
echo "== 1. Mosquitto cai e volta: sessão persistente + mensagens pendentes =="
# cria a sessão persistente (assina e sai), publica com o assinante OFFLINE, reinicia o broker
docker exec mosquitto-sul mosquitto_sub -c -i teste-persist -t teste/persist -q 1 -W 2 >/dev/null 2>&1
MSG="persist-$(date +%s)"
docker exec mosquitto-sul mosquitto_pub -t teste/persist -q 1 -m "$MSG"
docker restart mosquitto-sul >/dev/null
if espera_saudavel mosquitto-sul 60; then
  passou "mosquitto-sul voltou saudável após restart"
else
  falhou "mosquitto-sul não voltou saudável em 60s"
fi
RECEBIDO=$(docker exec mosquitto-sul mosquitto_sub -c -i teste-persist -t teste/persist -q 1 -W 5 -C 1 2>/dev/null)
if [ "$RECEBIDO" = "$MSG" ]; then
  passou "mensagem enfileirada sobreviveu ao restart e foi entregue na reconexão"
else
  falhou "mensagem pendente perdida (recebido: '${RECEBIDO}')"
fi

# ------------------------------------------------------------------------------
echo "== 2. Serviço Python (g2-sul) cai: restart do contêiner =="
ANTES=$(docker inspect -f '{{.RestartCount}}' g2-sul)
docker kill g2-sul >/dev/null
REINICIOU=0
for _ in $(seq 1 30); do
  set -- $(docker inspect -f '{{.State.Running}} {{.RestartCount}}' g2-sul)
  if [ "$1" = "true" ] && [ "$2" -gt "$ANTES" ]; then REINICIOU=1; break; fi
  sleep 1
done
[ $REINICIOU -eq 1 ] && passou "g2-sul reiniciou sozinho após docker kill" \
                     || falhou "g2-sul não reiniciou em 30s"

# ------------------------------------------------------------------------------
echo "== 3. Sensor desconecta: Keep Alive e Last Will =="
docker compose --profile demo up -d sensor-vivo >/dev/null 2>&1
espera_status ONLINE 20 && passou "sensor publicou status ONLINE (retido)" \
                        || falhou "status ONLINE não apareceu"

docker kill sensor-vivo >/dev/null
espera_status OFFLINE 20 && passou "queda abrupta (kill) -> Last Will OFFLINE publicado" \
                         || falhou "Last Will não apareceu após kill"

docker compose --profile demo up -d sensor-vivo >/dev/null 2>&1
espera_status ONLINE 20 && passou "sensor reconectou e voltou a ONLINE" \
                        || falhou "sensor não voltou a ONLINE"

docker pause sensor-vivo >/dev/null
espera_status OFFLINE 30 && passou "sensor congelado (pause) -> Keep Alive estourou -> OFFLINE" \
                         || falhou "Keep Alive não detectou o sensor congelado em 30s"

docker unpause sensor-vivo >/dev/null
espera_status ONLINE 30 && passou "sensor reconectou sozinho após unpause" \
                        || falhou "sensor não reconectou após unpause"
docker compose --profile demo stop sensor-vivo >/dev/null 2>&1

# ------------------------------------------------------------------------------
echo "== 4. Comunicação entre regiões cai: bridge store-and-forward =="
REDE=$(docker network ls --format '{{.Name}}' | grep 'fog-backbone-net' | head -1)
rm -f /tmp/g2_norte.out /tmp/g2_sul.out
docker exec mosquitto-norte mosquitto_sub -t 'regional/#' -q 1 -C 1 -W 120 > /tmp/g2_norte.out 2>/dev/null &
PID_N=$!
docker exec mosquitto-sul mosquitto_sub -t 'city/+/alerts/#' -q 1 -C 1 -W 120 > /tmp/g2_sul.out 2>/dev/null &
PID_S=$!
sleep 2

docker network disconnect "$REDE" mosquitto-sul
echo "   (sul isolado do backbone; aguardando a bridge perceber a queda...)"
sleep 20

docker exec mosquitto-sul mosquitto_pub -t city/zona-sul-jf/alerts/critical -q 1 \
  -m '{"event_id":"evt-bridge-test","status":"CRITICAL_ALERT"}'
sleep 2

grep -q evt-bridge-test /tmp/g2_sul.out \
  && passou "região sul isolada continua funcionando localmente" \
  || falhou "região sul parou de funcionar isolada"
[ ! -s /tmp/g2_norte.out ] \
  && passou "norte não recebeu nada durante a partição (esperado)" \
  || falhou "norte recebeu durante a partição (a rede não foi cortada?)"

docker network connect "$REDE" mosquitto-sul
echo "   (link restabelecido; aguardando a bridge reenviar o alerta enfileirado...)"
for _ in $(seq 1 60); do
  grep -q evt-bridge-test /tmp/g2_norte.out && break
  sleep 1
done
grep -q evt-bridge-test /tmp/g2_norte.out \
  && passou "alerta enfileirado chegou ao norte após o restabelecimento (topic regional/sul/...)" \
  || falhou "alerta não chegou ao norte em 60s após o restabelecimento"
kill $PID_N $PID_S 2>/dev/null

# ------------------------------------------------------------------------------
echo
echo "Resultado: $OK passaram, $FALHAS falharam."
[ $FALHAS -eq 0 ] && echo "Tudo certo." || exit 1