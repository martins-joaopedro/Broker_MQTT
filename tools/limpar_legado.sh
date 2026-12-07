#!/usr/bin/env bash
# R11: remove do repositorio o que sobrou da arquitetura antiga (EMQX, HAProxy por cluster,
# bridges entre zonas, broker anonimo). Por padrao so MOSTRA o que faria; use --aplicar.
#
# ATENCAO: docker-compose.yml e haproxy-*.cfg sao substituidos por compose.g2.yml e
# proxy/haproxy.cfg (parte do T). Aplique so depois que o T subir o compose novo.
set -euo pipefail

ARQUIVOS=(
  docker-compose.yml                       # x-emqx, 9 nos EMQX, 3 HAProxy por cluster
  haproxy/haproxy-norte.cfg haproxy/haproxy-sul.cfg haproxy/haproxy-centro.cfg
  haproxy-norte.cfg haproxy-sul.cfg haproxy-centro.cfg
  mosquitto.conf                           # conf antigo da raiz (os novos ficam em mosquitto/a e b)
  mosquitto-norte.conf mosquitto-sul.conf mosquitto-centro.conf   # bridges entre zonas
)

aplicar=0
[[ "${1:-}" == "--aplicar" ]] && aplicar=1

for f in "${ARQUIVOS[@]}"; do
  [[ -e "$f" ]] || continue
  if (( aplicar )); then git rm -q "$f" && echo "removido: $f"; else echo "removeria: $f"; fi
done

echo "--- referencias que sobraram (revise a mao) ---"
grep -rnIE "emqx|EMQX|smartcity/#" \
  --exclude-dir=.git --exclude-dir=tests --exclude-dir=docs --exclude=limpar_legado.sh . || echo "nenhuma"
(( aplicar )) || echo "(simulacao: rode com --aplicar para remover)"
