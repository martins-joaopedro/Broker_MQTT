# Bridge A -> B. A abre a conexao e assina em B; so existe no broker A.
# O gerar_credenciais.py troca __BRIDGE_PASSWORD__ e grava bridge.conf (fora do git).

connection bridge-a-b
address mosquitto-b:1883
remote_clientid bridge-a-b
local_clientid bridge-a-b-local
remote_username bridge
remote_password __BRIDGE_PASSWORD__

# Sessao persistente em B: enquanto A estiver fora, B enfileira para a bridge o que casar com
# os topicos abaixo, e entrega quando A voltar (e o que permite conferir "a bridge esvaziou").
cleansession false
start_type automatic
restart_timeout 2 10
keepalive_interval 15
notifications false
bridge_protocol_version mqttv311

# Topicos explicitos, QoS 1. Nada de "# both": so o que o grupo combinou.
# Se o teste T5 mostrar laco (mensagem aparecendo mais de uma vez), troque estas linhas
# para "out" (A -> B apenas) e faca o retorno de B para A no failback manual.
topic city/+/alerts/critical both 1
topic entrega/# both 1
topic ack/# both 1
