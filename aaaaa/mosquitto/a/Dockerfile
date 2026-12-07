# A configuracao fica DENTRO da imagem (nada de bind mount da pasta do repositorio):
# o eclipse-mosquitto roda como root e troca o dono de /mosquitto ao iniciar, o que quebrava o git
# nos arquivos montados do host.
FROM eclipse-mosquitto:2.0
COPY mosquitto.conf /mosquitto/config/mosquitto.conf
COPY conf.d/ /mosquitto/config/conf.d/
