#!/usr/bin/env python3
"""Gera acl, passwd e bridge.conf do par Mosquitto A/B (tarefas C2 e C6).

Os mesmos arquivos servem as 3 zonas (norte, sul, centro): cada zona monta
mosquitto/a/* no seu broker A e mosquitto/b/* no seu broker B.

Uso:
    python mosquitto/gerar_credenciais.py            # senhas aleatorias (credenciais.env fica fora do git)
    python mosquitto/gerar_credenciais.py --dev      # senha = nome do usuario (so laboratorio, pode ir pro git)
    python mosquitto/gerar_credenciais.py --rotacionar
"""
import argparse
import base64
import hashlib
import os
import re
import secrets
import shutil
import subprocess
from pathlib import Path

RAIZ = Path(__file__).resolve().parent
ZONAS = ("norte", "sul", "centro")

# Unicos topicos que a bridge A<->B replica (decisao do grupo, secao 9 do plano)
BRIDGE_TOPICOS = ("city/+/alerts/critical", "entrega/#", "ack/#")


# ---------------------------------------------------------------- ACL
def usuarios(zonas=ZONAS, sensores=5, atuadores=1):
    """{usuario: [(permissao, filtro), ...]}  -  tabela da secao 4 do plano."""
    u = {
        "healthcheck": [("read", "$SYS/broker/uptime")],
        "bridge": [(p, t) for t in BRIDGE_TOPICOS for p in ("read", "write")],
        "consumidor-g3": [("read", "entrega/#")],
        "consumidor-g8": [("read", "entrega/#")],
        "consumidor-g7": [
            ("write", "city/+/actuators/+"),  # comando; NAO casa com .../ack (um nivel a mais)
            ("read", "entrega/#"),
            ("read", "city/+/actuators/+/ack"),
        ],
    }
    for z in zonas:
        for n in range(1, sensores + 1):
            sid = f"sensor-rio-{z}-{n}"  # usuario = sensor_id
            u[sid] = [
                ("write", f"city/{z}/telemetry/#"),
                ("write", f"city/{z}/alerts/#"),
                ("write", f"city/{z}/status/{sid}"),
                ("read", f"ack/{z}/{sid}"),
            ]
        u[f"g2-{z}"] = [
            ("write", "entrega/#"),
            ("write", "ack/#"),
            ("write", "dlq/#"),
            ("read", f"city/{z}/telemetry/+"),
            ("read", f"city/{z}/alerts/+"),
        ]
        for n in range(1, atuadores + 1):
            aid = f"sirene-{z}-{n}"
            u[f"atuador-{aid}"] = [
                ("read", f"city/{z}/actuators/{aid}"),
                ("write", f"city/{z}/actuators/{aid}/ack"),
            ]
    return u


def gerar_acl(u):
    linhas = ["# GERADO por gerar_credenciais.py. Nao edite a mao.",
              "# Sem 'topic' generico: o que nao esta aqui e negado.", ""]
    for usuario, regras in u.items():
        linhas.append(f"user {usuario}")
        linhas += [f"topic {perm} {filtro}" for perm, filtro in regras]
        linhas.append("")
    return "\n".join(linhas)


# ---------------------------------------------------------------- senhas
def nome_var(usuario):
    return "CRED_" + re.sub(r"\W", "_", usuario).upper()


def ler_credenciais(caminho):
    if not caminho.exists():
        return {}
    pares = (l.strip().split("=", 1) for l in caminho.read_text().splitlines() if "=" in l)
    return {k: v for k, v in pares}


def definir_senhas(nomes, existentes, dev, rotacionar):
    senhas = {}
    for usuario in nomes:
        var = nome_var(usuario)
        if dev:
            senhas[usuario] = usuario
        elif var in existentes and not rotacionar:
            senhas[usuario] = existentes[var]
        else:
            senhas[usuario] = secrets.token_urlsafe(18)
    return senhas


def hash_pbkdf2(senha):
    """Formato do mosquitto_passwd 2.x: $7$<iteracoes>$<salt>$<hash> (PBKDF2-HMAC-SHA512)."""
    salt = os.urandom(12)
    dk = hashlib.pbkdf2_hmac("sha512", senha.encode(), salt, 101)
    return "$7$101$" + base64.b64encode(salt).decode() + "$" + base64.b64encode(dk).decode()


def escrever_passwd(senhas, destino):
    """Prefere o mosquitto_passwd oficial (local ou via docker); cai para Python."""
    destino.write_text("".join(f"{u}:{s}\n" for u, s in senhas.items()))
    try:
        if shutil.which("mosquitto_passwd"):
            subprocess.run(["mosquitto_passwd", "-U", str(destino)], check=True, capture_output=True)
            return "mosquitto_passwd"
        if shutil.which("docker"):
            subprocess.run(
                ["docker", "run", "--rm", "-v", f"{destino.parent}:/w", "eclipse-mosquitto:2.0",
                 "mosquitto_passwd", "-U", f"/w/{destino.name}"],
                check=True, capture_output=True)
            return "docker (eclipse-mosquitto:2.0)"
    except (subprocess.CalledProcessError, OSError):
        pass
    destino.write_text("".join(f"{u}:{hash_pbkdf2(s)}\n" for u, s in senhas.items()))
    return "python (PBKDF2 proprio: confira com T4 que o broker aceita)"


# ---------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--sensores", type=int, default=5, help="sensores por zona")
    ap.add_argument("--atuadores", type=int, default=1, help="atuadores (sirenes) por zona")
    ap.add_argument("--dev", action="store_true", help="senha = nome do usuario (so laboratorio)")
    ap.add_argument("--rotacionar", action="store_true", help="gera senhas novas")
    args = ap.parse_args()

    u = usuarios(sensores=args.sensores, atuadores=args.atuadores)
    cred_arquivo = RAIZ / "credenciais.env"
    senhas = definir_senhas(u, ler_credenciais(cred_arquivo), args.dev, args.rotacionar)

    acl = gerar_acl(u)
    for lado in ("a", "b"):
        (RAIZ / lado / "acl").write_text(acl)
    como = escrever_passwd(senhas, RAIZ / "a" / "passwd")
    shutil.copyfile(RAIZ / "a" / "passwd", RAIZ / "b" / "passwd")

    cred_arquivo.write_text("".join(f"{nome_var(n)}={s}\n" for n, s in senhas.items()))

    modelo = (RAIZ / "a" / "conf.d" / "bridge.conf.tpl").read_text()
    (RAIZ / "a" / "conf.d" / "bridge.conf").write_text(modelo.replace("__BRIDGE_PASSWORD__", senhas["bridge"]))

    for arq in (RAIZ / "a" / "acl", RAIZ / "a" / "passwd", RAIZ / "b" / "acl", RAIZ / "b" / "passwd",
                RAIZ / "a" / "conf.d" / "bridge.conf"):
        arq.chmod(0o644)  # o broker roda como outro usuario dentro do container
    print(f"{len(u)} usuarios | passwd via {como} | senhas em {cred_arquivo.name}"
          f"{' (modo dev: senha = usuario)' if args.dev else ''}")


if __name__ == "__main__":
    main()
