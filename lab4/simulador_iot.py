import json
import time
import uuid
import random
import pika

from datetime import datetime, timezone
from mensageria import conectar, FILA

DEVICE_ID = "sensor-0571"


def gerar_evento():
    return {
        "event_id": str(uuid.uuid4()),
        "device_id": DEVICE_ID,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "temperatura_c": round(random.uniform(18.0, 42.0), 2),
        "umidade_pct": round(random.uniform(30.0, 85.0), 1)
    }


conexao, canal = conectar()

# Confirmação da publicação pelo RabbitMQ.
canal.confirm_delivery()


def publicar(evento, tipo):
    mensagem = json.dumps(evento)
    message_id = str(uuid.uuid4())

    canal.basic_publish(
        exchange="",
        routing_key=FILA,
        body=mensagem.encode("utf-8"),
        mandatory=True,
        properties=pika.BasicProperties(
            message_id=message_id,
            content_type="application/json",
            delivery_mode=2
        )
    )

    print(
        f"[{datetime.now(timezone.utc).isoformat()}] "
        f"[INGESTAO] {tipo} "
        f"message_id={message_id} "
        f"{mensagem}",
        flush=True
    )


primeiro_evento = None

# Cinco eventos válidos.
for i in range(5):
    evento = gerar_evento()

    if i == 0:
        primeiro_evento = evento.copy()

    publicar(evento, "VALIDO")
    time.sleep(1)

# Evento duplicado: mesmo event_id.
publicar(primeiro_evento, "DUPLICADO")

# Evento inválido: ausência de um campo obrigatório.
evento_invalido = gerar_evento()
del evento_invalido["temperatura_c"]

publicar(evento_invalido, "INVALIDO")

print("[INGESTAO] Total de eventos publicados: 7")

conexao.close()
