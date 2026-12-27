import os
import pika

FILA = os.environ["FILA"]
DLQ = os.environ["DLQ"]


def conectar():
    credenciais = pika.PlainCredentials(
        os.environ["RABBITMQ_DEFAULT_USER"],
        os.environ["RABBITMQ_DEFAULT_PASS"]
    )

    conexao = pika.BlockingConnection(
        pika.ConnectionParameters(
            host="127.0.0.1",
            port=5672,
            credentials=credenciais
        )
    )

    canal = conexao.channel()

    # Fila destinada aos eventos inválidos.
    canal.queue_declare(
        queue=DLQ,
        durable=True
    )

    # Fila principal com encaminhamento para a DLQ.
    canal.queue_declare(
        queue=FILA,
        durable=True,
        arguments={
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": DLQ
        }
    )

    return conexao, canal
