import os
import json
import time
import math
import uuid
import sqlite3

from pathlib import Path
from datetime import datetime, timezone
from mensageria import conectar, FILA, DLQ

DEVICE_ID = "sensor-0571"
TOTAL_ESPERADO = 7

diretorio = Path(os.environ["RUN_DIR"])

db = sqlite3.connect(
    diretorio / "pipeline.sqlite3"
)

db.executescript("""
CREATE TABLE IF NOT EXISTS recebimentos (
    message_id TEXT PRIMARY KEY,
    event_id TEXT,
    payload TEXT,
    status TEXT,
    motivo TEXT,
    temperatura_c REAL,
    umidade_pct REAL
);

CREATE UNIQUE INDEX IF NOT EXISTS evento_valido_unico
ON recebimentos(event_id)
WHERE status = 'VALIDO';
""")


def contar_validos():
    return db.execute("""
        SELECT COUNT(*)
        FROM recebimentos
        WHERE status = 'VALIDO'
    """).fetchone()[0]


def contar_recebidos():
    return db.execute("""
        SELECT COUNT(*) FROM recebimentos
    """).fetchone()[0]


def validar(evento):
    if not isinstance(evento, dict):
        raise ValueError("Evento deve ser um objeto JSON")

    campos = [
        "event_id",
        "device_id",
        "timestamp",
        "temperatura_c",
        "umidade_pct"
    ]

    for campo in campos:
        if campo not in evento:
            raise ValueError(
                f"Campo obrigatorio ausente: {campo}"
            )

    event_id = str(uuid.UUID(evento["event_id"]))

    if evento["device_id"] != DEVICE_ID:
        raise ValueError("device_id incorreto")

    instante = datetime.fromisoformat(evento["timestamp"])

    if instante.tzinfo is None:
        raise ValueError("Timestamp sem fuso horario")

    for campo in ["temperatura_c", "umidade_pct"]:
        valor = evento[campo]

        if type(valor) not in (int, float):
            raise ValueError(f"Valor nao numerico: {campo}")

        if not math.isfinite(valor):
            raise ValueError(f"Valor invalido: {campo}")

    if not 0 <= evento["umidade_pct"] <= 100:
        raise ValueError("Umidade fora do intervalo permitido")

    return event_id


def processar(message_id, corpo):
    payload = corpo.decode("utf-8", errors="replace")

    # Verifica se a própria mensagem já foi recebida.
    recebimento = db.execute(
        """
        SELECT status FROM recebimentos
        WHERE message_id = ?
        """,
        (message_id,)
    ).fetchone()

    if recebimento:
        print(
            f"[PROCESSAMENTO] REENTREGA IGNORADA "
            f"message_id={message_id}"
        )
        return recebimento[0]

    antes = contar_validos()

    event_id = "-"
    motivo = ""
    temperatura = None
    umidade = None

    with db:
        try:
            evento = json.loads(payload)

            if isinstance(evento, dict):
                event_id = str(
                    evento.get("event_id", "-")
                )

            event_id = validar(evento)

        except (
            ValueError,
            TypeError,
            KeyError,
            AttributeError,
            OverflowError
        ) as erro:

            status = "INVALIDO"
            motivo = str(erro)

        else:
            existente = db.execute(
                """
                SELECT 1 FROM recebimentos
                WHERE event_id = ?
                AND status = 'VALIDO'
                """,
                (event_id,)
            ).fetchone()

            if existente:
                status = "DUPLICADO"
                motivo = "event_id ja processado"

            else:
                status = "VALIDO"
                temperatura = evento["temperatura_c"]
                umidade = evento["umidade_pct"]

        db.execute(
            """
            INSERT INTO recebimentos
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                message_id,
                event_id,
                payload,
                status,
                motivo,
                temperatura,
                umidade
            )
        )

    depois = contar_validos()

    print(
        f"[{datetime.now(timezone.utc).isoformat()}] "
        f"[PROCESSAMENTO] {status} "
        f"event_id={event_id} "
        f"validos_antes={antes} "
        f"validos_depois={depois} "
        f"motivo={motivo or '-'}",
        flush=True
    )

    return status


conexao, canal = conectar()

limite = time.monotonic() + 60

try:
    while (
        contar_recebidos() < TOTAL_ESPERADO
        and time.monotonic() < limite
    ):
        metodo, propriedades, corpo = canal.basic_get(
            queue=FILA,
            auto_ack=False
        )

        if metodo is None:
            time.sleep(1)
            continue

        if not propriedades.message_id:
            raise ValueError("Mensagem sem message_id")

        status = processar(
            propriedades.message_id,
            corpo
        )

        if status == "INVALIDO":
            # Rejeita e envia para a Dead-Letter Queue.
            canal.basic_reject(
                delivery_tag=metodo.delivery_tag,
                requeue=False
            )

            print(
                f"[DLQ] Evento invalido encaminhado "
                f"para {DLQ}",
                flush=True
            )

        else:
            # Confirma somente após salvar no banco.
            canal.basic_ack(
                delivery_tag=metodo.delivery_tag
            )

finally:
    conexao.close()


if contar_recebidos() != TOTAL_ESPERADO:
    raise SystemExit(
        "Processamento incompleto: "
        f"{contar_recebidos()} de 7 eventos"
    )

contagens = dict(db.execute("""
    SELECT status, COUNT(*)
    FROM recebimentos
    GROUP BY status
""").fetchall())

media_temp, media_umidade = db.execute("""
    SELECT AVG(temperatura_c), AVG(umidade_pct)
    FROM recebimentos
    WHERE status = 'VALIDO'
""").fetchone()

resumo = {
    "aluno_id": "aluno-0571",
    "device_id": DEVICE_ID,
    "execucao": os.environ["RUN_ID"],
    "total_recebidos": contar_recebidos(),
    "eventos_validos": contar_validos(),
    "eventos_duplicados": contagens.get("DUPLICADO", 0),
    "eventos_invalidos": contagens.get("INVALIDO", 0),
    "temperatura_media_c": round(media_temp, 2)
        if media_temp is not None else None,
    "umidade_media_pct": round(media_umidade, 2)
        if media_umidade is not None else None
}

print("[RESUMO FINAL]")
print(json.dumps(resumo, indent=4))

db.close()

if (
    resumo["eventos_validos"],
    resumo["eventos_duplicados"],
    resumo["eventos_invalidos"]
) != (5, 1, 1):
    raise SystemExit("Resultado diferente do esperado.")

(diretorio / "resumo_0571.json").write_text(
    json.dumps(resumo, indent=4),
    encoding="utf-8"
)
