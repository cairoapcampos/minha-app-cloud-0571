import json

from pathlib import Path
from flask import Flask, jsonify

app = Flask(__name__)

ARQUIVO = Path(__file__).with_name(
    "resumo_0571.json"
)


@app.route("/health", methods=["GET"])
def health():
    return jsonify({
        "status": "ok",
        "aluno_id": "aluno-0571"
    }), 200


@app.route("/iot/0571/resumo", methods=["GET"])
def resumo():
    if not ARQUIVO.exists():
        return jsonify({
            "erro": "Resumo ainda nao disponivel"
        }), 404

    with ARQUIVO.open(encoding="utf-8") as arquivo:
        dados = json.load(arquivo)

    return jsonify(dados), 200
