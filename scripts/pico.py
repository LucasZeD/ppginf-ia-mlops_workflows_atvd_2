import base64
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from urllib.request import Request, urlopen

BASE = "http://localhost:8082/api/v1/dags/marketplace"
AUTH = "Basic " + base64.b64encode(b"airflow:airflow").decode()


def api(caminho, dados=None, metodo=None):
    corpo = json.dumps(dados).encode() if dados is not None else None
    requisicao = Request(BASE + caminho, data=corpo, method=metodo,
                         headers={"Authorization": AUTH, "Content-Type": "application/json"})
    with urlopen(requisicao, timeout=30) as resposta:
        return json.load(resposta)


def disparar(run_id):
    # Registrar uma execução independente com a espera aplicada a cada captura.
    resultado = api("/dagRuns", {"dag_run_id": run_id, "conf": {"atraso_segundos": 20}})
    print(f"{run_id} {resultado['state']}", flush=True)


if __name__ == "__main__":
    prefixo = datetime.now(timezone.utc).strftime("pico_%Y%m%dT%H%M%S_%f")
    runs = [f"{prefixo}_{numero}" for numero in range(1, 6)]
    print(f"Lote {prefixo}", flush=True)
    with ThreadPoolExecutor(max_workers=5) as executor:
        list(executor.map(disparar, runs))

    # Consultar os estados finais e registrar falhas com código de saída diferente de zero.
    for _ in range(120):
        estados = [api(f"/dagRuns/{run_id}")["state"] for run_id in runs]
        if all(estado in {"success", "failed"} for estado in estados):
            for run_id, estado in zip(runs, estados):
                tarefas = api(f"/dagRuns/{run_id}/taskInstances")["task_instances"]
                detalhes = ", ".join(f"{t['task_id']}={t['state']}" for t in tarefas)
                print(f"{run_id} {estado} | {detalhes}", flush=True)
            sys.exit(0 if all(estado == "success" for estado in estados) else 1)
        time.sleep(3)
    sys.exit("Tempo limite de observação excedido.")

