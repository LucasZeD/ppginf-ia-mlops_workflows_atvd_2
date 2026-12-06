import json
import subprocess
import time
from datetime import datetime
from pathlib import Path

PROJETO = Path(__file__).resolve().parents[1]
INTERVALO = 3
OCIOSIDADE = 30


def compose(*args):
    return subprocess.check_output(
        ["docker", "compose", *args], cwd=PROJETO, text=True, timeout=360
    ).strip()


def registrar(mensagem):
    print(f"{datetime.now().astimezone().isoformat(timespec='seconds')} {mensagem}", flush=True)


def medir():
    # Contar tarefas despachadas e em execução na fonte usada pelo scheduler.
    sql = """
        SELECT count(*) FILTER (WHERE state = 'queued'),
               count(*) FILTER (WHERE state = 'running'),
               count(*) FILTER (WHERE state IN ('scheduled', 'up_for_retry'))
        FROM task_instance
        WHERE dag_id = 'marketplace'
    """
    estados = compose("exec", "-T", "postgres", "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
                      "-U", "airflow", "-d", "airflow", "-c", sql)
    fila, rodando, pendentes = map(int, estados.split("|"))
    containers = compose("ps", "--status", "running", "--format", "json", "worker")
    workers = sum(1 for linha in containers.splitlines() if json.loads(linha))
    return fila, rodando, pendentes, workers


def controlar():
    ocioso_desde = None
    ultima_medicao = None
    while True:
        try:
            medicao = medir()
            fila, rodando, pendentes, workers = medicao
            if medicao != ultima_medicao:
                registrar(f"fila={fila} executando={rodando} pendentes={pendentes} workers={workers}")
                ultima_medicao = medicao

            # Provisionar um slot por tarefa despachada, limitado a cinco réplicas.
            alvo = min(5, max(1, fila + rodando))
            if fila + rodando + pendentes:
                ocioso_desde = None
            elif ocioso_desde is None:
                ocioso_desde = time.monotonic()

            # Reduzir após 30 segundos sem trabalho e deixar o Celery drenar no SIGTERM.
            pode_reduzir = ocioso_desde is not None and time.monotonic() - ocioso_desde >= OCIOSIDADE
            if alvo > workers or (alvo < workers and pode_reduzir):
                compose("up", "-d", "--no-deps", "--scale", f"worker={alvo}", "worker")
                registrar(f"escala {workers} -> {alvo}")
        except (subprocess.SubprocessError, ValueError, OSError) as erro:
            # Manter a capacidade atual quando a coleta da métrica falhar.
            ocioso_desde = None
            registrar(f"falha no ciclo: {erro}")
        time.sleep(INTERVALO)


if __name__ == "__main__":
    try:
        controlar()
    except KeyboardInterrupt:
        registrar("controlador encerrado")

