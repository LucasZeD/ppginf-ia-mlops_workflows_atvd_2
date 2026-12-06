# Atividade 02 — Airflow distribuído

O pipeline consulta `/users`, `/products` e `/carts` da FakeStore API em três tarefas independentes. Cada captura grava o JSON no PostgreSQL com chave composta por recurso, execução e ID de origem. Uma nova tentativa da mesma execução atualiza os registros da mesma chave. O XCom transporta o nome do recurso e a contagem da captura.

## 1. Iniciar os serviços e executar com três workers

Usar Docker Desktop em modo Linux, Docker Compose V2 e Python 3. Executar os comandos na pasta deste projeto. A conta local é `airflow` / `airflow`.

```powershell
docker compose up -d --wait postgres redis
docker compose up airflow-init
docker compose up -d --no-deps airflow-webserver airflow-scheduler flower
docker compose -f compose.yaml -f compose.fixo.yaml up -d --no-deps worker
docker compose ps
docker compose exec -T airflow-scheduler airflow dags list-import-errors
docker compose exec -T airflow-scheduler airflow dags unpause marketplace
docker compose exec -T airflow-scheduler airflow dags trigger marketplace -r validacao_fixa
```

Abrir o [Airflow](http://localhost:8082), selecionar `marketplace`, a execução `validacao_fixa` e a aba **Graph**. Aguardar cinco tarefas em `success`. Abrir o [Flower](http://localhost:5555) e contar três workers **Online**. A DAG é agendada para 06h em `America/Sao_Paulo`, com `catchup=False`. Ao ativá-la pela primeira vez, o Airflow pode iniciar também o último intervalo agendado.

## 2. Remover os workers fixos e variar a escala manualmente

Aguardar o término das execuções anteriores. Retirar o arquivo `compose.fixo.yaml` da linha de comando para escolher a quantidade via `--scale`.

```powershell
docker compose stop worker
docker compose ps -a worker
docker compose rm -f worker
docker compose ps -a worker
docker compose up -d --no-deps --scale worker=5 worker
docker compose ps
docker compose up -d --no-deps --scale worker=2 worker
docker compose ps
```

Conferir a coluna **Status** no Flower. A interface pode manter workers removidos no histórico com estado **Offline**. Comparar os serviços centrais antes e depois da redução por meio de `docker compose ps`.

## 3. Reproduzir o pico com escala automática

Iniciar com um worker e manter o controlador em execução em um terminal. Usar uma única instância do controlador e reservar os ajustes de escala para ela durante o ensaio.

```powershell
docker compose up -d --no-deps --scale worker=1 worker
python scripts/autoscale.py
```

Em outro terminal, disparar cinco execuções distintas por chamadas concorrentes à API do Airflow. Cada captura espera 20 segundos antes de consultar a FakeStore.

```powershell
python scripts/pico.py
```

Observar os estados `queued` e `running` no log do controlador e a quantidade de workers no Flower. Ao final, aguardar 30 segundos de ociosidade para reduzir a capacidade a uma réplica. Usar Ctrl+C no terminal do controlador para encerrar o monitoramento.

```powershell
docker compose exec -T postgres psql -U airflow -d airflow -c "SELECT run_id, recurso, count(*) FROM marketplace.captura GROUP BY 1, 2 ORDER BY 1, 2;"
```

## Política de escala

A cada três segundos, o controlador lê os metadados do Airflow no PostgreSQL. Cada worker tem um slot, então a soma de tarefas em `queued` e `running` determina o alvo entre um e cinco. Quando o alvo supera a capacidade atual, o controlador provisiona as réplicas. A redução só ocorre após 30 segundos sem tarefas em `queued`, `running`, `scheduled` ou `up_for_retry`.

O intervalo de ociosidade absorve transições entre tarefas. Se uma tarefa começar entre a consulta e a redução, a parada normal encaminha SIGTERM ao Celery e concede até cinco minutos para o encerramento. Cada captura tem limite de dois minutos. O controlador opera na máquina que tem acesso ao Docker e só altera o serviço `worker`.

Foram consideradas três alternativas.

- CPU como métrica tem resposta limitada nesta carga, porque as capturas passam parte do tempo esperando a API.
- O tamanho da fila Redis também permite detectar acúmulo, mas precisa ser combinado com o trabalho em andamento para decidir quando remover workers.
- Kubernetes com KEDA oferece controle declarativo de réplicas. O controlador local preserva o Docker Compose adotado no experimento e usa os estados do Airflow para decidir a redução.

Consultar a [documentação do Airflow 2.10.5](https://airflow.apache.org/docs/apache-airflow/2.10.5/howto/docker-compose/index.html), o [guia de workers do Celery](https://docs.celeryq.dev/en/stable/userguide/workers.html) e o [scaler Redis Lists do KEDA](https://keda.sh/docs/2.18/scalers/redis-lists/).

## Evidências de execução

### DAG e workers fixos

O Graph mostra as três capturas paralelas e as cinco tarefas concluídas com sucesso.

![Graph da execução fixa do Airflow com todas as tarefas em success](relatorio/evidencias/graph-fixo.png)

O Flower registrou os três workers da configuração fixa como online.

![Flower com três workers online](relatorio/evidencias/flower-3.png)

### Escala manual

O terminal mostra cinco workers antes da redução e dois depois dela, com os serviços centrais em execução.

![Docker Compose antes e depois da redução de cinco para dois workers](relatorio/evidencias/terminal-manual.png)

### Escala automática

Durante o pico, o Flower mostrou cinco workers online, cada um com uma tarefa ativa.

![Flower com cinco workers online durante o pico](relatorio/evidencias/flower-pico.png)

O log registra a expansão de um para cinco workers e a volta para um após o período de ociosidade.

![Log do controlador com expansão de um para três, de três para cinco e redução de cinco para um worker](relatorio/evidencias/terminal-auto.png)

As evidências do ensaio estão no [relatório em PDF](relatorio.pdf) e os registros originais em [relatorio/evidencias](relatorio/evidencias).

## Compilar o relatório

Usar uma instalação do TeX Live com pdfLaTeX e os pacotes requeridos pela classe REIC (SBC 2025). Executar na raiz da atividade.

```powershell
Push-Location relatorio
pdflatex -interaction=nonstopmode -halt-on-error relatorio.tex
pdflatex -interaction=nonstopmode -halt-on-error relatorio.tex
Copy-Item -LiteralPath relatorio.pdf -Destination ../relatorio.pdf
Pop-Location
```
