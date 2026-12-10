# Calango Agro: monitoramento climático com Prefect

Atividade 03 de Orquestração de Workflows. O projeto substitui o script do notebook do analista por dois pipelines no Prefect 3.7.6: um **coleta** o clima dos municípios da carteira em duas fontes, e o outro decide as **indenizações** e os alertas do dia.

As evidências da execução estão em [evidencias.pdf](evidencias.pdf).

## Como subir e executar

Requisitos: Docker Desktop aberto, portas 4200 e 5433 livres e uma API key ativa do [OpenWeatherMap](https://openweathermap.org/current).

```bash
# 1. Senhas dos bancos: copie o modelo e troque os valores (letras e números)
cp .env.example .env

# 2. Server do Prefect, bancos e work pool
docker compose -f docker-compose.scheduler.yml up -d --wait prefect-server auditoria
docker compose -f docker-compose.scheduler.yml up -d

# 3. Imagem dos workers, com o código dentro
docker compose -f docker-compose.worker.yml build

# 4. API key no Secret Block (o comando pede a chave e não a mostra)
docker compose -f docker-compose.worker.yml run --rm prefect-worker python criar_secret.py

# 5. Deployments, agendamento e Automation
docker compose -f docker-compose.worker.yml run --rm prefect-worker python deploy.py

# 6. Três workers
docker compose -f docker-compose.worker.yml up -d --scale prefect-worker=3

# 7. Primeira coleta, sem esperar as 06:00
docker compose -f docker-compose.worker.yml run --rm prefect-worker \
  prefect deployment run coleta-climatica/coleta-diaria --watch
```

A interface fica em <http://localhost:4200>. A indenização aparece em **Runs** alguns segundos depois da coleta.

O Secret também pode ser criado pela interface (**Blocks › + › Secret**), com o nome `openweathermap-api-key`.

**Mudou o código ou a carteira?** Eles ficam dentro da imagem: repita os passos 3, 5 e 6.

**Consultar o resultado de um dia:**

```bash
docker compose -f docker-compose.scheduler.yml exec auditoria psql -U calango -d calango_agro \
  -c "SELECT apolice, municipio, decisao, valor_indenizacao, motivo
      FROM decisao_vigente WHERE data_referencia = '2026-12-10' ORDER BY apolice"
```

**Rodar os testes das regras:**

```bash
docker compose -f docker-compose.worker.yml run --rm prefect-worker \
  bash -c "pip install -q pytest && pytest -q tests"
```

**Desligar:** primeiro os workers, depois o scheduler. Não use `-v`: ele apaga os bancos, inclusive a auditoria.

```bash
docker compose -f docker-compose.worker.yml down
docker compose -f docker-compose.scheduler.yml down
```

## Arquitetura

```mermaid
flowchart LR
    subgraph S[Scheduler]
        P[Prefect server<br/>+ Postgres]
        A[(Postgres<br/>auditoria)]
    end
    subgraph W[3 workers · pool calango-agro]
        C[coleta-climatica]
        I[indenizacao]
    end
    OM[Open-Meteo]
    OW[OpenWeatherMap]

    P -->|todo dia às 06:00| C
    C --> OM
    C --> OW
    C -->|dados por município| A
    C -.->|evento Completed| P
    P -->|Automation, com o id da coleta| I
    A -->|lê a coleta| I
    I -->|decisão por apólice| A
```

1. O agendamento dispara a **coleta** às 06:00 (`America/Sao_Paulo`).
2. A coleta reduz as 40 apólices a 20 municípios e cria, com `.map()`, uma task por município em cada fonte.
3. Cada município fica `ok`, `suspeito` (fontes diferem mais de 3 °C) ou `falha`. Tudo vai para a auditoria.
4. Com mais de 20% de falhas, a coleta termina como `Failed` e nada mais acontece.
5. Se terminar `Completed`, a **Automation** dispara a **indenização** e passa só o id da run da coleta. Com ele, a indenização lê os dados no banco.
6. Cada apólice recebe uma decisão: `indenizacao`, `alerta`, `conferencia_manual` ou `sem_acao`.

| Arquivo | Papel |
|---|---|
| `flows/coleta.py`, `flows/indenizacao.py` | Os dois pipelines (`@flow` e `@task`) |
| `flows/regras.py` | Regras de negócio, sem rede nem banco |
| `flows/fontes.py` | Chamadas às APIs, com erros sem URL |
| `flows/auditoria.py`, `sql/schema.sql` | Gravação e tabelas da auditoria |
| `deploy.py` | Deployments, agendamento e Automation |
| `criar_secret.py` | Grava a API key no Secret Block |

### Onde fica o resultado

Num Postgres próprio (`auditoria`), que qualquer worker acessa pela rede. Uma Variable não serviria, pelo limite de 5.000 caracteres, nem um arquivo, que ficaria preso a um container.

| Tabela | Conteúdo |
|---|---|
| `coleta` | Uma linha por coleta: data de referência, sucesso ou falha |
| `coleta_municipio` | Chuva, temperaturas, situação e a resposta original das APIs |
| `decisao_apolice` | Decisão, motivo, valor e os termos da apólice naquele dia |
| `decisao_vigente` (view) | A lista que vale para cada data, se houve mais de uma coleta no dia |

## Problemas e decisões

| Problema | Decisão | Por quê |
|---|---|---|
| **Não termina a tempo** | `.map()` por município, com 20 threads por run. Cada município é consultado uma única vez. | Chamada de API é quase só espera, então rodar em paralelo rende muito. O plano gratuito do OpenWeatherMap aceita 60 chamadas por minuto, por isso há um limite global (`rate_limit`): com 400 municípios a coleta deve levar cerca de 13 minutos (estimativa), sem bloqueio da chave. |
| **Um erro para tudo** | Até 3 novas tentativas por task. Se ainda falhar, o município é registrado como falha e a coleta segue. Acima de 20% de falhas, a coleta toda falha. | Falha pontual não pode travar a lista do dia; falha geral não pode virar uma lista errada. Erros como 401 não são repetidos, porque a resposta não mudaria. |
| **Dados perdidos** | Server com Postgres, três workers e reinício automático dos containers. Cada coleta busca 30 dias de chuva. | Se um worker cai, outro executa. Se tudo ficar desligado, as runs atrasadas rodam na volta e a janela de 30 dias recupera a chuva do período. |
| **Pagamento indevido** | Duas fontes: diferença acima de 3 °C manda o município para conferência manual. Dia sem valor de chuva é falha, nunca 0 mm. | Na dúvida, uma pessoa confere antes de pagar. A indenização também recusa uma coleta que não teve sucesso, mesmo se disparada à mão. |
| **Sem prova** | Auditoria em banco separado do Prefect, só com inserção: um trigger bloqueia `UPDATE` e `DELETE`. | Guarda o dado bruto, o motivo e os termos da apólice na data. Limpar o histórico do Prefect não apaga a prova. |
| **Chave exposta** | Secret Block, lido só na hora da chamada. O erro da API é refeito sem a URL. | A mensagem do `requests` inclui a URL com a chave. O código pode circular sem risco, e trocar a chave não exige novo build. |

## Limitações conhecidas

- A regra decide **o dia**, como pede o enunciado. Se a seca continuar, a mesma apólice aparece na lista do dia seguinte; antes de pagar, o financeiro precisa definir o intervalo mínimo entre indenizações.
- A conferência entre fontes usa a temperatura, não a chuva. Ela detecta estação com defeito geral, mas não um pluviômetro quebrado com termômetro bom.
- Server e bancos rodam numa máquina só. Os workers podem ir para outras, trocando `host.docker.internal` pelo IP do scheduler.
