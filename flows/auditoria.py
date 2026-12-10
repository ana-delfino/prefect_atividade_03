"""Banco de auditoria (Postgres), acessível a qualquer worker."""

import os

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb


def conectar():
    return psycopg.connect(os.environ["AUDITORIA_DB_URL"], connect_timeout=10, row_factory=dict_row)


# ON CONFLICT DO NOTHING: se a task for repetida, nada duplica nem é sobrescrito.

def gravar_coleta(coleta: dict, municipios: list[dict]) -> None:
    with conectar() as con, con.cursor() as cur:
        cur.execute(
            """INSERT INTO coleta
               (coleta_run_id, data_referencia, status, total_municipios, total_falhas)
               VALUES (%(coleta_run_id)s, %(data_referencia)s, %(status)s,
                       %(total_municipios)s, %(total_falhas)s)
               ON CONFLICT DO NOTHING""",
            coleta,
        )
        cur.executemany(
            """INSERT INTO coleta_municipio VALUES
               (%(coleta_run_id)s, %(municipio)s, %(uf)s, %(situacao)s, %(chuva_30d_mm)s,
                %(previsao_7d_mm)s, %(temp_open_meteo)s, %(temp_openweather)s,
                %(diferenca_temp)s, %(erro)s, %(resposta_bruta)s)
               ON CONFLICT DO NOTHING""",
            [
                m | {
                    "coleta_run_id": coleta["coleta_run_id"],
                    "resposta_bruta": Jsonb(m["resposta_bruta"]),
                }
                for m in municipios
            ],
        )


def buscar_coleta(coleta_run_id: str) -> dict | None:
    with conectar() as con:
        return con.execute(
            "SELECT * FROM coleta WHERE coleta_run_id = %s", (coleta_run_id,)
        ).fetchone()


def buscar_municipios(coleta_run_id: str) -> list[dict]:
    with conectar() as con:
        return con.execute(
            """SELECT municipio, uf, situacao, chuva_30d_mm, previsao_7d_mm, diferenca_temp, erro
               FROM coleta_municipio WHERE coleta_run_id = %s""",
            (coleta_run_id,),
        ).fetchall()


def gravar_decisoes(decisoes: list[dict]) -> None:
    with conectar() as con, con.cursor() as cur:
        cur.executemany(
            """INSERT INTO decisao_apolice
               (coleta_run_id, data_referencia, apolice, municipio, uf, cultura, decisao, motivo,
                limite_chuva_mm, valor_segurado, fator, chuva_30d_mm, previsao_7d_mm,
                valor_indenizacao, indenizacao_run_id)
               VALUES (%(coleta_run_id)s, %(data_referencia)s, %(apolice)s, %(municipio)s, %(uf)s,
                %(cultura)s, %(decisao)s, %(motivo)s, %(limite_chuva_mm)s, %(valor_segurado)s,
                %(fator)s, %(chuva_30d_mm)s, %(previsao_7d_mm)s, %(valor_indenizacao)s,
                %(indenizacao_run_id)s)
               ON CONFLICT DO NOTHING""",
            decisoes,
        )
