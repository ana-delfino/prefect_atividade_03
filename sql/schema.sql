-- Auditoria: cada coleta é uma "foto" do dia, identificada pela data de referência.
-- Refazer a coleta cria outra foto; nada é sobrescrito.

CREATE TABLE coleta (
    coleta_run_id     uuid PRIMARY KEY,          -- id da run no Prefect
    data_referencia   date NOT NULL,
    status            text NOT NULL CHECK (status IN ('sucesso', 'falha')),
    total_municipios  int  NOT NULL,
    total_falhas      int  NOT NULL,
    gravada_em        timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ON coleta (data_referencia);

CREATE TABLE coleta_municipio (
    coleta_run_id      uuid REFERENCES coleta,
    municipio          text,
    uf                 text,
    situacao           text NOT NULL CHECK (situacao IN ('ok', 'suspeito', 'falha')),
    chuva_30d_mm       numeric(8,2),
    previsao_7d_mm     numeric(8,2),
    temp_open_meteo    numeric(5,2),
    temp_openweather   numeric(5,2),
    diferenca_temp     numeric(5,2),
    erro               text,
    resposta_bruta     jsonb,                    -- o que as APIs devolveram
    PRIMARY KEY (coleta_run_id, municipio, uf)
);

CREATE TABLE decisao_apolice (
    coleta_run_id    uuid REFERENCES coleta,
    data_referencia  date NOT NULL,
    apolice          text,
    municipio        text NOT NULL,
    uf               text NOT NULL,
    cultura          text NOT NULL,
    decisao          text NOT NULL CHECK (decisao IN
                       ('indenizacao', 'alerta', 'conferencia_manual', 'sem_acao')),
    motivo           text NOT NULL,
    limite_chuva_mm  numeric(8,2) NOT NULL,
    valor_segurado   numeric(14,2) NOT NULL,
    fator            numeric(5,4) NOT NULL,
    chuva_30d_mm     numeric(8,2),
    previsao_7d_mm   numeric(8,2),
    valor_indenizacao numeric(14,2) NOT NULL,
    indenizacao_run_id uuid NOT NULL,
    gravada_em       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (coleta_run_id, apolice)
);
CREATE INDEX ON decisao_apolice (data_referencia);

-- Só inserção: um registro de auditoria não pode ser alterado nem apagado.
CREATE FUNCTION bloquear_alteracao() RETURNS trigger LANGUAGE plpgsql AS
$$ BEGIN RAISE EXCEPTION 'Auditoria: % não permitido em %', TG_OP, TG_TABLE_NAME; END $$;

CREATE TRIGGER somente_insercao BEFORE UPDATE OR DELETE ON coleta
    FOR EACH ROW EXECUTE FUNCTION bloquear_alteracao();
CREATE TRIGGER somente_insercao BEFORE UPDATE OR DELETE ON coleta_municipio
    FOR EACH ROW EXECUTE FUNCTION bloquear_alteracao();
CREATE TRIGGER somente_insercao BEFORE UPDATE OR DELETE ON decisao_apolice
    FOR EACH ROW EXECUTE FUNCTION bloquear_alteracao();

-- A lista que vale para cada data: a da última coleta já decidida.
CREATE VIEW decisao_vigente AS
SELECT d.* FROM decisao_apolice d
WHERE d.coleta_run_id = (
    SELECT c.coleta_run_id FROM coleta c
    WHERE c.data_referencia = d.data_referencia
      AND EXISTS (SELECT 1 FROM decisao_apolice x WHERE x.coleta_run_id = c.coleta_run_id)
    ORDER BY c.gravada_em DESC LIMIT 1);
