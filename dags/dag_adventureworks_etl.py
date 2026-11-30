from datetime import datetime, timedelta
import os

import pandas as pd
import pyodbc
from sqlalchemy import create_engine

from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.operators.python import PythonOperator


ARQUIVO_EXTRACAO = "/tmp/vendas_extraidas.pkl"
ARQUIVO_TRANSFORMACAO = "/tmp/vendas_transformadas.pkl"
DATA_INICIAL_PADRAO = "1900-01-01 00:00:00.000"

STATUS_VAZIO = "VAZIO"
STATUS_SUCESSO = "SUCESSO"

TOLERANCIA_RECEITA = 5.00

MESES_PT = [
    "Janeiro", "Fevereiro", "Março", "Abril", "Maio", "Junho",
    "Julho", "Agosto", "Setembro", "Outubro", "Novembro", "Dezembro",
]
DIAS_PT = [
    "Segunda-feira", "Terça-feira", "Quarta-feira", "Quinta-feira",
    "Sexta-feira", "Sábado", "Domingo",
]


def conectar_dw():
    conn = BaseHook.get_connection("postgres_dw")
    url = f"postgresql+psycopg2://{conn.login}:{conn.password}@{conn.host}:{conn.port}/{conn.schema}"
    return create_engine(url)


def conectar_oltp():
    conn = BaseHook.get_connection("mssql_oltp")
    string_conexao = (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={conn.host},{conn.port};"
        f"DATABASE={conn.schema};"
        f"UID={conn.login};"
        f"PWD={conn.password};"
        "TrustServerCertificate=yes;"
    )
    return pyodbc.connect(string_conexao)


def executar_sql(dw_engine, sql):
    with dw_engine.begin() as conn:
        resultado = conn.exec_driver_sql(sql)
        return resultado.rowcount


def sincronizar_dimensao(dw_engine, df, tabela_dw, coluna_chave, colunas):
    tabela_temp = f"{tabela_dw}_temp"
    colunas_atributo = [col for col in colunas if col != coluna_chave]
    nomes_colunas = ", ".join(colunas)
    colunas_stage = ", ".join(f"t.{col}" for col in colunas)
    atribuicoes = ", ".join(f"{col} = t.{col}" for col in colunas_atributo)
    houve_mudanca = " OR ".join(f"d.{col} IS DISTINCT FROM t.{col}" for col in colunas_atributo)

    df.to_sql(tabela_temp, dw_engine, schema="stage", if_exists="replace", index=False)

    sql_update = f"""
        UPDATE dw.{tabela_dw} d
        SET {atribuicoes}
        FROM stage.{tabela_temp} t
        WHERE d.{coluna_chave} = t.{coluna_chave}
          AND ({houve_mudanca});
    """
    sql_insert = f"""
        INSERT INTO dw.{tabela_dw} ({nomes_colunas})
        SELECT {colunas_stage}
        FROM stage.{tabela_temp} t
        WHERE NOT EXISTS (
            SELECT 1
            FROM dw.{tabela_dw} d
            WHERE d.{coluna_chave} = t.{coluna_chave}
        );
    """

    with dw_engine.begin() as conn:
        atualizados = conn.exec_driver_sql(sql_update).rowcount
        inseridos = conn.exec_driver_sql(sql_insert).rowcount

    print(f"{tabela_dw}: {len(df)} lido(s) na origem, {inseridos} novo(s), {atualizados} atualizado(s).")


def remover_arquivos_temporarios():
    for caminho in (ARQUIVO_EXTRACAO, ARQUIVO_TRANSFORMACAO):
        if os.path.exists(caminho):
            os.remove(caminho)


def carregar_dim_produto(oltp_conn, dw_engine):
    sql = """
        SELECT
            p.ProductID AS bk_produto_id,
            p.Name AS nome_produto,
            p.ProductNumber AS codigo_produto,
            p.Color AS cor,
            ISNULL(s.Name, 'Sem Subcategoria') AS nome_subcategoria,
            ISNULL(c.Name, 'Sem Categoria') AS nome_categoria
        FROM Production.Product p
        LEFT JOIN Production.ProductSubcategory s ON p.ProductSubcategoryID = s.ProductSubcategoryID
        LEFT JOIN Production.ProductCategory c ON s.ProductCategoryID = c.ProductCategoryID
    """
    df = pd.read_sql(sql, oltp_conn)
    colunas = ["bk_produto_id", "nome_produto", "codigo_produto", "cor", "nome_subcategoria", "nome_categoria"]
    sincronizar_dimensao(dw_engine, df, "dim_produto", "bk_produto_id", colunas)


def carregar_dim_cliente(oltp_conn, dw_engine):
    sql = """
        SELECT
            c.CustomerID AS bk_cliente_id,
            ISNULL(p.FirstName + ' ' + p.LastName, ISNULL(s.Name, 'Cliente Desconhecido')) AS nome_cliente,
            CASE WHEN c.StoreID IS NOT NULL THEN 'Store' ELSE 'Individual' END AS tipo_cliente
        FROM Sales.Customer c
        LEFT JOIN Person.Person p ON c.PersonID = p.BusinessEntityID
        LEFT JOIN Sales.Store s ON c.StoreID = s.BusinessEntityID
    """
    df = pd.read_sql(sql, oltp_conn)
    colunas = ["bk_cliente_id", "nome_cliente", "tipo_cliente"]
    sincronizar_dimensao(dw_engine, df, "dim_cliente", "bk_cliente_id", colunas)


def carregar_dim_territorio(oltp_conn, dw_engine):
    sql = """
        SELECT
            TerritoryID AS bk_territorio_id,
            Name AS nome_regiao,
            CountryRegionCode AS codigo_pais,
            [Group] AS grupo_continente
        FROM Sales.SalesTerritory
    """
    df = pd.read_sql(sql, oltp_conn)
    colunas = ["bk_territorio_id", "nome_regiao", "codigo_pais", "grupo_continente"]
    sincronizar_dimensao(dw_engine, df, "dim_territorio", "bk_territorio_id", colunas)


def carregar_dim_vendedor(oltp_conn, dw_engine):
    sql = """
        SELECT
            sp.BusinessEntityID AS bk_vendedor_id,
            p.FirstName + ' ' + p.LastName AS nome_vendedor,
            e.JobTitle AS cargo
        FROM Sales.SalesPerson sp
        INNER JOIN HumanResources.Employee e ON sp.BusinessEntityID = e.BusinessEntityID
        INNER JOIN Person.Person p ON sp.BusinessEntityID = p.BusinessEntityID
    """
    df = pd.read_sql(sql, oltp_conn)
    colunas = ["bk_vendedor_id", "nome_vendedor", "cargo"]
    sincronizar_dimensao(dw_engine, df, "dim_vendedor", "bk_vendedor_id", colunas)


def carregar_dim_canal(dw_engine):
    sql = """
        INSERT INTO dw.dim_canal (sk_canal, nome_canal)
        VALUES (1, 'Online'), (2, 'Presencial')
        ON CONFLICT (sk_canal) DO NOTHING;
    """
    executar_sql(dw_engine, sql)


def atualizar_dim_tempo(dw_engine, df_vendas):
    datas_unicas = pd.to_datetime(df_vendas["OrderDate"]).dt.date.unique()
    registros_tempo = [
        {
            "sk_tempo": int(data.strftime("%Y%m%d")),
            "data_completa": data,
            "ano": data.year,
            "trimestre": (data.month - 1) // 3 + 1,
            "mes": data.month,
            "nome_mes": MESES_PT[data.month - 1],
            "dia": data.day,
            "dia_semana": DIAS_PT[data.weekday()],
        }
        for data in datas_unicas
    ]

    if not registros_tempo:
        return

    df_tempo = pd.DataFrame(registros_tempo)
    df_tempo.to_sql("dim_tempo_temp", dw_engine, schema="stage", if_exists="replace", index=False)

    sql = """
        INSERT INTO dw.dim_tempo (sk_tempo, data_completa, ano, trimestre, mes, nome_mes, dia, dia_semana)
        SELECT sk_tempo, data_completa, ano, trimestre, mes, nome_mes, dia, dia_semana
        FROM stage.dim_tempo_temp
        ON CONFLICT (sk_tempo) DO NOTHING;
    """
    novos = executar_sql(dw_engine, sql)
    print(f"dim_tempo: {len(df_tempo)} data(s) nas vendas extraídas, {novos} nova(s) inserida(s).")


def vincular_chaves_dimensoes(dw_engine, df_vendas):
    dim_produto = pd.read_sql("SELECT sk_produto, bk_produto_id FROM dw.dim_produto", dw_engine)
    dim_cliente = pd.read_sql("SELECT sk_cliente, bk_cliente_id FROM dw.dim_cliente", dw_engine)
    dim_territorio = pd.read_sql("SELECT sk_territorio, bk_territorio_id FROM dw.dim_territorio", dw_engine)
    dim_vendedor = pd.read_sql("SELECT sk_vendedor, bk_vendedor_id FROM dw.dim_vendedor", dw_engine)

    df_vendas["sk_tempo"] = pd.to_datetime(df_vendas["OrderDate"]).dt.strftime("%Y%m%d").astype(int)
    df_vendas["SalesPersonID"] = pd.to_numeric(df_vendas["SalesPersonID"], errors="coerce").astype("Int64")
    dim_vendedor["bk_vendedor_id"] = pd.to_numeric(dim_vendedor["bk_vendedor_id"], errors="coerce").astype("Int64")

    df_vendas = df_vendas.merge(dim_produto, left_on="ProductID", right_on="bk_produto_id", how="left")
    df_vendas = df_vendas.merge(dim_cliente, left_on="CustomerID", right_on="bk_cliente_id", how="left")
    df_vendas = df_vendas.merge(dim_territorio, left_on="TerritoryID", right_on="bk_territorio_id", how="left")
    df_vendas = df_vendas.merge(dim_vendedor, left_on="SalesPersonID", right_on="bk_vendedor_id", how="left")

    print(
        "Linhas sem chave de dimensão: "
        f"produto={int(df_vendas['sk_produto'].isna().sum())}, "
        f"cliente={int(df_vendas['sk_cliente'].isna().sum())}, "
        f"território={int(df_vendas['sk_territorio'].isna().sum())}, "
        f"vendedor={int(df_vendas['sk_vendedor'].isna().sum())} (esperado: vendas online não têm vendedor)."
    )
    return df_vendas


def calcular_metricas_e_formatar_fato(df_vendas):
    df_vendas["sk_canal"] = df_vendas["OnlineOrderFlag"].apply(lambda flag: 1 if flag == 1 else 2)
    df_vendas["valor_desconto_total"] = (df_vendas["UnitPrice"] * df_vendas["OrderQty"]) * df_vendas["UnitPriceDiscount"]

    df_vendas["valor_receita_liquida"] = df_vendas["LineTotal"]

    subtotal_seguro = df_vendas["SubTotal"].replace(0, 1)
    df_vendas["valor_frete_rateado"] = ((df_vendas["LineTotal"] / subtotal_seguro) * df_vendas["Freight"]).round(2)

    mapa_colunas = {
        "sk_tempo": "sk_tempo",
        "sk_produto": "sk_produto",
        "sk_cliente": "sk_cliente",
        "sk_territorio": "sk_territorio",
        "sk_vendedor": "sk_vendedor",
        "sk_canal": "sk_canal",
        "SalesOrderID": "bk_pedidoid",
        "SalesOrderDetailID": "bk_itemid",
        "ModifiedDate": "data_modificacao",
        "OrderQty": "quantidade",
        "UnitPrice": "preco_unitario",
        "UnitPriceDiscount": "desconto_unitario",
        "LineTotal": "valor_subtotal",
        "valor_desconto_total": "valor_desconto_total",
        "valor_receita_liquida": "valor_receita_liquida",
        "valor_frete_rateado": "valor_frete_rateado",
    }

    return df_vendas[list(mapa_colunas.keys())].rename(columns=mapa_colunas)


def sincronizar_dimensoes(**kwargs):
    print("Iniciando sincronização das dimensões (OLTP -> Stage -> DW)...")
    dw_engine = conectar_dw()
    executar_sql(dw_engine, "CREATE SCHEMA IF NOT EXISTS stage;")

    oltp_conn = conectar_oltp()
    try:
        carregar_dim_produto(oltp_conn, dw_engine)
        carregar_dim_cliente(oltp_conn, dw_engine)
        carregar_dim_territorio(oltp_conn, dw_engine)
        carregar_dim_vendedor(oltp_conn, dw_engine)
        carregar_dim_canal(dw_engine)
    finally:
        oltp_conn.close()

    print("Dimensões sincronizadas com sucesso.")


def consultar_ultima_data(**kwargs):
    dw_engine = conectar_dw()
    df = pd.read_sql("SELECT MAX(data_modificacao) AS ultima_data FROM dw.fato_vendas", dw_engine)
    ultima_data = df["ultima_data"].iloc[0]

    if pd.isna(ultima_data):
        print(f"Fato vazia: carga inicial completa (marca d'água = {DATA_INICIAL_PADRAO}).")
        return DATA_INICIAL_PADRAO

    marca = ultima_data.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    print(f"Marca d'água atual da fato: {marca}")
    return marca


def extrair_vendas_oltp(**kwargs):
    ti = kwargs["ti"]
    ultima_data = ti.xcom_pull(task_ids="consultar_ultima_data")
    print(f"Buscando vendas criadas ou alteradas após: {ultima_data}")

    sql = f"""
        SELECT
            soh.SalesOrderID,
            sod.SalesOrderDetailID,
            soh.OrderDate,
            soh.CustomerID,
            soh.TerritoryID,
            soh.SalesPersonID,
            soh.OnlineOrderFlag,
            soh.Freight,
            soh.SubTotal,
            sod.ProductID,
            sod.OrderQty,
            sod.UnitPrice,
            sod.UnitPriceDiscount,
            sod.LineTotal,
            CASE WHEN sod.ModifiedDate >= soh.ModifiedDate
                 THEN sod.ModifiedDate ELSE soh.ModifiedDate END AS ModifiedDate
        FROM Sales.SalesOrderHeader soh
        INNER JOIN Sales.SalesOrderDetail sod ON soh.SalesOrderID = sod.SalesOrderID
        WHERE sod.ModifiedDate > '{ultima_data}' OR soh.ModifiedDate > '{ultima_data}'
    """

    oltp_conn = conectar_oltp()
    try:
        df_vendas = pd.read_sql(sql, oltp_conn)
    finally:
        oltp_conn.close()

    if df_vendas.empty:
        print("Nenhum registro novo ou modificado encontrado: 0 linha(s) extraída(s).")
        return STATUS_VAZIO

    print(f"{len(df_vendas)} linha(s) extraída(s) do OLTP.")
    df_vendas.to_pickle(ARQUIVO_EXTRACAO)
    return STATUS_SUCESSO


def transformar_vendas(**kwargs):
    ti = kwargs["ti"]
    if ti.xcom_pull(task_ids="extrair_vendas_oltp") == STATUS_VAZIO:
        print("Sem dados novos. Etapa de transformação pulada.")
        return STATUS_VAZIO

    dw_engine = conectar_dw()
    df_vendas = pd.read_pickle(ARQUIVO_EXTRACAO)

    atualizar_dim_tempo(dw_engine, df_vendas)
    df_vendas = vincular_chaves_dimensoes(dw_engine, df_vendas)
    df_fato = calcular_metricas_e_formatar_fato(df_vendas)

    df_fato.to_pickle(ARQUIVO_TRANSFORMACAO)
    print(f"Transformação concluída: {len(df_fato)} linha(s) prontas para carga.")
    return STATUS_SUCESSO


def carregar_fato_dw(**kwargs):
    ti = kwargs["ti"]
    if ti.xcom_pull(task_ids="transformar_vendas") == STATUS_VAZIO:
        print("Sem dados novos para carregar no Data Warehouse.")
        return

    dw_engine = conectar_dw()
    df_fato = pd.read_pickle(ARQUIVO_TRANSFORMACAO)
    df_fato.to_sql("fato_vendas_temp", dw_engine, schema="stage", if_exists="replace", index=False)

    sql_upsert = """
        INSERT INTO dw.fato_vendas (
            sk_tempo, sk_produto, sk_cliente, sk_territorio, sk_vendedor, sk_canal,
            bk_pedidoid, bk_itemid, data_modificacao, quantidade, preco_unitario,
            desconto_unitario, valor_subtotal, valor_desconto_total,
            valor_receita_liquida, valor_frete_rateado
        )
        SELECT
            sk_tempo, sk_produto, sk_cliente, sk_territorio, sk_vendedor, sk_canal,
            bk_pedidoid, bk_itemid, data_modificacao, quantidade, preco_unitario,
            desconto_unitario, valor_subtotal, valor_desconto_total,
            valor_receita_liquida, valor_frete_rateado
        FROM stage.fato_vendas_temp
        ON CONFLICT (bk_pedidoid, bk_itemid)
        DO UPDATE SET
            sk_tempo = EXCLUDED.sk_tempo,
            sk_produto = EXCLUDED.sk_produto,
            sk_cliente = EXCLUDED.sk_cliente,
            sk_territorio = EXCLUDED.sk_territorio,
            sk_vendedor = EXCLUDED.sk_vendedor,
            sk_canal = EXCLUDED.sk_canal,
            data_modificacao = EXCLUDED.data_modificacao,
            quantidade = EXCLUDED.quantidade,
            preco_unitario = EXCLUDED.preco_unitario,
            desconto_unitario = EXCLUDED.desconto_unitario,
            valor_subtotal = EXCLUDED.valor_subtotal,
            valor_desconto_total = EXCLUDED.valor_desconto_total,
            valor_receita_liquida = EXCLUDED.valor_receita_liquida,
            valor_frete_rateado = EXCLUDED.valor_frete_rateado
        RETURNING (xmax = 0) AS inserido;
    """
    with dw_engine.begin() as conn:
        linhas = conn.exec_driver_sql(sql_upsert).fetchall()

    inseridos = sum(1 for (inserido,) in linhas if inserido)
    atualizados = len(linhas) - inseridos
    remover_arquivos_temporarios()
    print(f"Carga concluída na dw.fato_vendas: {inseridos} inserida(s), {atualizados} atualizada(s).")


def validar_carga(**kwargs):
    oltp_conn = conectar_oltp()
    try:
        cursor = oltp_conn.cursor()
        cursor.execute(
            """
            SELECT COUNT(*), SUM(sod.LineTotal)
            FROM Sales.SalesOrderDetail sod
            INNER JOIN Sales.SalesOrderHeader soh ON soh.SalesOrderID = sod.SalesOrderID
            """
        )
        linhas_origem, receita_origem = cursor.fetchone()
    finally:
        oltp_conn.close()

    dw_engine = conectar_dw()
    df = pd.read_sql(
        "SELECT COUNT(*) AS linhas, COALESCE(SUM(valor_receita_liquida), 0) AS receita FROM dw.fato_vendas",
        dw_engine,
    )
    linhas_dw = int(df["linhas"].iloc[0])
    receita_dw = float(df["receita"].iloc[0])
    receita_origem = float(receita_origem)
    diferenca = abs(receita_origem - receita_dw)

    print(f"Linhas : origem={linhas_origem} | DW={linhas_dw}")
    print(f"Receita: origem={receita_origem:.2f} | DW={receita_dw:.2f} | diferença={diferenca:.2f}")

    if linhas_origem != linhas_dw:
        raise ValueError(f"Contagem divergente: origem={linhas_origem}, DW={linhas_dw}.")
    if diferenca > TOLERANCIA_RECEITA:
        raise ValueError(f"Receita divergente além da tolerância de {TOLERANCIA_RECEITA:.2f}: diferença={diferenca:.2f}.")

    print("Validação OK: origem e Data Warehouse estão consistentes.")


default_args = {
    "owner": "matheus_coco",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="adventureworks_etl_pipeline",
    default_args=default_args,
    description="Pipeline ETL incremental do AdventureWorks (SQL Server -> PostgreSQL Star Schema)",
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["adventureworks", "unisales", "etl"],
) as dag:

    t_dimensoes = PythonOperator(
        task_id="sincronizar_dimensoes",
        python_callable=sincronizar_dimensoes,
    )

    t_watermark = PythonOperator(
        task_id="consultar_ultima_data",
        python_callable=consultar_ultima_data,
    )

    t_extracao = PythonOperator(
        task_id="extrair_vendas_oltp",
        python_callable=extrair_vendas_oltp,
    )

    t_transformacao = PythonOperator(
        task_id="transformar_vendas",
        python_callable=transformar_vendas,
    )

    t_carga = PythonOperator(
        task_id="carregar_fato_dw",
        python_callable=carregar_fato_dw,
    )

    t_validacao = PythonOperator(
        task_id="validar_carga",
        python_callable=validar_carga,
    )

    t_dimensoes >> t_watermark >> t_extracao >> t_transformacao >> t_carga >> t_validacao
