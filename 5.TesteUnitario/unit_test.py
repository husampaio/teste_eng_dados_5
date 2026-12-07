import pytest
from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.errors import AnalysisException, DateTimeException


# Função avaliada, utilizada no ETL 
def deduplicar_ultima_atualizacao(df: DataFrame, chave: str, coluna_atualizacao: str) -> DataFrame:

    janela = Window.partitionBy(chave).orderBy(
        F.to_timestamp(coluna_atualizacao).desc_nulls_last(),
        F.col(coluna_atualizacao).desc_nulls_last(),
    )

    return (
        df.withColumn("_rn", F.row_number().over(janela))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

# Configuração do Spark, apenas para usar uma única sessão e rodar localmente
@pytest.fixture(scope="session")
def spark():

    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("TestesDeduplicacao")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


# Função auxiliar para criar dataframe no mesmo schema das colunas da camada bronze, que contém os dados utilizados na função original
def criar_dataframe(spark, dados):

    schema = StructType([
        StructField("id", StringType(), True),
        StructField("nome", StringType(), True),
        StructField("atualizacao", StringType(), True),
    ])

    return spark.createDataFrame(dados, schema)

# Teste com funcionamento normal, deduplicando registros com datas diferentes
# Verifica se a linha com o row_number não aparece após a execução da função, e se os dois resultados são os mais recentes. 
def test_caso_padrao(spark):

    dados = [
        ("1", "Victor", "2026-12-01 10:00:00"),
        ("1", "Victor", "2026-12-03 10:00:00"),
        ("2", "Archimedes", "2026-12-01 08:00:00"),
        ("2", "Archimedes", "2026-12-05 08:00:00"),
    ]

    df = criar_dataframe(spark, dados)

    resultado = deduplicar_ultima_atualizacao(df, "id", "atualizacao")
    linhas = resultado.collect()

    assert resultado.count() == 2

    resultado_dict = {
        linha["id"]: linha["atualizacao"]
        for linha in linhas
    }

    assert resultado_dict["1"] == "2026-12-03 10:00:00"
    assert resultado_dict["2"] == "2026-12-05 08:00:00"
    assert "_rn" not in resultado.columns


# Teste para dataframe vazio, não deve retornar erro, apenas o próprio dataframe vazio
def test_dataframe_vazio(spark):

    df = criar_dataframe(spark, [])
    resultado = deduplicar_ultima_atualizacao(df, "id", "atualizacao")

    assert resultado.count() == 0


# Teste para registro único, deve retornar apenas 1 registro normalmente
def test_apenas_um_registro(spark):

    dados = [("1", "Victor", "2026-12-07 10:00:00")]
    df = criar_dataframe(spark, dados)
    resultado = deduplicar_ultima_atualizacao(df, "id", "atualizacao")

    assert resultado.count() == 1


# Teste para valor nulo na coluna de atualização, não pode retornar erro, a função deve priorizar registros preenchidos
def test_atualizacao_nula(spark):

    dados = [
        ("1", "Victor", None),
        ("1", "Victor", "2026-12-07 10:00:00"),
    ]

    df = criar_dataframe(spark, dados)

    resultado = deduplicar_ultima_atualizacao(df, "id", "atualizacao")
    linha = resultado.collect()[0]

    assert linha["atualizacao"] == "2026-12-07 10:00:00"


# Teste quando todas as atualizações são nulas, a função deve considerar que são registros iguais e excluir um deles. Não pode retornar erro.
def test_todas_atualizacoes_nulas(spark):

    dados = [
        ("1", "Victor", None),
        ("1", "Victor", None),
    ]

    df = criar_dataframe(spark, dados)
    resultado = deduplicar_ultima_atualizacao(df, "id", "atualizacao")

    assert resultado.count() == 1

# Quando não temos duplicidade a função deve retornar a mesma quantidade de registros do dataframe original
def test_sem_duplicidades(spark):

    dados = [
        ("1", "Victor", "2026-12-07 10:00:00"),
        ("2", "Archimedes", "2026-12-06 10:00:00"),
    ]

    df = criar_dataframe(spark, dados)
    resultado = deduplicar_ultima_atualizacao(df, "id", "atualizacao")

    assert resultado.count() == 2


# Quando passamos uma coluna que não existe como chave no dataframe, a função deve retornar erro
def test_chave_inexistente(spark):

    dados = [
        ("1", "Victor", "2026-12-07 10:00:00"),
    ]

    df = criar_dataframe(spark, dados)

    with pytest.raises(AnalysisException):
        resultado = deduplicar_ultima_atualizacao(df, "id_do_cliente", "atualizacao")
        resultado.collect()


# Quando passamos uma coluna que não existe como coluna de atualização, também devemos receber erro
def test_coluna_atualizacao_inexistente(spark):

    dados = [
        ("1", "Victor", "2026-12-07 10:00:00"),
    ]

    df = criar_dataframe(spark, dados)

    with pytest.raises(AnalysisException):

        resultado = deduplicar_ultima_atualizacao(df, "id", "coluna_inexistente")
        resultado.collect()

# Quando não passamos o dataframe, ou passamos um objeto nulo, devemos receber erro
def test_dataframe_invalido():

    with pytest.raises(AttributeError):

        deduplicar_ultima_atualizacao(None, "id", "atualizacao")


# Nossa função possui um critério de desempate, pois existem casos em que colunas de data e hora possuem uma precisão maior que os segundos do timestamp
# Caso o timestamp seja igual, mas originalmente a coluna em string com precisão de milisegundos diferir, devemos usá-la para manter o registro mais recente
def test_desempate_pela_coluna_original(spark):

    dados = [
        ("1", "Victor", "2026-12-07 10:00:00"),
        ("1", "Victor", "2026-12-07 10:00:00.500"),
    ]

    df = criar_dataframe(spark, dados)

    resultado = deduplicar_ultima_atualizacao(df, "id", "atualizacao")
    linha = resultado.collect()[0]

    assert resultado.count() == 1
    assert linha["atualizacao"] == "2026-12-07 10:00:00.500"

# Se a função receber uma data em formato válido, porém inexistente, deveremos receber um erro. Evitando propoagar esse registro em detrimento de um registro nulo porém legítimo
def test_data_invalida_fevereiro_30(spark):

    dados = [
        ("1", "Victor", "2025-02-30 10:00:00"),
        ("1", "Victor", None),
    ]

    df = criar_dataframe(spark, dados)
    
    with pytest.raises(DateTimeException):
        resultado = deduplicar_ultima_atualizacao(df, "id", "atualizacao")
        resultado.collect()[0]
