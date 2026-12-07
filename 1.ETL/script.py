import sys
import boto3
from datetime import datetime
from zoneinfo import ZoneInfo
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DecimalType, StringType, StructField, StructType


### Paramêtros opcionais para reprocessamento. A data de execução é usada por padrão.
# Como a escrita das duas tabelas estão no mesmo script é importante separar as datas de referência em caso de reprocessamento
# Também temos a possibilidade de gerar apenas uma das duas tabelas quando necessário. Por padrão geramos as duas.

data_hoje = datetime.now(ZoneInfo("America/Sao_Paulo")).strftime("%Y%m%d")

anomesdia_bronze_ref = getResolvedOptions(sys.argv, ["anomesdia_bronze_ref"])["anomesdia_bronze_ref"] if "--anomesdia_bronze_ref" in sys.argv else data_hoje
anomesdia_silver_ref = getResolvedOptions(sys.argv, ["anomesdia_silver_ref"])["anomesdia_silver_ref"] if "--anomesdia_silver_ref" in sys.argv else data_hoje
executar_bronze = getResolvedOptions(sys.argv, ["executar_bronze"])["executar_bronze"].lower() == "true"
executar_silver = getResolvedOptions(sys.argv, ["executar_silver"])["executar_silver"].lower() == "true"


### Configurações para cada tabela
BRONZE = {
    "origem": "s3://teste-itau-eng-dados-origem/",
    "database": "db_bronze",
    "tabela": "tabela_cliente_landing",
    "caminho": "s3://bucket-bronze/tabela_cliente_landing",
    "particao": "anomesdia"
}

SILVER = {
    "origem": BRONZE["caminho"],
    "database": "db_silver",
    "tabela": "tb_cliente",
    "caminho": "s3://bucket-silver/tb_cliente",
    "particao": "anomesdia"
}

# Schema de cada tabela
SCHEMA_BRONZE = StructType([
    StructField("cod_cliente", StringType(), True),
    StructField("nm_cliente", StringType(), True),
    StructField("nm_pais_cliente", StringType(), True),
    StructField("nm_cidade_cliente", StringType(), True),
    StructField("nm_rua_cliente", StringType(), True),
    StructField("num_casa_cliente", StringType(), True),
    StructField("num_telefone_cliente", StringType(), True),
    StructField("dt_nascimento_cliente", StringType(), True),
    StructField("dt_atualizacao", StringType(), True),
    StructField("tp_pessoa", StringType(), True),
    StructField("vl_renda", StringType(), True),
])

SCHEMA_SILVER = StructType([
    StructField("cod_cliente", StringType(), True),
    StructField("nm_cliente", StringType(), True),
    StructField("nm_pais_cliente", StringType(), True),
    StructField("nm_cidade_cliente", StringType(), True),
    StructField("nm_rua_cliente", StringType(), True),
    StructField("num_casa_cliente", StringType(), True),
    StructField("num_telefone_cliente", StringType(), True),
    StructField("dt_nascimento_cliente", DateType(), True),
    StructField("dt_atualizacao", DateType(), True),
    StructField("tp_pessoa", StringType(), True),
    StructField("vl_renda", DecimalType(12, 2), True),
])

# Funções para leitura
# Idealmente poderia ser um módulo separado com uma classe "readers", contendo funções para leitura de várias fontes
# Por exemplo, parquet, json, csv entre outras. Deixaremos aqui apenas dois exemplos
# Aqui estamos excluindo a coluna de partição quando lemos o parquet da bronze, pois a silver também será particionada pela data de execução da própria

def read_csv(spark: SparkSession, caminho: str) -> DataFrame:
    return spark.read.option("header", "true").csv(caminho)

def read_parquet(spark: SparkSession, caminho: str, particao: str, valor_particao: str) -> DataFrame:
    return (
        spark.read.option("basePath", caminho)
        .parquet(f"{caminho}/{particao}={valor_particao}")
        .drop(particao)
    )

# Funções para escrita
# Idealmente poderiam estar separados em um módulo com uma classe "writers"
# Nele teríamos opção de escrever tabelas em parquet ou delta, particionadas ou não.
# Também adicionaríamos opções de escrita, como dimensionamento dos parquets e tipo de compressão usada
# Para tabelas delta também teríamos criação opcional do manifest, e possibilidade de execução de vacuum ou optimize pós escrita

def escrever_parquet_particionado(spark: SparkSession, df: DataFrame, config: dict, valor_particao: str) -> None:
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    (
        df.withColumn(config["particao"], F.lit(valor_particao))
        .write.mode("overwrite")
        .partitionBy(config["particao"])
        .parquet(config["caminho"])
    )

# Atualização do catálogo
# Aqui vamos considerar que a tabela já existe no catálogo e que atualizamos somente a partição nova
# Idealmente o script faria também registro da tabela toda no catálogo ou atualização dela completa, se necessários

def registrar_no_glue(config: dict, valor_particao: str) -> None:
    glue_client = boto3.client("glue")

    localizacao_particao = (
        f"{config['caminho']}/{config['particao']}={valor_particao}"
    )

    partition_input = {
        "Values": [valor_particao],
        "StorageDescriptor": {
            "Location": localizacao_particao,
            "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
            "SerdeInfo": {
                "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                "Parameters": {"serialization.format": "1"},
            },
            "Compressed": True,
        },
    }
    
    # Caso a partição já exista, em um reprocessamento, por exemplo, atualizamos somente os dados no s3
    try:
        glue_client.create_partition(
            DatabaseName=config["database"],
            TableName=config["tabela"],
            PartitionInput=partition_input,
        )
    except glue_client.exceptions.AlreadyExistsException:
        pass

### Funções para tratamentos com spark 
# Idealmente estariam em um módulo de "utils", com funções recorrentemente utilizadas, por exemplo, deduplicação e normalização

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

def maiusculas(df: DataFrame, coluna: str) -> DataFrame:
    return df.withColumn(coluna, F.upper(F.col(coluna)))

def validar_regex(df: DataFrame, coluna: str, padrao: str) -> DataFrame:
    return df.withColumn(
        coluna,
        F.when(F.col(coluna).rlike(padrao), F.col(coluna)).otherwise(F.lit(None).cast("string")),
    )
    
def aplicar_schema(df: DataFrame, schema: StructType) -> DataFrame:
    colunas_schema = set(schema.fieldNames())
    if set(df.columns) != colunas_schema:
        raise ValueError ("Colunas do dataframe divergentes em relação ao schema da tabela.")
        
    return df.select([F.col(f.name).cast(f.dataType).alias(f.name) for f in schema.fields])


### Execução do job 
def main() -> None:
    sc = SparkContext.getOrCreate()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session
    job = Job(glue_context)
    args = getResolvedOptions(sys.argv, ["JOB_NAME"])
    job.init(args["JOB_NAME"], args)

### Tabela bronze: 
  # Consideramos aqui que o arquivo clientes_sinteticos.csv é um arquivo único contendo toda a base utilizada
  # Consideramos que atualizações no arquivo são sempre linhas adicionadas e o arquivo nunca perde registros
  
    if executar_bronze:
        df = read_csv(spark, BRONZE["origem"])
        df = df.withColumnRenamed("telefone_cliente", "num_telefone_cliente")
        df = aplicar_schema(df, SCHEMA_BRONZE)
        df = maiusculas(df, "nm_cliente")
    
        escrever_parquet_particionado(spark, df, BRONZE, anomesdia_bronze_ref)
        registrar_no_glue(BRONZE, anomesdia_bronze_ref)

### Tabela Silver:
 # Aqui consideramos que a deduplicação é feita em cima do arquivo completo para cada processamento.
 # Ou seja, a tabela também será particionada e cada codigo de cliente aparece uma vez em cada partição
 # Outra interpretação é de que a tabela não deveria manter o histórico, sendo apenas uma foto atual sobrescrita diariamente
 # Para o arquivo usado, não necessariamente o código do cliente identifica o registro unicamente
 # Aqui vamos deduplicar usando esse campo apenas como demonstração do ETL
 # Esse assunto será detalhado no item 2 de análise de dados.
    
    if executar_silver:
        padrao_regex_telefone = r"^\(\d{2}\)\d{5}-\d{4}$"
        # Se o arquivo original tivesse linhas alteradas, ao invés de somente adicionadas, leríamos a tabela bronze completa.
        df = read_parquet(spark, SILVER["origem"], BRONZE["particao"], anomesdia_silver_ref)
        df = deduplicar_ultima_atualizacao(df, "cod_cliente", "dt_atualizacao")
        df = validar_regex(df, "num_telefone_cliente", padrao_regex_telefone)
        df = aplicar_schema(df, SCHEMA_SILVER)
        
        # Se seguissemos a segunda interpretação poderiamos, por exemplo, salvar a tabela como delta sem particionamento
        escrever_parquet_particionado(spark, df, SILVER, anomesdia_silver_ref)
        registrar_no_glue(SILVER, anomesdia_silver_ref)
    
        job.commit()


if __name__ == "__main__":
    main()