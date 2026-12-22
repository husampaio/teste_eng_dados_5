"""Pipeline ETL de clientes (camadas Bronze e Silver) em PySpark / AWS Glue.

Fluxo de processamento:
1. Leitura do arquivo CSV de clientes com schema explícito.
2. Transformações Bronze:
   - Padronização de `nm_cliente` para letras maiúsculas.
   - Renomeação de `telefone_cliente` para `num_telefone_cliente`.
   - Inclusão da coluna de partição `anomesdia` (data de processamento).
3. Escrita particionada em Parquet (Snappy) na camada Bronze e registro da
   partição lógica no AWS Glue Data Catalog.
4. Transformações Silver:
   - Deduplicação por `cod_cliente`, mantendo apenas o registro com a
     `dt_atualizacao` mais recente.
   - Higienização de `num_telefone_cliente`, mantendo apenas valores no padrão
     `(NN)NNNNN-NNNN` e atribuindo nulo aos demais.
5. Escrita particionada em Parquet (Snappy) na camada Silver e registro da
   partição lógica no AWS Glue Data Catalog.

Compatível com AWS Glue 5.0 (Spark 3.5) e execução local via Spark/Docker.
"""

from __future__ import annotations

import argparse
import logging
import re
import sys
from dataclasses import dataclass
from datetime import datetime
from typing import Iterable, Optional, Sequence

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("etl_clientes")

DEFAULT_INPUT_PATH = "s3://bucket-raw/clientes_sinteticos.csv"
DEFAULT_BRONZE_PATH = "s3://bucket-bronze/tabela_cliente_landing"
DEFAULT_SILVER_PATH = "s3://bucket-silver/tb_cliente"
DEFAULT_BRONZE_TABLE = "db_bronze.tabela_cliente_landing"
DEFAULT_SILVER_TABLE = "db_silver.tb_cliente"

PARTITION_COLUMN = "anomesdia"
PHONE_PATTERN = r"^\(\d{2}\)\d{5}-\d{4}$"
TABLE_NAME_PATTERN = re.compile(r"^[a-zA-Z0-9_]+(\.[a-zA-Z0-9_]+)?$")


@dataclass(frozen=True)
class ETLConfig:
    """Parâmetros de execução do job de ETL."""

    input_path: str = DEFAULT_INPUT_PATH
    bronze_path: str = DEFAULT_BRONZE_PATH
    silver_path: str = DEFAULT_SILVER_PATH
    bronze_table: str = DEFAULT_BRONZE_TABLE
    silver_table: str = DEFAULT_SILVER_TABLE
    anomesdia: str = ""
    register_catalog: bool = True
    job_name: Optional[str] = None

    def __post_init__(self) -> None:
        resolved_anomesdia = self.anomesdia or datetime.now().strftime("%Y%m%d")
        validate_anomesdia(resolved_anomesdia)
        object.__setattr__(self, "anomesdia", resolved_anomesdia)


def validate_anomesdia(anomesdia: str) -> str:
    """Valida se a partição `anomesdia` é uma data válida no formato YYYYMMDD.

    Args:
        anomesdia: String representando a data de processamento (ex: '20261216').

    Returns:
        A própria string `anomesdia` validada.

    Raises:
        ValueError: Se o valor não tiver 8 dígitos ou não for uma data válida.
    """
    if not isinstance(anomesdia, str) or len(anomesdia) != 8 or not anomesdia.isdigit():
        raise ValueError(
            f"Partição anomesdia inválida: '{anomesdia}'. Esperado formato YYYYMMDD."
        )
    try:
        datetime.strptime(anomesdia, "%Y%m%d")
    except ValueError as exc:
        raise ValueError(
            f"Partição anomesdia não representa uma data válida: '{anomesdia}'."
        ) from exc
    return anomesdia


def _validate_required_columns(df: DataFrame, required_columns: Iterable[str]) -> None:
    """Garante que todas as colunas esperadas existem no DataFrame."""
    missing = [col for col in required_columns if col not in df.columns]
    if missing:
        raise ValueError(f"Colunas obrigatórias ausentes no DataFrame: {missing}")


def get_clientes_schema() -> StructType:
    """Retorna o schema explícito do arquivo `clientes_sinteticos.csv`.

    Decisões de tipagem:
    - `num_casa_cliente` como `StringType` para preservar zeros à esquerda
      (ex: '038', '03951') e suportar números alfanuméricos.
    - `vl_renda` como `DecimalType(18, 2)` para precisão exata em valores monetários.
    - `dt_nascimento_cliente` e `dt_atualizacao` como `DateType` para facilitar
      ordenação cronológica e cálculos analíticos sem custo de parsing posterior.
    """
    return StructType(
        [
            StructField("cod_cliente", IntegerType(), nullable=True),
            StructField("nm_cliente", StringType(), nullable=True),
            StructField("nm_pais_cliente", StringType(), nullable=True),
            StructField("nm_cidade_cliente", StringType(), nullable=True),
            StructField("nm_rua_cliente", StringType(), nullable=True),
            StructField("num_casa_cliente", StringType(), nullable=True),
            StructField("telefone_cliente", StringType(), nullable=True),
            StructField("dt_nascimento_cliente", DateType(), nullable=True),
            StructField("dt_atualizacao", DateType(), nullable=True),
            StructField("tp_pessoa", StringType(), nullable=True),
            StructField("vl_renda", DecimalType(18, 2), nullable=True),
        ]
    )


def create_spark_session(app_name: str = "etl_clientes_bronze_silver") -> SparkSession:
    """Inicializa a SparkSession com boas práticas de performance e suporte ao Glue Catalog."""
    return (
        SparkSession.builder.appName(app_name)
        # Sobrescrita dinâmica garante idempotência: reprocessar um anomesdia
        # substitui apenas aquela partição sem apagar partições históricas.
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # AQE otimiza joins/shuffles e coalesce partições automaticamente após deduplicação.
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.parquet.writeLegacyFormat", "false")
        .enableHiveSupport()
        .getOrCreate()
    )


def read_clientes_csv(spark: SparkSession, input_path: str) -> DataFrame:
    """Lê o CSV de clientes aplicando o schema explícito (evita leitura dupla do inferSchema)."""
    logger.info("Lendo arquivo de origem: %s", input_path)
    return (
        spark.read.format("csv")
        .schema(get_clientes_schema())
        .option("header", "true")
        .option("sep", ",")
        .option("encoding", "UTF-8")
        .option("dateFormat", "yyyy-MM-dd")
        .load(input_path)
    )


def standardize_nome_cliente(df: DataFrame) -> DataFrame:
    """Padroniza os nomes dos clientes removendo espaços extras e convertendo para maiúsculas."""
    _validate_required_columns(df, ["nm_cliente"])
    return df.withColumn("nm_cliente", F.upper(F.trim(F.col("nm_cliente"))))


def rename_telefone_column(df: DataFrame) -> DataFrame:
    """Renomeia a coluna `telefone_cliente` para `num_telefone_cliente`."""
    _validate_required_columns(df, ["telefone_cliente"])
    return df.withColumnRenamed("telefone_cliente", "num_telefone_cliente")


def add_partition_column(
    df: DataFrame,
    anomesdia: str,
    partition_col: str = PARTITION_COLUMN,
) -> DataFrame:
    """Adiciona a coluna de partição `anomesdia` correspondente à data de processamento."""
    validated_date = validate_anomesdia(anomesdia)
    return df.withColumn(partition_col, F.lit(validated_date).cast(StringType()))


def transform_bronze(df: DataFrame, anomesdia: str) -> DataFrame:
    """Aplica as transformações da camada Bronze (landing).

    Passos:
    - Converte `nm_cliente` para letras maiúsculas.
    - Renomeia `telefone_cliente` para `num_telefone_cliente`.
    - Adiciona a coluna de partição `anomesdia`.
    """
    df_bronze = standardize_nome_cliente(df)
    df_bronze = rename_telefone_column(df_bronze)
    df_bronze = add_partition_column(df_bronze, anomesdia)
    return df_bronze


def deduplicate_clientes(df: DataFrame) -> DataFrame:
    """Deduplica registros mantendo apenas a última `dt_atualizacao` de cada `cod_cliente`.

    Utiliza `row_number()` com `desc_nulls_last()` para garantir exatamente 1 registro
    por cliente e priorizar datas preenchidas em relação a valores nulos.
    """
    _validate_required_columns(df, ["cod_cliente", "dt_atualizacao"])
    window_spec = Window.partitionBy("cod_cliente").orderBy(
        F.col("dt_atualizacao").desc_nulls_last()
    )
    return (
        df.withColumn("_rn", F.row_number().over(window_spec))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def clean_telefone(
    df: DataFrame,
    col_name: str = "num_telefone_cliente",
) -> DataFrame:
    """Mantém apenas telefones no padrão `(NN)NNNNN-NNNN`; demais valores tornam-se nulos."""
    _validate_required_columns(df, [col_name])
    return df.withColumn(
        col_name,
        F.when(
            F.col(col_name).rlike(PHONE_PATTERN),
            F.col(col_name),
        ).otherwise(F.lit(None).cast(StringType())),
    )


def transform_silver(df_bronze: DataFrame) -> DataFrame:
    """Aplica as transformações da camada Silver a partir do DataFrame Bronze.

    Passos:
    - Deduplica clientes mantendo somente a última `dt_atualizacao`.
    - Higieniza `num_telefone_cliente` conforme o padrão `(NN)NNNNN-NNNN`.
    """
    df_silver = deduplicate_clientes(df_bronze)
    df_silver = clean_telefone(df_silver)
    return df_silver


def write_partitioned_parquet(
    df: DataFrame,
    output_path: str,
    partition_col: str = PARTITION_COLUMN,
) -> None:
    """Grava o DataFrame em Parquet (Snappy) particionado fisicamente por `anomesdia`."""
    _validate_required_columns(df, [partition_col])
    logger.info("Gravando dados particionados por %s em: %s", partition_col, output_path)
    (
        df.write.mode("overwrite")
        .format("parquet")
        .option("compression", "snappy")
        .partitionBy(partition_col)
        .save(output_path)
    )


def register_catalog_partition(
    spark: SparkSession,
    table_name: str,
    base_path: str,
    anomesdia: str,
    partition_col: str = PARTITION_COLUMN,
) -> None:
    """Registra a partição lógica no AWS Glue Data Catalog (tabela já existente).

    Usa `ALTER TABLE ... ADD IF NOT EXISTS PARTITION ... LOCATION` em vez de
    `MSCK REPAIR TABLE` por ter complexidade O(1), evitando varreduras custosas
    de diretórios no S3 em tabelas com muitas partições históricas.
    """
    if not TABLE_NAME_PATTERN.match(table_name):
        raise ValueError(f"Nome de tabela inválido para o catálogo: '{table_name}'")

    validated_date = validate_anomesdia(anomesdia)
    partition_location = f"{base_path.rstrip('/')}/{partition_col}={validated_date}/"

    ddl = (
        f"ALTER TABLE {table_name} "
        f"ADD IF NOT EXISTS PARTITION ({partition_col}='{validated_date}') "
        f"LOCATION '{partition_location}'"
    )
    logger.info(
        "Registrando partição lógica %s=%s na tabela %s -> %s",
        partition_col,
        validated_date,
        table_name,
        partition_location,
    )
    spark.sql(ddl)


def run_etl(spark: SparkSession, config: ETLConfig) -> None:
    """Orquestra a execução completa do pipeline Bronze -> Silver."""
    logger.info("Iniciando ETL de clientes para anomesdia=%s", config.anomesdia)

    df_raw = read_clientes_csv(spark, config.input_path)
    df_bronze = transform_bronze(df_raw, config.anomesdia)

    # Persiste em MEMORY_AND_DISK para reutilizar o DataFrame Bronze na geração da Silver
    # sem reler o CSV de origem nem recomputar as transformações iniciais.
    df_bronze.persist(StorageLevel.MEMORY_AND_DISK)
    try:
        # 1. Camada Bronze: escrita física + registro da partição lógica no Glue Catalog
        write_partitioned_parquet(df_bronze, config.bronze_path)
        if config.register_catalog:
            register_catalog_partition(
                spark=spark,
                table_name=config.bronze_table,
                base_path=config.bronze_path,
                anomesdia=config.anomesdia,
            )

        # 2. Camada Silver: deduplicação + higienização de telefone + escrita + catálogo
        df_silver = transform_silver(df_bronze)
        write_partitioned_parquet(df_silver, config.silver_path)
        if config.register_catalog:
            register_catalog_partition(
                spark=spark,
                table_name=config.silver_table,
                base_path=config.silver_path,
                anomesdia=config.anomesdia,
            )
    finally:
        df_bronze.unpersist()

    logger.info("ETL concluído com sucesso para anomesdia=%s", config.anomesdia)


def parse_args(argv: Optional[Sequence[str]] = None) -> ETLConfig:
    """Faz o parsing dos argumentos CLI / AWS Glue Job Parameters."""
    parser = argparse.ArgumentParser(
        description="ETL de clientes para camadas Bronze e Silver no AWS Glue / Spark."
    )
    parser.add_argument("--input-path", default=DEFAULT_INPUT_PATH)
    parser.add_argument("--bronze-path", default=DEFAULT_BRONZE_PATH)
    parser.add_argument("--silver-path", default=DEFAULT_SILVER_PATH)
    parser.add_argument("--bronze-table", default=DEFAULT_BRONZE_TABLE)
    parser.add_argument("--silver-table", default=DEFAULT_SILVER_TABLE)
    parser.add_argument(
        "--anomesdia",
        default="",
        help="Data de processamento no formato YYYYMMDD (padrão: data atual).",
    )
    parser.add_argument(
        "--skip-catalog",
        action="store_true",
        help="Desabilita o registro de partição lógica no catálogo (útil para testes sem Metastore).",
    )
    parser.add_argument(
        "--JOB_NAME",
        dest="job_name",
        default=None,
        help="Nome do job AWS Glue (preenchido automaticamente no ambiente Glue).",
    )

    # parse_known_args ignora flags internas injetadas pelo AWS Glue (ex: --enable-glue-datacatalog)
    args, _ = parser.parse_known_args(argv)
    return ETLConfig(
        input_path=args.input_path,
        bronze_path=args.bronze_path,
        silver_path=args.silver_path,
        bronze_table=args.bronze_table,
        silver_table=args.silver_table,
        anomesdia=args.anomesdia,
        register_catalog=not args.skip_catalog,
        job_name=args.job_name,
    )


def main(argv: Optional[Sequence[str]] = None) -> None:
    """Ponto de entrada do script (suporta execução no AWS Glue e local via spark-submit)."""
    config = parse_args(argv)
    spark = create_spark_session(app_name=config.job_name or "etl_clientes_bronze_silver")

    glue_job = None
    if config.job_name:
        try:
            from awsglue.context import GlueContext  # type: ignore[import-not-found]
            from awsglue.job import Job  # type: ignore[import-not-found]

            glue_context = GlueContext(spark.sparkContext)
            glue_job = Job(glue_context)
            glue_job.init(config.job_name, {"JOB_NAME": config.job_name})
        except ImportError:
            logger.info(
                "Biblioteca awsglue não encontrada; seguindo com SparkSession padrão."
            )

    try:
        run_etl(spark, config)
        if glue_job is not None:
            glue_job.commit()
    finally:
        spark.stop()


if __name__ == "__main__":
    main(sys.argv[1:])
