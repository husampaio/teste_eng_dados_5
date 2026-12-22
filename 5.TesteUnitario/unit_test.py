"""Testes unitários do pipeline ETL de clientes (`1.ETL/script.py`).

Projetado para execução rápida e isolada em pipelines de CI/CD (pre-deploy gate):
- Sem dependência de S3, AWS Glue Catalog ou arquivos externos (100% em memória).
- Usa apenas `unittest` da biblioteca padrão (zero dependências extras) e é
  compatível tanto com `spark-submit`/`python -m unittest` quanto com `pytest`.
- Cobre Happy Path, Casos de Borda e Situações de Erro das funções de
  transformação Bronze/Silver e registro de partição no catálogo.

Exemplos de execução em CI/CD:
    spark-submit 5.TesteUnitario/unit_test.py
    pytest -v --junitxml=test-results.xml 5.TesteUnitario/unit_test.py
"""

from __future__ import annotations

import importlib.util
import sys
import unittest
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

from pyspark.sql import SparkSession
from pyspark.sql.types import DateType, IntegerType, StringType, StructField, StructType

# Carrega 1.ETL/script.py independentemente do diretório atual de execução (CI/CD-safe)
ETL_SCRIPT_PATH = Path(__file__).resolve().parents[1] / "1.ETL" / "script.py"
_SPEC = importlib.util.spec_from_file_location("etl_clientes_script", ETL_SCRIPT_PATH)
assert _SPEC and _SPEC.loader, f"Não foi possível carregar {ETL_SCRIPT_PATH}"
etl = importlib.util.module_from_spec(_SPEC)
sys.modules["etl_clientes_script"] = etl
_SPEC.loader.exec_module(etl)


def _make_raw_row(
    cod_cliente: int,
    nm_cliente: str | None = "maria silva",
    telefone: str | None = "(11)98765-4321",
    dt_atualizacao: date | None = date(2026, 12, 10),
) -> tuple:
    """Fábrica enxuta de linhas válidas no schema de entrada do ETL."""
    return (
        cod_cliente,
        nm_cliente,
        "Brasil",
        "São Paulo",
        "Av Paulista",
        "0100",
        telefone,
        date(1990, 5, 15),
        dt_atualizacao,
        "PF",
        Decimal("5000.00"),
    )


class TestETLClientesUnit(unittest.TestCase):
    """Testes unitários das transformações Bronze/Silver e catálogo do ETL."""

    spark: SparkSession

    @classmethod
    def setUpClass(cls) -> None:
        # Sessão local leve e determinística (sem UI nem criação de metastore_db)
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("unit_test_etl_clientes")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.catalogImplementation", "in-memory")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def _raw_df(self, rows: list[tuple]):
        return self.spark.createDataFrame(rows, schema=etl.get_clientes_schema())

    # ------------------------------------------------------------------
    # 1. HAPPY PATH (Casos padrão)
    # ------------------------------------------------------------------

    def test_transform_bronze_happy_path(self) -> None:
        """Padroniza nome (UPPER/TRIM), renomeia telefone e cria partição anomesdia."""
        df_raw = self._raw_df([_make_raw_row(1, "  joão da silva  ", "(11)91234-5678")])

        df_bronze = etl.transform_bronze(df_raw, anomesdia="20261220")
        row = df_bronze.collect()[0]

        self.assertIn("num_telefone_cliente", df_bronze.columns)
        self.assertNotIn("telefone_cliente", df_bronze.columns)
        self.assertEqual(row["nm_cliente"], "JOÃO DA SILVA")
        self.assertEqual(row["num_telefone_cliente"], "(11)91234-5678")
        self.assertEqual(row["anomesdia"], "20261220")

    def test_transform_silver_deduplicates_latest_and_cleans_phone(self) -> None:
        """Mantém somente a última dt_atualizacao por cliente e higieniza telefones."""
        df_bronze = etl.transform_bronze(
            self._raw_df(
                [
                    _make_raw_row(1, "ana antiga", "(11)99999-0000", date(2026, 1, 10)),
                    _make_raw_row(1, "ana atual", "(11)98888-7777", date(2026, 12, 15)),
                    _make_raw_row(2, "bruno", "11988887777", date(2026, 6, 1)),
                ]
            ),
            anomesdia="20261220",
        )

        rows = {
            r["cod_cliente"]: r
            for r in etl.transform_silver(df_bronze).collect()
        }

        self.assertEqual(set(rows.keys()), {1, 2})
        self.assertEqual(rows[1]["nm_cliente"], "ANA ATUAL")
        self.assertEqual(rows[1]["dt_atualizacao"], date(2026, 12, 15))
        self.assertEqual(rows[1]["num_telefone_cliente"], "(11)98888-7777")
        self.assertIsNone(rows[2]["num_telefone_cliente"])

    def test_register_catalog_partition_executes_expected_ddl(self) -> None:
        """Gera e executa DDL idempotente O(1) para registro da partição no catálogo."""
        mock_spark = MagicMock()

        etl.register_catalog_partition(
            spark=mock_spark,
            table_name="db_silver.tb_cliente",
            base_path="s3://bucket-silver/tb_cliente/",
            anomesdia="20261220",
        )

        expected_ddl = (
            "ALTER TABLE db_silver.tb_cliente "
            "ADD IF NOT EXISTS PARTITION (anomesdia='20261220') "
            "LOCATION 's3://bucket-silver/tb_cliente/anomesdia=20261220/'"
        )
        mock_spark.sql.assert_called_once_with(expected_ddl)

    # ------------------------------------------------------------------
    # 2. CASOS DE BORDA / EXTREMOS (Edge Cases)
    # ------------------------------------------------------------------

    def test_empty_dataframe_preserves_schema_end_to_end(self) -> None:
        """DataFrame vazio (0 linhas) passa por Bronze e Silver mantendo o contrato."""
        df_empty = self._raw_df([])

        df_bronze = etl.transform_bronze(df_empty, anomesdia="20240229")  # ano bissexto
        df_silver = etl.transform_silver(df_bronze)

        self.assertEqual(df_bronze.count(), 0)
        self.assertEqual(df_silver.count(), 0)
        self.assertIn("num_telefone_cliente", df_silver.columns)
        self.assertIn("anomesdia", df_silver.columns)

    def test_deduplicate_handles_null_dates_and_ties(self) -> None:
        """Prioriza datas válidas sobre nulos (desc_nulls_last) e garante 1 linha em empates."""
        schema = StructType(
            [
                StructField("cod_cliente", IntegerType(), True),
                StructField("dt_atualizacao", DateType(), True),
                StructField("nm_cliente", StringType(), True),
            ]
        )
        df = self.spark.createDataFrame(
            [
                (10, None, "SEM DATA"),
                (10, date(2025, 3, 1), "COM DATA"),
                (20, None, "SO NULO 1"),
                (20, None, "SO NULO 2"),
                (30, date(2026, 5, 1), "EMPATE A"),
                (30, date(2026, 5, 1), "EMPATE B"),
            ],
            schema=schema,
        )

        result = etl.deduplicate_clientes(df).collect()
        by_id = {r["cod_cliente"]: r for r in result}

        self.assertEqual(len(result), 3)
        self.assertEqual(by_id[10]["dt_atualizacao"], date(2025, 3, 1))
        self.assertEqual(by_id[10]["nm_cliente"], "COM DATA")
        self.assertIsNone(by_id[20]["dt_atualizacao"])
        self.assertEqual(by_id[30]["dt_atualizacao"], date(2026, 5, 1))

    def test_clean_telefone_boundary_patterns(self) -> None:
        """Aceita estritamente `(NN)NNNNN-NNNN`; rejeita variações sutis e nulos."""
        cases = [
            (1, "(00)00000-0000", "(00)00000-0000"),  # limite válido
            (2, "(99)99999-9999", "(99)99999-9999"),  # limite válido
            (3, "(11)8765-4321", None),               # fixo 8 dígitos
            (4, "(11) 98765-4321", None),             # espaço após DDD
            (5, " (11)98765-4321 ", None),            # espaços externos
            (6, "(11)987654-3210", None),             # dígito extra
            (7, "(11)9876A-4321", None),              # caractere não numérico
            (8, "", None),                            # string vazia
            (9, None, None),                          # nulo preservado
        ]
        schema = StructType(
            [
                StructField("cod_cliente", IntegerType(), True),
                StructField("num_telefone_cliente", StringType(), True),
            ]
        )
        df = self.spark.createDataFrame([(i, tel) for i, tel, _ in cases], schema=schema)

        cleaned = {
            r["cod_cliente"]: r["num_telefone_cliente"]
            for r in etl.clean_telefone(df).collect()
        }
        for cid, raw_tel, expected in cases:
            with self.subTest(raw_tel=raw_tel):
                self.assertEqual(cleaned[cid], expected)

    def test_standardize_nome_preserves_null_and_handles_blank(self) -> None:
        """Nulos permanecem nulos; strings só com espaços viram string vazia."""
        df = self._raw_df(
            [
                _make_raw_row(1, None),
                _make_raw_row(2, "   "),
            ]
        )
        result = {
            r["cod_cliente"]: r["nm_cliente"]
            for r in etl.standardize_nome_cliente(df).collect()
        }
        self.assertIsNone(result[1])
        self.assertEqual(result[2], "")

    # ------------------------------------------------------------------
    # 3. SITUAÇÕES DE ERRO / EXCEÇÃO (Error Cases)
    # ------------------------------------------------------------------

    def test_validate_anomesdia_invalid_inputs_raise_value_error(self) -> None:
        """Rejeita formatos inválidos, datas inexistentes e tipos não-string."""
        invalid_values = ["", "2026-12-20", "2026122", "20261301", "20250229", "abcdefgh", 20261220]
        for value in invalid_values:
            with self.subTest(anomesdia=value):
                with self.assertRaises(ValueError):
                    etl.validate_anomesdia(value)  # type: ignore[arg-type]

    def test_missing_required_columns_raise_value_error(self) -> None:
        """Garante falha explícita (fail-fast) quando o contrato de colunas é quebrado."""
        df_incomplete = self.spark.createDataFrame([(1,)], ["cod_cliente"])

        with self.assertRaisesRegex(ValueError, "nm_cliente"):
            etl.transform_bronze(df_incomplete, "20261220")

        with self.assertRaisesRegex(ValueError, "dt_atualizacao"):
            etl.deduplicate_clientes(df_incomplete)

        with self.assertRaisesRegex(ValueError, "num_telefone_cliente"):
            etl.clean_telefone(df_incomplete)

    def test_register_catalog_partition_rejects_invalid_table_name(self) -> None:
        """Bloqueia nomes malformados / tentativa de SQL injection antes de chamar spark.sql."""
        mock_spark = MagicMock()
        for bad_table in ["", "db.tb; DROP TABLE users", "db.tb-invalida", "a.b.c"]:
            with self.subTest(table_name=bad_table):
                with self.assertRaises(ValueError):
                    etl.register_catalog_partition(
                        spark=mock_spark,
                        table_name=bad_table,
                        base_path="s3://bucket-silver/tb_cliente",
                        anomesdia="20261220",
                    )
        mock_spark.sql.assert_not_called()


if __name__ == "__main__":
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(TestETLClientesUnit)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    sys.exit(0 if result.wasSuccessful() else 1)
