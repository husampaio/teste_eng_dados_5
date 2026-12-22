"""Motor enxuto de Data Quality da camada Silver (`tb_cliente`) em PySpark / AWS Glue.

Valida as 6 dimensões clássicas de Data Quality (DAMA):
Completude, Unicidade, Validade, Consistência, Pontualidade e Integridade Volumétrica.

- Single-pass Spark: todas as métricas da Silver são agregadas em um único `df.agg(...)`.
- Severidades: `CRITICAL` aciona circuit breaker (`DataQualityError`, exit code 2);
  `WARNING` gera alerta sem interromper o pipeline.
- Saída JSON estruturada (CloudWatch, QuickSight, E-mail, Teams ou Slack).
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence
from urllib.parse import urlparse

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s - %(message)s")
logger = logging.getLogger("data_quality_clientes")

PHONE_PATTERN = r"^\(\d{2}\)\d{5}-\d{4}$"
EXPECTED_COLUMNS = (
    "cod_cliente", "nm_cliente", "nm_pais_cliente", "nm_cidade_cliente", "nm_rua_cliente",
    "num_casa_cliente", "num_telefone_cliente", "dt_nascimento_cliente", "dt_atualizacao",
    "tp_pessoa", "vl_renda",
)
DAMA_DIMENSIONS = (
    "Completude", "Unicidade", "Validade", "Consistência", "Pontualidade", "Integridade Volumétrica",
)

# Thresholds de negócio (ajustáveis em um único ponto)
MAX_TELEFONE_NULL_PCT = 15.0
MAX_STALENESS_DAYS = 30
MIN_ROWS = 1
MIN_BRONZE_RETENTION_PCT = 50.0


class DataQualityError(RuntimeError):
    """Circuit breaker disparado quando há falha de severidade CRITICAL."""


@dataclass(frozen=True)
class DQConfig:
    """Parâmetros de execução do job de Data Quality."""

    silver_path: str = "s3://bucket-silver/tb_cliente"
    silver_table: str = "db_silver.tb_cliente"
    anomesdia: str = ""
    bronze_path: Optional[str] = None
    report_path: Optional[str] = None
    reference_date: Optional[str] = None
    fail_on_critical: bool = True

    def __post_init__(self) -> None:
        part = self.anomesdia or datetime.now().strftime("%Y%m%d")
        if len(part) != 8 or not part.isdigit():
            raise ValueError(f"Partição anomesdia inválida: '{part}'. Esperado YYYYMMDD.")
        ref = self.reference_date or datetime.strptime(part, "%Y%m%d").strftime("%Y-%m-%d")
        datetime.strptime(part, "%Y%m%d")
        datetime.strptime(ref, "%Y-%m-%d")
        object.__setattr__(self, "anomesdia", part)
        object.__setattr__(self, "reference_date", ref)


def partition_path(base_path: str, anomesdia: str) -> str:
    """Resolve o caminho direto da partição física `anomesdia=<YYYYMMDD>`."""
    return f"{base_path.rstrip('/')}/anomesdia={anomesdia}"


def collect_silver_metrics(df: DataFrame, reference_date: str) -> Dict[str, Any]:
    """Calcula todas as métricas da tabela Silver em um único scan (`df.agg`)."""
    ref = F.to_date(F.lit(reference_date))
    age = F.months_between(ref, F.col("dt_nascimento_cliente")) / F.lit(12.0)

    def count_if(cond: Column, alias: str) -> Column:
        return F.coalesce(F.sum(F.when(cond, 1).otherwise(0)), F.lit(0)).alias(alias)

    req_null = (
        F.col("cod_cliente").isNull() | F.col("nm_cliente").isNull()
        | (F.trim(F.col("nm_cliente")) == "") | F.col("dt_nascimento_cliente").isNull()
        | F.col("dt_atualizacao").isNull() | F.col("tp_pessoa").isNull() | F.col("vl_renda").isNull()
    )
    bad_phone = F.col("num_telefone_cliente").isNotNull() & ~F.col("num_telefone_cliente").rlike(PHONE_PATTERN)
    future_dt = (F.col("dt_atualizacao") > ref) | (F.col("dt_nascimento_cliente") > ref)

    return df.agg(
        F.count(F.lit(1)).alias("total_rows"),
        F.countDistinct("cod_cliente").alias("distinct_cod"),
        count_if(req_null, "required_missing"),
        count_if(F.col("num_telefone_cliente").isNull(), "null_telefone"),
        count_if(F.col("cod_cliente") <= 0, "invalid_cod"),
        count_if(F.col("nm_cliente") != F.upper(F.trim(F.col("nm_cliente"))), "invalid_upper"),
        count_if(bad_phone, "invalid_telefone"),
        count_if(~F.col("tp_pessoa").isin("PF", "PJ"), "invalid_tp_pessoa"),
        count_if(F.col("vl_renda") <= 0, "invalid_renda"),
        count_if(F.col("dt_atualizacao") < F.col("dt_nascimento_cliente"), "atu_before_nasc"),
        count_if((age < 18) | (age > 120), "age_out_of_range"),
        count_if(future_dt, "future_dates"),
        F.max("dt_atualizacao").alias("max_dt_atualizacao"),
    ).collect()[0].asDict(recursive=True)


def _check(
    name: str, dim: str, sev: str, passed: bool, value: Any,
    threshold: str, failed: int, total: int, message: str,
) -> Dict[str, Any]:
    return {
        "name": name, "dimension": dim, "severity": sev,
        "status": "PASSED" if passed else "FAILED", "metric_value": value,
        "threshold": threshold, "failed_records": failed, "total_records": total,
        "failure_rate_pct": round((failed / total) * 100.0, 2) if total > 0 else 0.0,
        "message": message,
    }


def evaluate_checks(
    m: Dict[str, Any], cfg: DQConfig, bronze_rows: Optional[int] = None,
) -> List[Dict[str, Any]]:
    """Avalia as métricas do single-pass nas 6 dimensões DAMA."""
    total = int(m["total_rows"] or 0)
    dups = max(total - int(m["distinct_cod"] or 0), 0)

    # Regras tolerância zero (0 registros inválidos)
    zero_rules = [
        ("completeness_required_fields", "Completude", "CRITICAL", int(m["required_missing"]), "Campos obrigatórios preenchidos."),
        ("uniqueness_cod_cliente", "Unicidade", "CRITICAL", dups, "Chave cod_cliente única (0 duplicidades)."),
        ("validity_cod_cliente_positive", "Validade", "CRITICAL", int(m["invalid_cod"]), "cod_cliente > 0."),
        ("validity_nome_uppercase", "Validade", "CRITICAL", int(m["invalid_upper"]), "nm_cliente em UPPER/TRIM."),
        ("validity_telefone_pattern", "Validade", "CRITICAL", int(m["invalid_telefone"]), "Telefone no padrão (NN)NNNNN-NNNN."),
        ("validity_tp_pessoa_domain", "Validade", "CRITICAL", int(m["invalid_tp_pessoa"]), "tp_pessoa em ('PF', 'PJ')."),
        ("validity_vl_renda_positive", "Validade", "CRITICAL", int(m["invalid_renda"]), "vl_renda > 0."),
        ("consistency_dt_atualizacao_ge_nasc", "Consistência", "CRITICAL", int(m["atu_before_nasc"]), "dt_atualizacao >= dt_nascimento_cliente."),
        ("consistency_idade_cadastral", "Consistência", "WARNING", int(m["age_out_of_range"]), "Idade cadastral entre 18 e 120 anos."),
        ("timeliness_no_future_dates", "Pontualidade", "CRITICAL", int(m["future_dates"]), f"Sem datas futuras (> {cfg.reference_date})."),
    ]
    checks = [
        _check(n, d, s, f == 0, f, "0 inválidos", f, total, desc if f == 0 else f"{f} registro(s) violaram: {desc}")
        for n, d, s, f, desc in zero_rules
    ]

    # Completude (WARNING): taxa de nulos em telefone pós-higienização Silver
    null_tel = int(m["null_telefone"] or 0)
    null_pct = round((null_tel / total) * 100.0, 2) if total > 0 else 0.0
    checks.append(_check(
        "completeness_telefone_null_rate", "Completude", "WARNING", null_pct <= MAX_TELEFONE_NULL_PCT,
        null_pct, f"<= {MAX_TELEFONE_NULL_PCT}%", null_tel, total, f"Telefones nulos: {null_pct}% ({null_tel}/{total}).",
    ))

    # Pontualidade (WARNING): SLA de frescor da última atualização
    max_dt: Optional[date] = m.get("max_dt_atualizacao")
    ref_dt = datetime.strptime(cfg.reference_date or "", "%Y-%m-%d").date()
    staleness = (ref_dt - max_dt).days if max_dt else None
    fresh_ok = staleness is not None and 0 <= staleness <= MAX_STALENESS_DAYS
    checks.append(_check(
        "timeliness_freshness_sla", "Pontualidade", "WARNING", fresh_ok, staleness,
        f"<= {MAX_STALENESS_DAYS} dias", 0 if fresh_ok else 1, 1, f"Última dt_atualizacao={max_dt} (defasagem={staleness}d vs. {ref_dt}).",
    ))

    # Integridade Volumétrica: volume mínimo + reconciliação opcional com Bronze
    vol_ok = total >= MIN_ROWS
    checks.append(_check("volumetric_min_rows", "Integridade Volumétrica", "CRITICAL", vol_ok, total, f">= {MIN_ROWS}", 0 if vol_ok else 1, 1, f"Volume Silver: {total} registro(s)."))
    if bronze_rows is not None:
        le_ok = total <= bronze_rows
        ret_pct = round((total / bronze_rows) * 100.0, 2) if bronze_rows > 0 else 0.0
        ret_ok = ret_pct >= MIN_BRONZE_RETENTION_PCT
        checks.append(_check("volumetric_silver_le_bronze", "Integridade Volumétrica", "CRITICAL", le_ok, total, f"<= {bronze_rows} (Bronze)", 0 if le_ok else total - bronze_rows, max(bronze_rows, 1), f"Bronze -> Silver: {bronze_rows} -> {total}."))
        checks.append(_check("volumetric_bronze_retention", "Integridade Volumétrica", "WARNING", ret_ok, ret_pct, f">= {MIN_BRONZE_RETENTION_PCT}%", 0 if ret_ok else 1, 1, f"Retenção Bronze -> Silver: {ret_pct}% ({total}/{bronze_rows})."))
    return checks


def build_report(
    checks: List[Dict[str, Any]], cfg: DQConfig, total_rows: int, bronze_rows: Optional[int],
) -> Dict[str, Any]:
    """Monta JSON estruturado pronto para CloudWatch, QuickSight e alertas (E-mail/Teams/Slack)."""
    crit = [c for c in checks if c["status"] == "FAILED" and c["severity"] == "CRITICAL"]
    warn = [c for c in checks if c["status"] == "FAILED" and c["severity"] == "WARNING"]
    passed = len(checks) - len(crit) - len(warn)
    status = "FAILED" if crit else ("PASSED_WITH_WARNINGS" if warn else "PASSED")
    score = round((passed / len(checks)) * 100.0, 2) if checks else 0.0
    sev = "CRITICAL" if crit else ("WARNING" if warn else "OK")
    dims = {
        d: {
            "total": sum(1 for c in checks if c["dimension"] == d),
            "passed": sum(1 for c in checks if c["dimension"] == d and c["status"] == "PASSED"),
            "failed_critical": sum(1 for c in crit if c["dimension"] == d),
            "failed_warning": sum(1 for c in warn if c["dimension"] == d),
        }
        for d in DAMA_DIMENSIONS
    }
    return {
        "execution_timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "dataset": cfg.silver_table,
        "source_path": partition_path(cfg.silver_path, cfg.anomesdia),
        "anomesdia": cfg.anomesdia,
        "reference_date": cfg.reference_date,
        "overall_status": status,
        "circuit_breaker_triggered": bool(crit and cfg.fail_on_critical),
        "summary": {
            "total_records": total_rows, "bronze_records": bronze_rows, "total_checks": len(checks),
            "passed_checks": passed, "failed_critical": len(crit), "failed_warning": len(warn), "quality_score_pct": score,
        },
        "dimensions_summary": dims,
        "checks": checks,
        "alert_payload": {
            "severity": sev,
            "title": f"[DQ {sev}] {cfg.silver_table} (anomesdia={cfg.anomesdia})",
            "summary": f"Status={status} | Score={score}% | Registros={total_rows} | Critical={len(crit)} | Warning={len(warn)}",
            "failed_checks": [{"name": c["name"], "dimension": c["dimension"], "severity": c["severity"], "message": c["message"]} for c in crit + warn],
        },
    }


def save_report(report: Dict[str, Any], report_path: str) -> None:
    """Salva o relatório JSON localmente ou no S3 (`s3://bucket/prefix`)."""
    body = json.dumps(report, ensure_ascii=False, indent=2)
    fname = f"dq_report_anomesdia={report['anomesdia']}.json"
    if report_path.startswith("s3://"):
        import boto3  # type: ignore[import-not-found]
        u = urlparse(report_path)
        key = u.path.lstrip("/")
        if not key.lower().endswith(".json"):
            key = f"{key.rstrip('/')}/{fname}" if key else fname
        boto3.client("s3").put_object(Bucket=u.netloc, Key=key, Body=body.encode("utf-8"), ContentType="application/json")
        return
    target = Path(report_path)
    target = target / fname if target.suffix.lower() != ".json" else target
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(body + "\n", encoding="utf-8")


def run_data_quality(spark: SparkSession, cfg: DQConfig) -> Dict[str, Any]:
    """Executa a validação na partição Silver, emite/salva JSON e aplica circuit breaker."""
    df_silver = spark.read.parquet(partition_path(cfg.silver_path, cfg.anomesdia))
    missing = [c for c in EXPECTED_COLUMNS if c not in df_silver.columns]
    schema_check = _check("validity_schema_contract", "Validade", "CRITICAL", not missing, len(missing), "0 ausentes", len(missing), len(EXPECTED_COLUMNS), "Schema Silver íntegro." if not missing else f"Colunas ausentes: {missing}")

    bronze_rows: Optional[int] = None
    if missing:
        checks, total_rows = [schema_check], 0
    else:
        metrics = collect_silver_metrics(df_silver, cfg.reference_date or "")
        total_rows = int(metrics["total_rows"] or 0)
        if cfg.bronze_path:
            bronze_rows = spark.read.parquet(partition_path(cfg.bronze_path, cfg.anomesdia)).count()
        checks = [schema_check, *evaluate_checks(metrics, cfg, bronze_rows)]

    report = build_report(checks, cfg, total_rows, bronze_rows)
    logger.info("DQ_REPORT_JSON %s", json.dumps(report, ensure_ascii=False))
    if cfg.report_path:
        save_report(report, cfg.report_path)

    if report["summary"]["failed_critical"] > 0:
        logger.error("ALERTA CRITICAL: %s", report["alert_payload"]["summary"])
        if cfg.fail_on_critical:
            raise DataQualityError(f"Circuit breaker acionado: {report['alert_payload']['summary']}")
    elif report["summary"]["failed_warning"] > 0:
        logger.warning("ALERTA WARNING: %s", report["alert_payload"]["summary"])
    else:
        logger.info("Data Quality aprovado: %s", report["alert_payload"]["summary"])
    return report


def parse_args(argv: Optional[Sequence[str]] = None) -> DQConfig:
    """Faz parsing dos argumentos CLI / parâmetros de Job AWS Glue."""
    p = argparse.ArgumentParser(description="Motor de Data Quality (6 dimensões DAMA) - Silver tb_cliente.")
    for flag, default in [("--silver-path", "s3://bucket-silver/tb_cliente"), ("--bronze-path", None), ("--anomesdia", ""), ("--reference-date", None), ("--report-path", None)]:
        p.add_argument(flag, default=default)
    p.add_argument("--no-circuit-breaker", action="store_true")
    a, _ = p.parse_known_args(argv)
    return DQConfig(silver_path=a.silver_path, bronze_path=a.bronze_path, anomesdia=a.anomesdia, reference_date=a.reference_date, report_path=a.report_path, fail_on_critical=not a.no_circuit_breaker)


def main(argv: Optional[Sequence[str]] = None) -> None:
    """Ponto de entrada (AWS Glue ou execução local via Docker/spark-submit)."""
    cfg = parse_args(argv)
    spark = SparkSession.builder.appName("dq_silver_tb_cliente").config("spark.sql.adaptive.enabled", "true").getOrCreate()
    try:
        run_data_quality(spark, cfg)
    except DataQualityError as exc:
        logger.error("%s", exc)
        sys.exit(2)
    finally:
        spark.stop()


if __name__ == "__main__":
    main(sys.argv[1:])
