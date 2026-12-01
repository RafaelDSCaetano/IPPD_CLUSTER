#!/usr/bin/env python3
"""
Consultas analiticas Q1 a Q5 sobre logs de acesso HTTP usando Apache Spark (PySpark DataFrames).

Uso:
    spark-submit consultas_spark.py \
        --entrada hdfs://localhost:9000/dados/logs/logs_exemplo.csv \
        --saida hdfs://localhost:9000/resultados/spark/exemplo \
        --consulta todas \
        --imprimir
"""

import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType


SCHEMA_LOGS = StructType([
    StructField("timestamp", StringType(), True),
    StructField("ip", StringType(), True),
    StructField("recurso", StringType(), True),
    StructField("status", StringType(), True),
    StructField("bytes", LongType(), True),
])


def ler_logs(spark: SparkSession, caminho_entrada: str):
    """Le o CSV do HDFS usando schema explicito e ignorando o cabecalho."""
    return (
        spark.read
        .option("header", "true")
        .schema(SCHEMA_LOGS)
        .csv(caminho_entrada)
    )


def executar_q1(spark: SparkSession, df, caminho_saida: str, imprimir: bool):
    """Q1 — Quantidade total de acessos."""
    total = df.count()
    resultado_df = spark.createDataFrame([(total,)], ["total_acessos"])
    if caminho_saida:
        resultado_df.coalesce(1).write.mode("overwrite").csv(f"{caminho_saida}/q1")
    if imprimir:
        print("=== Q1 — Total de acessos ===")
        print(total)


def executar_q2(df, caminho_saida: str, imprimir: bool):
    """Q2 — Quantidade de acessos por IP."""
    resultado_df = (
        df.groupBy("ip")
        .agg(F.count(F.lit(1)).cast("long").alias("acessos"))
    )
    if caminho_saida:
        resultado_df.write.mode("overwrite").csv(f"{caminho_saida}/q2")
    if imprimir:
        print("=== Q2 — Acessos por IP ===")
        for row in resultado_df.orderBy(F.asc("ip")).collect():
            print(f"{row['ip']},{row['acessos']}")


def executar_q3(df, caminho_saida: str, imprimir: bool):
    """Q3 — Quantidade de acessos por status HTTP."""
    resultado_df = (
        df.groupBy("status")
        .agg(F.count(F.lit(1)).cast("long").alias("acessos"))
    )
    if caminho_saida:
        resultado_df.write.mode("overwrite").csv(f"{caminho_saida}/q3")
    if imprimir:
        print("=== Q3 — Acessos por status ===")
        for row in resultado_df.orderBy(F.asc("status")).collect():
            print(f"{row['status']},{row['acessos']}")


def executar_q4(df, caminho_saida: str, imprimir: bool):
    """Q4 — Soma dos bytes transferidos por recurso."""
    resultado_df = (
        df.groupBy("recurso")
        .agg(F.sum("bytes").cast("long").alias("total_bytes"))
    )
    if caminho_saida:
        resultado_df.write.mode("overwrite").csv(f"{caminho_saida}/q4")
    if imprimir:
        print("=== Q4 — Bytes por recurso ===")
        for row in resultado_df.orderBy(F.asc("recurso")).collect():
            print(f"{row['recurso']},{row['total_bytes']}")


def executar_q5(df, caminho_saida: str, imprimir: bool):
    """Q5 — Dez recursos mais acessados (contagem decrescente, empate lexicografico crescente)."""
    resultado_df = (
        df.groupBy("recurso")
        .agg(F.count(F.lit(1)).cast("long").alias("acessos"))
        .orderBy(F.desc("acessos"), F.asc("recurso"))
        .limit(10)
    )
    if caminho_saida:
        resultado_df.coalesce(1).write.mode("overwrite").csv(f"{caminho_saida}/q5")
    if imprimir:
        print("=== Q5 — Top 10 recursos ===")
        for row in resultado_df.collect():
            print(f"{row['recurso']},{row['acessos']}")


def main():
    parser = argparse.ArgumentParser(description="Consultas analiticas de logs com PySpark")
    parser.add_argument("--entrada", required=True, help="Caminho de entrada (HDFS ou local)")
    parser.add_argument("--saida", default="", help="Diretorio base de saida no HDFS (opcional)")
    parser.add_argument(
        "--consulta",
        choices=["q1", "q2", "q3", "q4", "q5", "todas"],
        default="todas",
        help="Consulta a executar (padrao: todas)",
    )
    parser.add_argument(
        "--imprimir",
        action="store_true",
        help="Imprime os resultados formatados no terminal (util para validacao)",
    )
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName(f"AnaliseLogsSpark-{args.consulta.upper()}")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        df = ler_logs(spark, args.entrada)
        if args.consulta == "todas":
            df.cache()
            executar_q1(spark, df, args.saida, args.imprimir)
            executar_q2(df, args.saida, args.imprimir)
            executar_q3(df, args.saida, args.imprimir)
            executar_q4(df, args.saida, args.imprimir)
            executar_q5(df, args.saida, args.imprimir)
        elif args.consulta == "q1":
            executar_q1(spark, df, args.saida, args.imprimir)
        elif args.consulta == "q2":
            executar_q2(df, args.saida, args.imprimir)
        elif args.consulta == "q3":
            executar_q3(df, args.saida, args.imprimir)
        elif args.consulta == "q4":
            executar_q4(df, args.saida, args.imprimir)
        elif args.consulta == "q5":
            executar_q5(df, args.saida, args.imprimir)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
