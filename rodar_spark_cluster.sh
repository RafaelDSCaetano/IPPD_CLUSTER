#!/bin/bash
set -e

# ==============================================================================
# Reproducao completa da parte de APACHE SPARK (PySpark on YARN) no Cluster LUPS
# Uso:
#   bash rodar_spark_cluster.sh                 # Validacao + Benchmark completo (10k, 1M, 10M)
#   bash rodar_spark_cluster.sh --so-validacao  # Apenas validacao rapida (Q1 a Q5)
# ==============================================================================

SO_VALIDACAO=false
if [ "${1:-}" = "--so-validacao" ]; then
    SO_VALIDACAO=true
fi

BASE_DIR="$(cd "$(dirname "$0")" && pwd)"
if [ ! -f "$BASE_DIR/gerar_logs.py" ] && [ -f "$BASE_DIR/../gerar_logs.py" ]; then
    BASE_DIR="$(cd "$BASE_DIR/.." && pwd)"
fi

HDFS_URI="${HDFS_URI:-hdfs://master:9000}"

echo "=========================================="
echo "1) Verificando/Iniciando Cluster (HDFS + YARN)"
echo "=========================================="
if ! hdfs dfs -ls / >/dev/null 2>&1; then
    if [ -x "$HOME/iniciar-cluster.sh" ]; then
        "$HOME/iniciar-cluster.sh"
    else
        start-dfs.sh
        start-yarn.sh
        hdfs dfsadmin -safemode wait
    fi
fi

echo "=========================================="
echo "2) Carregando logs_exemplo.csv no HDFS"
echo "=========================================="
hdfs dfs -mkdir -p /dados/logs
hdfs dfs -put -f "$BASE_DIR/logs_exemplo.csv" /dados/logs/

echo "=========================================="
echo "3) Validacao Apache Spark on YARN (Q1 a Q5)"
echo "=========================================="
hdfs dfs -rm -r -f /resultados/validacao_spark >/dev/null 2>&1 || true

spark-submit --master yarn "$BASE_DIR/spark/consultas_spark.py" \
    --entrada "$HDFS_URI/dados/logs/logs_exemplo.csv" \
    --saida "$HDFS_URI/resultados/validacao_spark" \
    --consulta todas \
    --imprimir

if [ "$SO_VALIDACAO" = true ]; then
    echo ">>> Validacao concluida (--so-validacao)."
    exit 0
fi

echo "=========================================="
echo "4) Gerando bases (10k, 1M, 10M) e enviando ao HDFS"
echo "=========================================="
mkdir -p "$BASE_DIR/dados" "$BASE_DIR/resultados"
[ -f "$BASE_DIR/dados/logs_10k.csv" ] || python3 "$BASE_DIR/gerar_logs.py" --registros 10000    --saida "$BASE_DIR/dados/logs_10k.csv"
[ -f "$BASE_DIR/dados/logs_1m.csv"  ] || python3 "$BASE_DIR/gerar_logs.py" --registros 1000000  --saida "$BASE_DIR/dados/logs_1m.csv"
[ -f "$BASE_DIR/dados/logs_10m.csv" ] || python3 "$BASE_DIR/gerar_logs.py" --registros 10000000 --saida "$BASE_DIR/dados/logs_10m.csv"

hdfs dfs -put -f "$BASE_DIR/dados/logs_10k.csv" "$BASE_DIR/dados/logs_1m.csv" "$BASE_DIR/dados/logs_10m.csv" /dados/logs/
hdfs dfs -ls -h /dados/logs

echo "=========================================="
echo "5) Benchmark Q2 no Spark on YARN (3 execucoes + mediana)"
echo "=========================================="
OUT_CSV="$BASE_DIR/resultados/tempos_spark.csv"
echo "framework,registros,paralelismo,exec1_s,exec2_s,exec3_s,mediana_s" > "$OUT_CSV"

mediana() {
    python3 -c "import statistics, sys; print(f'{statistics.median([float(x) for x in sys.argv[1:]]):.2f}')" "$@"
}

medir_spark() {
    local label=$1
    local arq=$2
    local execs=$3
    local cores=$4
    local tempos=()

    for run in 1 2 3; do
        hdfs dfs -rm -r -f /resultados/bench_spark_q2 >/dev/null 2>&1 || true
        local t0 t1 dt
        t0=$(date +%s.%N)
        spark-submit --master yarn --num-executors "$execs" --executor-cores "$cores" \
            "$BASE_DIR/spark/consultas_spark.py" \
            --entrada "$HDFS_URI/dados/logs/$arq" \
            --saida "$HDFS_URI/resultados/bench_spark_q2" \
            --consulta q2 >/dev/null 2>&1
        t1=$(date +%s.%N)
        dt=$(python3 -c "print(f'{$t1 - $t0:.2f}')")
        echo "  [Spark (YARN) | $label | ${execs}x${cores}] Exec $run: ${dt}s"
        tempos+=("$dt")
    done

    local med
    med=$(mediana "${tempos[@]}")
    echo "Spark,$label,yarn_${execs}x${cores},${tempos[0]},${tempos[1]},${tempos[2]},$med" >> "$OUT_CSV"
    echo "  => Mediana: ${med}s"
}

# Experimento 1: Volume crescente (2 executors x 1 core)
medir_spark "10k" "logs_10k.csv" 2 1
medir_spark "1M"  "logs_1m.csv"  2 1
medir_spark "10M" "logs_10m.csv" 2 1

# Experimento 2: Paralelismo em 10M (1x1 e 2x2)
medir_spark "10M" "logs_10m.csv" 1 1
medir_spark "10M" "logs_10m.csv" 2 2

echo "=========================================="
echo "Resultados Spark salvos em: $OUT_CSV"
echo "=========================================="
cat "$OUT_CSV"
