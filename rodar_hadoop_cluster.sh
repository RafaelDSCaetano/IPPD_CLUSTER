#!/bin/bash
set -e

# ==============================================================================
# Reproducao completa da parte de HADOOP MAPREDUCE no Cluster LUPS (1 Master + 3 Workers)
# Uso:
#   bash rodar_hadoop_cluster.sh                 # Validacao + Benchmark completo (10k, 1M, 10M)
#   bash rodar_hadoop_cluster.sh --so-validacao  # Apenas compilacao + validacao rapida (Q1, Q2, Q3)
# ==============================================================================

SO_VALIDACAO=false
if [ "${1:-}" = "--so-validacao" ]; then
    SO_VALIDACAO=true
fi

BASE_DIR="$(cd "$(dirname "$0")" && pwd)"
if [ ! -f "$BASE_DIR/gerar_logs.py" ] && [ -f "$BASE_DIR/../gerar_logs.py" ]; then
    BASE_DIR="$(cd "$BASE_DIR/.." && pwd)"
fi

if [ -d "$BASE_DIR/hadoop/src" ]; then
    JAVA_SRC_DIR="$BASE_DIR/hadoop/src"
else
    JAVA_SRC_DIR="$BASE_DIR/hadoop"
fi

echo "=========================================="
echo "1) Verificando/Iniciando Cluster Hadoop (HDFS + YARN)"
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
echo "2) Compilando Q1, Q2 e Q3 (Java MapReduce)"
echo "=========================================="
rm -rf "$BASE_DIR/hadoop/build" "$BASE_DIR/hadoop/logs-mapreduce.jar"
mkdir -p "$BASE_DIR/hadoop/build"
javac -encoding UTF-8 -classpath "$(hadoop classpath)" -d "$BASE_DIR/hadoop/build" "$JAVA_SRC_DIR"/*.java
jar -cvf "$BASE_DIR/hadoop/logs-mapreduce.jar" -C "$BASE_DIR/hadoop/build" .

echo "=========================================="
echo "3) Carregando logs_exemplo.csv no HDFS"
echo "=========================================="
hdfs dfs -mkdir -p /dados/logs
hdfs dfs -put -f "$BASE_DIR/logs_exemplo.csv" /dados/logs/

echo "=========================================="
echo "4) Validacao Hadoop MapReduce (Q1, Q2, Q3)"
echo "=========================================="
hdfs dfs -rm -r -f /resultados/validacao_hadoop >/dev/null 2>&1 || true

hadoop jar "$BASE_DIR/hadoop/logs-mapreduce.jar" Q1TotalAcessos \
    /dados/logs/logs_exemplo.csv /resultados/validacao_hadoop/q1

hadoop jar "$BASE_DIR/hadoop/logs-mapreduce.jar" Q2AcessosPorIP \
    /dados/logs/logs_exemplo.csv /resultados/validacao_hadoop/q2

hadoop jar "$BASE_DIR/hadoop/logs-mapreduce.jar" Q3AcessosPorStatus \
    /dados/logs/logs_exemplo.csv /resultados/validacao_hadoop/q3

echo "--- Hadoop Q1 ---"
hdfs dfs -cat /resultados/validacao_hadoop/q1/part-*
echo "--- Hadoop Q2 ---"
hdfs dfs -cat /resultados/validacao_hadoop/q2/part-* | sort
echo "--- Hadoop Q3 ---"
hdfs dfs -cat /resultados/validacao_hadoop/q3/part-* | sort

if [ "$SO_VALIDACAO" = true ]; then
    echo ">>> Validacao concluida (--so-validacao)."
    exit 0
fi

echo "=========================================="
echo "5) Gerando bases (10k, 1M, 10M) e enviando ao HDFS"
echo "=========================================="
mkdir -p "$BASE_DIR/dados" "$BASE_DIR/resultados"
[ -f "$BASE_DIR/dados/logs_10k.csv" ] || python3 "$BASE_DIR/gerar_logs.py" --registros 10000    --saida "$BASE_DIR/dados/logs_10k.csv"
[ -f "$BASE_DIR/dados/logs_1m.csv"  ] || python3 "$BASE_DIR/gerar_logs.py" --registros 1000000  --saida "$BASE_DIR/dados/logs_1m.csv"
[ -f "$BASE_DIR/dados/logs_10m.csv" ] || python3 "$BASE_DIR/gerar_logs.py" --registros 10000000 --saida "$BASE_DIR/dados/logs_10m.csv"

hdfs dfs -put -f "$BASE_DIR/dados/logs_10k.csv" "$BASE_DIR/dados/logs_1m.csv" "$BASE_DIR/dados/logs_10m.csv" /dados/logs/
hdfs dfs -ls -h /dados/logs

echo "=========================================="
echo "6) Benchmark Q2 no Hadoop (3 execucoes + mediana)"
echo "=========================================="
OUT_CSV="$BASE_DIR/resultados/tempos_hadoop.csv"
echo "framework,registros,paralelismo,exec1_s,exec2_s,exec3_s,mediana_s" > "$OUT_CSV"

mediana() {
    python3 -c "import statistics, sys; print(f'{statistics.median([float(x) for x in sys.argv[1:]]):.2f}')" "$@"
}

medir_hadoop() {
    local label=$1
    local arq=$2
    local reduces=$3
    local tempos=()

    for run in 1 2 3; do
        hdfs dfs -rm -r -f /resultados/bench_hadoop_q2 >/dev/null 2>&1 || true
        local t0 t1 dt
        t0=$(date +%s.%N)
        hadoop jar "$BASE_DIR/hadoop/logs-mapreduce.jar" Q2AcessosPorIP \
            -D mapreduce.job.reduces="$reduces" \
            "/dados/logs/$arq" /resultados/bench_hadoop_q2 >/dev/null 2>&1
        t1=$(date +%s.%N)
        dt=$(python3 -c "print(f'{$t1 - $t0:.2f}')")
        echo "  [Hadoop | $label | reduces=$reduces] Exec $run: ${dt}s"
        tempos+=("$dt")
    done

    local med
    med=$(mediana "${tempos[@]}")
    echo "Hadoop,$label,reduces=$reduces,${tempos[0]},${tempos[1]},${tempos[2]},$med" >> "$OUT_CSV"
    echo "  => Mediana: ${med}s"
}

# Experimento 1: Volume crescente (reduces=2)
medir_hadoop "10k" "logs_10k.csv" 2
medir_hadoop "1M"  "logs_1m.csv"  2
medir_hadoop "10M" "logs_10m.csv" 2

# Experimento 2: Paralelismo em 10M (reduces=1 e reduces=4)
medir_hadoop "10M" "logs_10m.csv" 1
medir_hadoop "10M" "logs_10m.csv" 4

echo "=========================================="
echo "Resultados Hadoop salvos em: $OUT_CSV"
echo "=========================================="
cat "$OUT_CSV"
