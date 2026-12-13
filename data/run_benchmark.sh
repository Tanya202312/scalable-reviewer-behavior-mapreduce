#!/bin/bash
set -euo pipefail

WORKERS="${1:-}"

if [[ "$WORKERS" != "2" && "$WORKERS" != "3" ]]; then
    echo "Usage: bash run_benchmark.sh 2|3"
    exit 1
fi

BUCKET="${PROJECT_BUCKET:?Set PROJECT_BUCKET to s3://your-bucket}"
STREAMING="/usr/lib/hadoop-mapreduce/hadoop-streaming.jar"

HDFS_ROOT="/experiments/${WORKERS}_workers"
S3_ROOT="$BUCKET/results/experiments/${WORKERS}_workers"

WORK_DIR=$(mktemp -d)
cd "$WORK_DIR"

export HADOOP_ROOT_LOGGER=INFO,console

# --------------------------------------------------
# Prepare input datasets in HDFS
# --------------------------------------------------

hadoop fs -mkdir -p /data "$HDFS_ROOT"

for FILE in books_cleaned.tsv books_sample_3m.tsv; do
    if ! hadoop fs -test -e "/data/$FILE"; then
        hadoop fs -cp "$BUCKET/data/$FILE" "/data/$FILE"
    fi
done

# --------------------------------------------------
# Execute one MapReduce job
# --------------------------------------------------

run_job() {

    local JOB="$1"
    local INPUT="$2"
    local OUTPUT="$3"
    local MAPPER="$4"
    local REDUCER="$5"
    local REDUCERS="$6"

    local LOG="${JOB}.log"
    local START
    local END
    local RUNTIME

    echo "Starting $JOB"

    START=$(date +%s%3N)

    hadoop jar "$STREAMING" \
        -D mapreduce.job.name="$JOB" \
        -D mapreduce.job.reduces="$REDUCERS" \
        -files "$BUCKET/scripts/$MAPPER,$BUCKET/scripts/$REDUCER" \
        -mapper "python3 $MAPPER" \
        -reducer "python3 $REDUCER" \
        -input "$INPUT" \
        -output "$OUTPUT" \
        2>&1 | tee "$LOG"

    END=$(date +%s%3N)

    RUNTIME=$(awk -v s="$START" -v e="$END" \
        'BEGIN {printf "%.3f", (e-s)/1000}')

    echo "Runtime: $RUNTIME seconds" | tee -a "$LOG"

    echo "$RUNTIME" > "${JOB}.runtime"

    echo "Completed $JOB"
}

# --------------------------------------------------
# Collect Hadoop counters
# --------------------------------------------------

get_shuffle() {

    local JOB="$1"
    local LOG="${JOB}.log"
    local JOB_ID
    local VALUE

    JOB_ID=$(grep -oE 'job_[0-9]+_[0-9]+' "$LOG" \
        | tail -1 || true)

    if [[ -n "$JOB_ID" ]]; then

        VALUE=$(mapred job -counter "$JOB_ID" \
            org.apache.hadoop.mapreduce.TaskCounter \
            REDUCE_SHUFFLE_BYTES 2>/dev/null \
            | awk '/^[0-9]+$/ {v=$1} END {print v}' \
            || true)

    else
        VALUE=""
    fi

    if [[ -z "$VALUE" ]]; then

        VALUE=$(awk -F= '/Reduce shuffle bytes=/ {
            v=$2
            gsub(/[[:space:]]/, "", v)
        } END {print v}' "$LOG")

    fi

    echo "${VALUE:-NA}"
}

# --------------------------------------------------
# Benchmark both dataset sizes
# --------------------------------------------------

for DATASET in full_19m sample_3m; do

    if [[ "$DATASET" == "full_19m" ]]; then
        INPUT="/data/books_cleaned.tsv"
        N=19494932
    else
        INPUT="/data/books_sample_3m.tsv"
        N=3000000
    fi

    DATASET_HDFS="$HDFS_ROOT/$DATASET"
    DATASET_S3="$S3_ROOT/$DATASET"

    METRICS="${DATASET}_metrics.csv"

    echo "workers,dataset,records,run,job1_s,job2_s,job3_s,pipeline_s,throughput,job1_shuffle_bytes,job2_shuffle_bytes,job3_shuffle_bytes,total_shuffle_bytes" \
        > "$METRICS"

    for RUN in 01 02 03; do

        RUN_ID="${WORKERS}w_${DATASET}_${RUN}"

        RUN_HDFS="$DATASET_HDFS/run_$RUN"
        RUN_S3="$DATASET_S3/run_$RUN"

        hadoop fs -mkdir -p "$RUN_HDFS"

        echo "===================================="
        echo "Workers: $WORKERS"
        echo "Dataset: $DATASET"
        echo "Run: $RUN"
        echo "===================================="

        J1="${RUN_ID}_job1"
        J2="${RUN_ID}_job2"
        J3="${RUN_ID}_job3"

        # Job 1: NES

        run_job "$J1" \
            "$INPUT" \
            "$RUN_HDFS/job1" \
            mapper_nes.py reducer_nes.py 4

        # Job 2: REI, RPI and profiles

        run_job "$J2" \
            "$RUN_HDFS/job1" \
            "$RUN_HDFS/job2" \
            mapper_rei_rpi.py reducer_rei_rpi.py 4

        # Job 3: Profile aggregation

        run_job "$J3" \
            "$RUN_HDFS/job2" \
            "$RUN_HDFS/job3" \
            mapper_profiles.py reducer_profiles.py 1

        # Collect runtimes

        T1=$(cat "${J1}.runtime")
        T2=$(cat "${J2}.runtime")
        T3=$(cat "${J3}.runtime")

        TOTAL=$(awk -v a="$T1" -v b="$T2" -v c="$T3" \
            'BEGIN {printf "%.3f", a+b+c}')

        THROUGHPUT=$(awk -v n="$N" -v t="$TOTAL" \
            'BEGIN {printf "%.2f", n/t}')

        # Collect shuffle volumes

        S1=$(get_shuffle "$J1")
        S2=$(get_shuffle "$J2")
        S3=$(get_shuffle "$J3")

        if [[ "$S1" == "NA" || "$S2" == "NA" || "$S3" == "NA" ]]; then
            SHUFFLE_TOTAL="NA"
        else
            SHUFFLE_TOTAL=$((S1+S2+S3))
        fi

        # Save metrics

        echo "$WORKERS,$DATASET,$N,$RUN,$T1,$T2,$T3,$TOTAL,$THROUGHPUT,$S1,$S2,$S3,$SHUFFLE_TOTAL" \
            >> "$METRICS"

        # Save logs and results to S3

        for JOB in "$J1" "$J2" "$J3"; do

            aws s3 cp "${JOB}.log" \
                "$RUN_S3/logs/${JOB}.log"

        done

        for STAGE in job1 job2 job3; do

            hadoop fs -mkdir -p "$RUN_S3/$STAGE"

            hadoop fs -cp "$RUN_HDFS/$STAGE/"* \
                "$RUN_S3/$STAGE/"

        done

        aws s3 cp "$METRICS" \
            "$DATASET_S3/metrics.csv"

        echo "Pipeline runtime: $TOTAL seconds"
        echo "Throughput: $THROUGHPUT records/sec"
        echo "Total shuffle: $SHUFFLE_TOTAL bytes"

        # Release HDFS space after saving results

        hadoop fs -rm -r -skipTrash "$RUN_HDFS"

    done

done

echo "===================================="
echo "BENCHMARK COMPLETED"
echo "Workers: $WORKERS"
echo "Results: $S3_ROOT"
echo "===================================="