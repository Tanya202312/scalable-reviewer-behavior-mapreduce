#!/bin/bash
set -euo pipefail

INPUT="$1"
OUTPUT="$2"
REDUCERS="$3"
RUN_ID="$4"

BUCKET="${PROJECT_BUCKET:?Set PROJECT_BUCKET to s3://your-bucket}"
LOG_FILE="job2_${RUN_ID}.log"

START=$(date +%s)

hadoop jar /usr/lib/hadoop-mapreduce/hadoop-streaming.jar \
    -D mapreduce.job.name="REI_RPI_${RUN_ID}" \
    -D mapreduce.job.reduces="$REDUCERS" \
    -files "$BUCKET/scripts/mapper_rei_rpi.py,$BUCKET/scripts/reducer_rei_rpi.py" \
    -mapper "python3 mapper_rei_rpi.py" \
    -reducer "python3 reducer_rei_rpi.py" \
    -input "$INPUT" \
    -output "$OUTPUT" \
    2>&1 | tee "$LOG_FILE"

END=$(date +%s)
RUNTIME=$((END - START))

echo "Runtime: $RUNTIME seconds" | tee -a "$LOG_FILE"
echo "Reducers: $REDUCERS" | tee -a "$LOG_FILE"
echo "Input: $INPUT" | tee -a "$LOG_FILE"
echo "Output: $OUTPUT" | tee -a "$LOG_FILE"

aws s3 cp "$LOG_FILE" "$BUCKET/benchmarks/$LOG_FILE"

hadoop fs -cp "$OUTPUT" "$BUCKET/results/"
