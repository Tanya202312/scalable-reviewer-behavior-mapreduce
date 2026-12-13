# Scalable Reviewer Behavior Analysis Using Hadoop MapReduce

Advanced Big Data Tools — Woosong University, December 2026.

This project adapts the two-dimensional reviewer profiling framework to a three-stage Hadoop Streaming pipeline on AWS EMR. It analyzes 19,494,932 Amazon Books reviews from 2,492,837 reviewers and independently validates the distributed results using single-threaded DuckDB.

## Repository structure

| Directory | Contents |
|---|---|
| `data/` | Extraction, deduplication, sampling, local prototypes and cloud benchmark runner |
| `job1/` | Book-level Normalized Extremity Score (NES) |
| `job2/` | Reviewer Extremeness Index (REI), Reviewer Polarity Index (RPI), classification |
| `job3/` | Reviewer profile aggregation |
| `benchmark_analysis/` | 12 distributed runs, shuffle-counter excerpts, metric processing, charts |
| `sequential_validation/` | Six original serial runs, independent SQL implementation, validation summaries and charts |

## Data and methodology

Download the Books review dataset from [Amazon Reviews 2023](https://amazon-reviews-2023.github.io/). Decompress the review JSONL file to `data/Books.jsonl`. The raw dataset and per-review/per-user outputs are not redistributed here; follow the dataset provider's access terms. The pipeline retains `parent_asin` (as `book_id`), `user_id`, `rating` and `timestamp`, removes duplicate reviewer–book pairs (latest timestamp, first input occurrence on ties), and retains reviewers with at least three reviews. Ratings are normalized relative to each book's observed minimum and maximum; a zero range gives NES = 0. REI is the fraction of extreme ratings (NES = ±1); RPI is the difference between positive and negative extreme counts divided by their sum. Undefined RPI is a separate technical category. REI cutoffs are 0.4 and 0.6, and RPI cutoffs are −0.25 and 0.25 (middle categories include their boundaries). The reviewer eligibility filter is reapplied within each experimental input.

## Local setup and data preparation

Python 3.10, Jupyter, DuckDB, pandas, NumPy, Matplotlib and seaborn are required. The recorded DuckDB environment was 2.0.1; hardware and software versions can affect timings and sample generation. Allow sufficient local disk space for the uncompressed dataset and intermediate files.

```bash
python -m pip install -r requirements.txt
cd data
python preprocess_data.py
jupyter notebook
```

In `data_preprocessing.ipynb`, run cells 0–1 and 4–9 (zero-based indices). Cells 2–3 are an earlier optional SQLite prototype, not required for the DuckDB cleaning workflow. Run `python prepare_sample.py` from `data/` to create the seeded 3,000,000-row sample. The expected full TSV contains 19,494,932 rows, with no header and four columns (`book_id`, `user_id`, `rating`, `timestamp`). The sample uses DuckDB reservoir sampling with seed 42; identical input ordering and compatible DuckDB version are necessary to reproduce its membership. The optional `nes_analysis.ipynb` and `reviewer_analysis.ipynb` demonstrate local prototypes.

## Distributed reproduction on AWS EMR

Use an EMR 7.14.0 cluster with Hadoop 3.4.2, one m5.xlarge primary instance and either two or three m5.xlarge core workers (no task nodes), in a region with adequate EC2 quota. The original region was ap-southeast-2. Configure a private S3 bucket, appropriate EMR service and EC2 instance roles, access to the input/scripts/output prefixes, and EMR logging. Do not publish AWS credentials or make the bucket public. Enable idle termination and terminate clusters when finished. AWS usage incurs charges.

From the repository root with the AWS CLI configured:

```bash
export PROJECT_BUCKET=s3://YOUR-PRIVATE-BUCKET
aws s3 cp data/books_cleaned.tsv "$PROJECT_BUCKET/data/books_cleaned.tsv"
aws s3 cp data/books_sample_3m.tsv "$PROJECT_BUCKET/data/books_sample_3m.tsv"
for f in job1/*.py job2/*.py job3/*.py; do
  aws s3 cp "$f" "$PROJECT_BUCKET/scripts/$(basename "$f")"
done
aws s3 cp data/run_benchmark.sh "$PROJECT_BUCKET/scripts/run_benchmark.sh"
```

On each corresponding EMR primary node (or via a command-runner EMR Step using `bash -c`), set the same `PROJECT_BUCKET`, download and execute the runner. The argument must match the actual core worker count; it does not resize the cluster.

```bash
export PROJECT_BUCKET=s3://YOUR-PRIVATE-BUCKET
aws s3 cp "$PROJECT_BUCKET/scripts/run_benchmark.sh" /tmp/run_benchmark.sh
bash /tmp/run_benchmark.sh 2  # on the two-worker cluster
# On the separate three-worker configuration, use 3 instead.
```

The runner loads the inputs into HDFS, executes three jobs for each of two datasets with three repetitions, uses 4/4/1 reducers respectively, and saves outputs, timing logs and metric CSVs in S3. It deletes its completed HDFS run directories after copying results. Use a dedicated project bucket/prefix and fresh experiment paths; existing HDFS job output paths can cause failures, and rerunning against the same S3 prefixes can overwrite results. Pipeline runtime is the sum of job durations, excluding input staging and post-run archival copies. The separate `run_job1.sh` and `run_job2.sh` are earlier execution helpers, not needed by the full benchmark runner.

## Analysis and validation

For distributed analysis, start Jupyter in `benchmark_analysis/` and run `benchmark_analysis.ipynb`. `python combine_metrics.py` reconstructs the recorded benchmark CSV from the four raw timing tables and the retained Hadoop shuffle-counter excerpts. Full infrastructure logs were excluded for privacy. New experiments require newly collected logs/metrics with matching file names and paths.

For published serial performance plots, start Jupyter in `sequential_validation/` and run `published_performance.ipynb`. The official six original measurements are stored in `sequential_benchmark_results.csv`; new timings are saved separately to `sequential_benchmark_rerun.csv` by `sequential_validation.ipynb`.

For full independent validation, first prepare both TSV inputs and execute the distributed pipeline. Download Job 1 and Job 2 part files from a completed **sample_3m** run to `sequential_validation/hadoop_job1_3m/` and `sequential_validation/hadoop_job2_3m/` respectively. For example, using the two-worker configuration:

```bash
cd sequential_validation
aws s3 cp "$PROJECT_BUCKET/results/experiments/2_workers/sample_3m/run_01/job1/" hadoop_job1_3m/ --recursive --exclude '*' --include 'part-*'
aws s3 cp "$PROJECT_BUCKET/results/experiments/2_workers/sample_3m/run_01/job2/" hadoop_job2_3m/ --recursive --exclude '*' --include 'part-*'
```

The archived aggregate Job 3 results are included as `hadoop_profiles_3m.tsv` and `hadoop_profiles_19m.tsv`; for a new experiment, replace these with the corresponding Job 3 part file from each input. Run `sequential_validation.ipynb` in its own directory, in cell order. It uses one DuckDB execution thread. Validation compares NES and reviewer-level results on the sample and aggregate profile counts on both inputs. The historical summary CSVs are provided; detailed inputs must be recreated or retrieved from your own S3 bucket.

## Key results

| Input | DuckDB median (s) | Hadoop 2 workers (s) | Hadoop 3 workers (s) |
|---|---:|---:|---:|
| 3M | 6.132 | 116.083 | 95.367 |
| 19.49M | 57.245 | 203.432 | 159.319 |

Relative Hadoop speedup (2 to 3 workers): 1.217× and 1.277×, respectively. The single-threaded baseline is faster at both tested sizes; the comparison spans different engines and hardware and is not pure parallel speedup. All recorded validation checks matched. Profile C1 accounts for 52.10% of eligible full-dataset reviewers. The AWS account's December cost recorded on December 13 was USD 2.33 (not an isolated benchmark charge).

![Full-dataset reviewer profile heatmap](sequential_validation/reviewer_profile_heatmap.png)

## References

- L. Stracqualursi and P. Agati, “A two-dimensional framework for profiling online reviewer behavior,” PLOS ONE, 2026. https://doi.org/10.1371/journal.pone.0344988
- Amazon Reviews 2023: https://amazon-reviews-2023.github.io/

The repository contains the implementation used for the reported experiments, with portable bucket settings and cleaned publication artifacts. Historical timing data are retained rather than replaced by reruns.
