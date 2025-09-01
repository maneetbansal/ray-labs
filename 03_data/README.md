# Lab: Ray Data — Ingest, Transform, Aggregate, Write


**What you’ll learn**
- Create datasets from CSV/Parquet or from pandas DataFrames.
- Transform with `filter`, `map`, and `batch_map`.
- Shuffle/repartition to balance work.
- Aggregate with `groupby().aggregate(...)`.
- Write partitioned Parquet for downstream consumption.


## Run (synthetic data)
From repo root with your venv active:


```bash

python 03_data/main.py --rows 300000 --out 03_data/out
