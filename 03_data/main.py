import argparse
import os
from datetime import datetime, timedelta
import random
from typing import Dict, Any

from ray.data.aggregate import Sum, Count, Mean
import ray
import pandas as pd




# -----------------------------
# Synthetic dataset generator
# -----------------------------


def make_orders_df(rows: int, seed: int = 0) -> pd.DataFrame:
    rng = random.Random(seed)
    start = datetime(2025, 1, 1)
    countries = ["US", "GB", "CA", "DE", "IN", "SG"]
    products = ["basic", "pro", "enterprise"]


    data = []
    for i in range(rows):
        ts = start + timedelta(minutes=i % 10_000)
        rec = {
            "order_id": i,
            "user_id": rng.randint(1, 50_000),
            "country": rng.choice(countries),
            "product": rng.choice(products),
            "amount": round(max(0.0, rng.gauss(100.0, 30.0)), 2),
            "timestamp": ts.isoformat(),
        }
        data.append(rec)
    return pd.DataFrame(data)



# -----------------------------
def run_etl(n_rows: int, out_dir: str, csv_in: str | None = None) -> Dict[str, Any]:
    ray.init(ignore_reinit_error=True)


    if csv_in:
        print(f"\n[load] reading CSV: {csv_in}")
        ds = ray.data.read_csv(csv_in)
    else:
        print(f"\n[load] generating synthetic DataFrame with {n_rows} rows…")
        df = make_orders_df(n_rows)
        ds = ray.data.from_pandas(df).repartition(8)


    ds = ds.materialize()

    print("[info] blocks:", ds.num_blocks())
    print("[info] schema:\n", ds.schema())
    print("[peek] first 3:", ds.take(3))


    # Filter out tiny amounts; normalize product; compute derived column (tax)
    ds2 = (
        ds.filter(lambda r: r["amount"] >= 20.0)
        .map(lambda r: {**r, "product": str(r["product"]).lower()})
        .map(lambda r: {**r, "tax": round(0.08 * float(r["amount"]), 2)})
    )


    # Batch transform: discount for US "pro" orders to demo batch ops
    def apply_discounts(batch: pd.DataFrame) -> pd.DataFrame:
        mask = (batch["country"] == "US") & (batch["product"] == "pro")
        batch.loc[mask, "amount"] = (batch.loc[mask, "amount"] * 0.9).round(2)
        return batch


    ds3 = ds2.map_batches(apply_discounts, batch_format="pandas")


    # Shuffle (simulates randomization / repartitioning)
    ds3 = ds3.random_shuffle()


    # Aggregation: revenue by country & product
    agg = (
        ds3.groupby(["country", "product"]).aggregate(
           Sum("amount", alias_name="total_amount"),
           Count("order_id", alias_name="orders"),
           Mean("amount", alias_name="avg_amount"),
        )
    )


    print("\n[agg] sample:")
    for row in agg.take(10):
        print(row)


    # Write detailed records to Parquet partitioned by country
    out_path = os.path.join(out_dir, "orders_parquet")
    print(f"\n[write] writing parquet to: {out_path}")

    # schema = pa.schema([pa.field("country", pa.string())])
    # part = pyds.partitioning(schema=schema, flavor="hive") # creates one dir per country
    # ds3.write_parquet(out_path, partitioning=part) 
    ds3.write_parquet(out_path, partition_cols=["country"])


    # Materialize the aggregation and return head as pandas for quick inspection
    agg_pd = agg.to_pandas()
    print("\n[agg] head:\n", agg_pd.head())


    return {
        "input_rows": ds.count(),
        "filtered_rows": ds2.count(),
        "output_rows": ds3.count(),
        "parquet_dir": out_path,
        "agg_rows": len(agg_pd),
    }


def main():
    ap = argparse.ArgumentParser(description="Ray Data ETL demo")
    ap.add_argument("--rows", type=int, default=200_000, help="synthetic rows to generate if no CSV is provided")
    ap.add_argument("--csv", type=str, default=None, help="optional path to a CSV to read instead of synthetic data")
    ap.add_argument("--out", type=str, default="03_data/out", help="output directory for parquet")
    args = ap.parse_args()


    stats = run_etl(args.rows, args.out, args.csv)


    print("\n[done] stats:")
    for k, v in stats.items():
        print(f" {k}: {v}")




if __name__ == "__main__":
    main()
