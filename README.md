# BigQuery Iceberg TPC-H Benchmarks

Benchmarks BigQuery's performance querying **Apache Iceberg external tables** vs **native BigQuery tables** using the full TPC-H SF10 benchmark (22 queries, ~60M row LINEITEM).

## Key Results

On TPC-H SF10 (us-east4), Iceberg external tables achieve **parity or better performance** on the majority of queries, with several showing Iceberg outperforming native BQ by 60-78%:

| Best Iceberg Queries | Slot Time Diff |
|---------------------|---------------|
| Q3: Shipping Priority | -78% |
| Q10: Returned Item Reporting | -70% |
| Q5: Local Supplier Volume | -68% |
| Q6: Forecasting Revenue | -63% |
| Q15: Top Supplier | -59% |

## Iceberg Table Setup

The TPC-H SF10 Iceberg tables are publicly available at:

```
gs://nl-bq-iceberg-benchmarks/iceberg_spark/tpch/
```

Tables: `lineitem`, `orders`, `customer`, `part`, `partsupp`, `supplier`, `nation`, `region`

- **Format**: Apache Iceberg v2 with Parquet data files
- **File sizes**: ~300MB per file (8 files for LINEITEM, fewer for smaller tables)
- **Data types**: INT32/DOUBLE (native Parquet types, no DECIMAL(38,0))
- **Sorting**: LINEITEM sorted by `L_SHIPDATE`, ORDERS sorted by `O_ORDERDATE`
- **Source**: Snowflake TPC-H SF10 sample data, exported via `COPY INTO`

## Running the Benchmark

### Prerequisites

1. A GCP project with BigQuery enabled
2. A BigQuery [Cloud Resource Connection](https://cloud.google.com/bigquery/docs/create-cloud-resource-connection) in `us-east4` with read access to the public GCS bucket

### Steps

1. Open `bq_standalone_benchmark.sql` in the BigQuery UI
2. Update the project/connection references if not using `bq-iceberg-benchmarks`
3. Run **STEP 1** to create the schema, external Iceberg tables, and native copies
4. Run each query block in **STEP 2** sequentially (NATIVE, ICEBERG, then RECORD RESULTS)
5. Run **STEP 3** to view the results table

## How It Works

The benchmark:
1. Creates external Iceberg tables pointing to public GCS metadata
2. Creates native BQ copies (for fair baseline comparison)
3. Runs each TPC-H query against both table types
4. Records performance from `INFORMATION_SCHEMA.JOBS` after each pair