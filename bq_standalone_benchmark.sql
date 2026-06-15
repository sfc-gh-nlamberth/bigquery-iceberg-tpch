-- =============================================================================
-- TPC-H Full Benchmark: BigQuery Native vs External Iceberg (SF10, all 22 queries)
-- =============================================================================
-- Benchmarks BigQuery performance on Iceberg external tables vs native BQ tables.
-- Results are collected into a benchmark_results table after each query pair.
--
-- Iceberg tables are publicly located at:
-- gs://nl-bq-iceberg-benchmarks/iceberg_spark/tpch/
--
-- This script uses a project and connection called:
-- `bq-iceberg-benchmarks`.`us-east4`.`tpch_benchmark_gcs`
-- Either make a project/connection with this name or rename it in the script
-- Run in us-east4 for best Iceberg performance.
-- 
-- =============================================================================


-- =============================================================================
-- STEP 1: Create schema, results table, external Iceberg tables, native copies
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS `bq-iceberg-benchmarks`.tpch_iceberg_benchmark
OPTIONS (location = 'us-east4');

CREATE OR REPLACE TABLE `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results (
  query_number    INT64,
  query_name      STRING,
  native_slot_ms  INT64,
  iceberg_slot_ms INT64,
  pct_diff        FLOAT64,
  notes           STRING
);

-- External Iceberg tables
CREATE OR REPLACE EXTERNAL TABLE `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice
WITH CONNECTION `bq-iceberg-benchmarks`.`us-east4`.`tpch_benchmark_gcs`
OPTIONS (format = 'ICEBERG', uris = ['gs://nl-bq-iceberg-benchmarks/iceberg_spark/tpch/lineitem/metadata/v3.metadata.json']);

CREATE OR REPLACE EXTERNAL TABLE `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_ice
WITH CONNECTION `bq-iceberg-benchmarks`.`us-east4`.`tpch_benchmark_gcs`
OPTIONS (format = 'ICEBERG', uris = ['gs://nl-bq-iceberg-benchmarks/iceberg_spark/tpch/orders/metadata/v3.metadata.json']);

CREATE OR REPLACE EXTERNAL TABLE `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.partsupp_ice
WITH CONNECTION `bq-iceberg-benchmarks`.`us-east4`.`tpch_benchmark_gcs`
OPTIONS (format = 'ICEBERG', uris = ['gs://nl-bq-iceberg-benchmarks/iceberg_spark/tpch/partsupp/metadata/v3.metadata.json']);

CREATE OR REPLACE EXTERNAL TABLE `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.part_ice
WITH CONNECTION `bq-iceberg-benchmarks`.`us-east4`.`tpch_benchmark_gcs`
OPTIONS (format = 'ICEBERG', uris = ['gs://nl-bq-iceberg-benchmarks/iceberg_spark/tpch/part/metadata/v3.metadata.json']);

CREATE OR REPLACE EXTERNAL TABLE `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.customer_ice
WITH CONNECTION `bq-iceberg-benchmarks`.`us-east4`.`tpch_benchmark_gcs`
OPTIONS (format = 'ICEBERG', uris = ['gs://nl-bq-iceberg-benchmarks/iceberg_spark/tpch/customer/metadata/v3.metadata.json']);

CREATE OR REPLACE EXTERNAL TABLE `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_ice
WITH CONNECTION `bq-iceberg-benchmarks`.`us-east4`.`tpch_benchmark_gcs`
OPTIONS (format = 'ICEBERG', uris = ['gs://nl-bq-iceberg-benchmarks/iceberg_spark/tpch/supplier/metadata/v3.metadata.json']);

CREATE OR REPLACE EXTERNAL TABLE `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_ice
WITH CONNECTION `bq-iceberg-benchmarks`.`us-east4`.`tpch_benchmark_gcs`
OPTIONS (format = 'ICEBERG', uris = ['gs://nl-bq-iceberg-benchmarks/iceberg_spark/tpch/nation/metadata/v3.metadata.json']);

CREATE OR REPLACE EXTERNAL TABLE `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.region_ice
WITH CONNECTION `bq-iceberg-benchmarks`.`us-east4`.`tpch_benchmark_gcs`
OPTIONS (format = 'ICEBERG', uris = ['gs://nl-bq-iceberg-benchmarks/iceberg_spark/tpch/region/metadata/v3.metadata.json']);

-- Native BQ copies
CREATE OR REPLACE TABLE `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat AS SELECT * FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice;
CREATE OR REPLACE TABLE `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_nat AS SELECT * FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_ice;
CREATE OR REPLACE TABLE `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.partsupp_nat AS SELECT * FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.partsupp_ice;
CREATE OR REPLACE TABLE `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.part_nat AS SELECT * FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.part_ice;
CREATE OR REPLACE TABLE `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.customer_nat AS SELECT * FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.customer_ice;
CREATE OR REPLACE TABLE `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_nat AS SELECT * FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_ice;
CREATE OR REPLACE TABLE `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_nat AS SELECT * FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_ice;
CREATE OR REPLACE TABLE `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.region_nat AS SELECT * FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.region_ice;


-- =============================================================================
-- STEP 2: Run benchmark queries
-- For each query: run NATIVE, run ICEBERG, then run the INSERT to record results.
-- =============================================================================


-- ---------------------------------------------------------------------------
-- Q1: Pricing Summary Report (LINEITEM date filter)
-- ---------------------------------------------------------------------------

-- Q1 NATIVE
SELECT l_returnflag, l_linestatus, SUM(l_quantity) AS sum_qty, SUM(l_extendedprice) AS sum_base_price, SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price, SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge, AVG(l_quantity) AS avg_qty, AVG(l_extendedprice) AS avg_price, AVG(l_discount) AS avg_disc, COUNT(*) AS count_order FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL 90 DAY GROUP BY l_returnflag, l_linestatus ORDER BY l_returnflag, l_linestatus;

-- Q1 ICEBERG
SELECT l_returnflag, l_linestatus, SUM(l_quantity) AS sum_qty, SUM(l_extendedprice) AS sum_base_price, SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price, SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge, AVG(l_quantity) AS avg_qty, AVG(l_extendedprice) AS avg_price, AVG(l_discount) AS avg_disc, COUNT(*) AS count_order FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL 90 DAY GROUP BY l_returnflag, l_linestatus ORDER BY l_returnflag, l_linestatus;

-- Q1 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%sum_qty%' AND query LIKE '%l_returnflag%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 1, 'Q1: Pricing Summary Report',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  'Pricing Summary, date filter on L_SHIPDATE'
FROM latest WHERE rn = 1;


-- ---------------------------------------------------------------------------
-- Q2: Minimum Cost Supplier
-- ---------------------------------------------------------------------------

-- Q2 NATIVE
SELECT s_acctbal, s_name, n_name, p_partkey, p_mfgr, s_address, s_phone, s_comment FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.part_nat p, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_nat s, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.partsupp_nat ps, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_nat n, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.region_nat r WHERE p_partkey = ps_partkey AND s_suppkey = ps_suppkey AND p_size = 15 AND p_type LIKE '%BRASS' AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey AND r_name = 'EUROPE' AND ps_supplycost = (SELECT MIN(ps_supplycost) FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.partsupp_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.region_nat WHERE p_partkey = ps_partkey AND s_suppkey = ps_suppkey AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey AND r_name = 'EUROPE') ORDER BY s_acctbal DESC, n_name, s_name, p_partkey LIMIT 100;

-- Q2 ICEBERG
SELECT s_acctbal, s_name, n_name, p_partkey, p_mfgr, s_address, s_phone, s_comment FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.part_ice p, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_ice s, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.partsupp_ice ps, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_ice n, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.region_ice r WHERE p_partkey = ps_partkey AND s_suppkey = ps_suppkey AND p_size = 15 AND p_type LIKE '%BRASS' AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey AND r_name = 'EUROPE' AND ps_supplycost = (SELECT MIN(ps_supplycost) FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.partsupp_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.region_ice WHERE p_partkey = ps_partkey AND s_suppkey = ps_suppkey AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey AND r_name = 'EUROPE') ORDER BY s_acctbal DESC, n_name, s_name, p_partkey LIMIT 100;

-- Q2 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%ps_supplycost%' AND query LIKE '%BRASS%' AND query LIKE '%EUROPE%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 2, 'Q2: Minimum Cost Supplier',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  '5-table join, correlated subquery'
FROM latest WHERE rn = 1;


-- ---------------------------------------------------------------------------
-- Q3: Shipping Priority
-- ---------------------------------------------------------------------------

-- Q3 NATIVE
SELECT l_orderkey, SUM(l_extendedprice * (1 - l_discount)) AS revenue, o_orderdate, o_shippriority FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.customer_nat c, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_nat o, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat l WHERE c_mktsegment = 'BUILDING' AND c_custkey = o_custkey AND l_orderkey = o_orderkey AND o_orderdate < DATE '1995-03-15' AND l_shipdate > DATE '1995-03-15' GROUP BY l_orderkey, o_orderdate, o_shippriority ORDER BY revenue DESC, o_orderdate LIMIT 10;

-- Q3 ICEBERG
SELECT l_orderkey, SUM(l_extendedprice * (1 - l_discount)) AS revenue, o_orderdate, o_shippriority FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.customer_ice c, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_ice o, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice l WHERE c_mktsegment = 'BUILDING' AND c_custkey = o_custkey AND l_orderkey = o_orderkey AND o_orderdate < DATE '1995-03-15' AND l_shipdate > DATE '1995-03-15' GROUP BY l_orderkey, o_orderdate, o_shippriority ORDER BY revenue DESC, o_orderdate LIMIT 10;

-- Q3 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%o_shippriority%' AND query LIKE '%BUILDING%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 3, 'Q3: Shipping Priority',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  '3-table join, date filters on ORDERS and LINEITEM'
FROM latest WHERE rn = 1;


-- ---------------------------------------------------------------------------
-- Q4: Order Priority Checking (ORDERS date filter)
-- ---------------------------------------------------------------------------

-- Q4 NATIVE
SELECT o_orderpriority, COUNT(*) AS order_count FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_nat WHERE o_orderdate >= DATE '1993-07-01' AND o_orderdate < DATE '1993-10-01' AND EXISTS (SELECT * FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat WHERE l_orderkey = o_orderkey AND l_commitdate < l_receiptdate) GROUP BY o_orderpriority ORDER BY o_orderpriority;

-- Q4 ICEBERG
SELECT o_orderpriority, COUNT(*) AS order_count FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_ice WHERE o_orderdate >= DATE '1993-07-01' AND o_orderdate < DATE '1993-10-01' AND EXISTS (SELECT * FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice WHERE l_orderkey = o_orderkey AND l_commitdate < l_receiptdate) GROUP BY o_orderpriority ORDER BY o_orderpriority;

-- Q4 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%o_orderpriority%' AND query LIKE '%order_count%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 4, 'Q4: Order Priority Checking',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  'Date filter on O_ORDERDATE, EXISTS subquery'
FROM latest WHERE rn = 1;


-- ---------------------------------------------------------------------------
-- Q5: Local Supplier Volume
-- ---------------------------------------------------------------------------

-- Q5 NATIVE
SELECT n_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.customer_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.region_nat WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey AND l_suppkey = s_suppkey AND c_nationkey = s_nationkey AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey AND r_name = 'ASIA' AND o_orderdate >= DATE '1994-01-01' AND o_orderdate < DATE '1995-01-01' GROUP BY n_name ORDER BY revenue DESC;

-- Q5 ICEBERG
SELECT n_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.customer_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.region_ice WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey AND l_suppkey = s_suppkey AND c_nationkey = s_nationkey AND s_nationkey = n_nationkey AND n_regionkey = r_regionkey AND r_name = 'ASIA' AND o_orderdate >= DATE '1994-01-01' AND o_orderdate < DATE '1995-01-01' GROUP BY n_name ORDER BY revenue DESC;

-- Q5 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%n_name%' AND query LIKE '%ASIA%' AND query LIKE '%r_name%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 5, 'Q5: Local Supplier Volume',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  '6-table join, date filter on O_ORDERDATE'
FROM latest WHERE rn = 1;


-- ---------------------------------------------------------------------------
-- Q6: Forecasting Revenue Change (LINEITEM date filter - very selective)
-- ---------------------------------------------------------------------------

-- Q6 NATIVE
SELECT SUM(l_extendedprice * l_discount) AS revenue FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat WHERE l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01' AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24;

-- Q6 ICEBERG
SELECT SUM(l_extendedprice * l_discount) AS revenue FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice WHERE l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01' AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24;

-- Q6 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%l_discount BETWEEN%' AND query LIKE '%l_quantity < 24%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 6, 'Q6: Forecasting Revenue Change',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  'Selective date filter on L_SHIPDATE, single table'
FROM latest WHERE rn = 1;


-- ---------------------------------------------------------------------------
-- Q7: Volume Shipping
-- ---------------------------------------------------------------------------

-- Q7 NATIVE
SELECT supp_nation, cust_nation, l_year, SUM(volume) AS revenue FROM (SELECT n1.n_name AS supp_nation, n2.n_name AS cust_nation, EXTRACT(YEAR FROM l_shipdate) AS l_year, l_extendedprice * (1 - l_discount) AS volume FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.customer_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_nat n1, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_nat n2 WHERE s_suppkey = l_suppkey AND o_orderkey = l_orderkey AND c_custkey = o_custkey AND s_nationkey = n1.n_nationkey AND c_nationkey = n2.n_nationkey AND ((n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY') OR (n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE')) AND l_shipdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31') AS shipping GROUP BY supp_nation, cust_nation, l_year ORDER BY supp_nation, cust_nation, l_year;

-- Q7 ICEBERG
SELECT supp_nation, cust_nation, l_year, SUM(volume) AS revenue FROM (SELECT n1.n_name AS supp_nation, n2.n_name AS cust_nation, EXTRACT(YEAR FROM l_shipdate) AS l_year, l_extendedprice * (1 - l_discount) AS volume FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.customer_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_ice n1, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_ice n2 WHERE s_suppkey = l_suppkey AND o_orderkey = l_orderkey AND c_custkey = o_custkey AND s_nationkey = n1.n_nationkey AND c_nationkey = n2.n_nationkey AND ((n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY') OR (n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE')) AND l_shipdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31') AS shipping GROUP BY supp_nation, cust_nation, l_year ORDER BY supp_nation, cust_nation, l_year;

-- Q7 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%supp_nation%' AND query LIKE '%FRANCE%' AND query LIKE '%GERMANY%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 7, 'Q7: Volume Shipping',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  'Multi-table join, date filter on L_SHIPDATE'
FROM latest WHERE rn = 1;


-- ---------------------------------------------------------------------------
-- Q8: National Market Share
-- ---------------------------------------------------------------------------

-- Q8 NATIVE
SELECT o_year, SUM(CASE WHEN nation = 'BRAZIL' THEN volume ELSE 0 END) / SUM(volume) AS mkt_share FROM (SELECT EXTRACT(YEAR FROM o_orderdate) AS o_year, l_extendedprice * (1 - l_discount) AS volume, n2.n_name AS nation FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.part_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.customer_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_nat n1, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_nat n2, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.region_nat WHERE p_partkey = l_partkey AND s_suppkey = l_suppkey AND l_orderkey = o_orderkey AND o_custkey = c_custkey AND c_nationkey = n1.n_nationkey AND n1.n_regionkey = r_regionkey AND r_name = 'AMERICA' AND s_nationkey = n2.n_nationkey AND o_orderdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31' AND p_type = 'ECONOMY ANODIZED STEEL') AS all_nations GROUP BY o_year ORDER BY o_year;

-- Q8 ICEBERG
SELECT o_year, SUM(CASE WHEN nation = 'BRAZIL' THEN volume ELSE 0 END) / SUM(volume) AS mkt_share FROM (SELECT EXTRACT(YEAR FROM o_orderdate) AS o_year, l_extendedprice * (1 - l_discount) AS volume, n2.n_name AS nation FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.part_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.customer_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_ice n1, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_ice n2, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.region_ice WHERE p_partkey = l_partkey AND s_suppkey = l_suppkey AND l_orderkey = o_orderkey AND o_custkey = c_custkey AND c_nationkey = n1.n_nationkey AND n1.n_regionkey = r_regionkey AND r_name = 'AMERICA' AND s_nationkey = n2.n_nationkey AND o_orderdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31' AND p_type = 'ECONOMY ANODIZED STEEL') AS all_nations GROUP BY o_year ORDER BY o_year;

-- Q8 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%mkt_share%' AND query LIKE '%ECONOMY ANODIZED STEEL%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 8, 'Q8: National Market Share',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  '8-table join, date filter on O_ORDERDATE'
FROM latest WHERE rn = 1;


-- ---------------------------------------------------------------------------
-- Q9: Product Type Profit Measure
-- ---------------------------------------------------------------------------

-- Q9 NATIVE
SELECT nation, o_year, SUM(amount) AS sum_profit FROM (SELECT n_name AS nation, EXTRACT(YEAR FROM o_orderdate) AS o_year, l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.part_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.partsupp_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_nat WHERE s_suppkey = l_suppkey AND ps_suppkey = l_suppkey AND ps_partkey = l_partkey AND p_partkey = l_partkey AND o_orderkey = l_orderkey AND s_nationkey = n_nationkey AND p_name LIKE '%green%') AS profit GROUP BY nation, o_year ORDER BY nation, o_year DESC;

-- Q9 ICEBERG
SELECT nation, o_year, SUM(amount) AS sum_profit FROM (SELECT n_name AS nation, EXTRACT(YEAR FROM o_orderdate) AS o_year, l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.part_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.partsupp_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_ice WHERE s_suppkey = l_suppkey AND ps_suppkey = l_suppkey AND ps_partkey = l_partkey AND p_partkey = l_partkey AND o_orderkey = l_orderkey AND s_nationkey = n_nationkey AND p_name LIKE '%green%') AS profit GROUP BY nation, o_year ORDER BY nation, o_year DESC;

-- Q9 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%sum_profit%' AND query LIKE '%green%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 9, 'Q9: Product Type Profit Measure',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  '6-table join, LIKE filter on P_NAME'
FROM latest WHERE rn = 1;


-- ---------------------------------------------------------------------------
-- Q10: Returned Item Reporting
-- ---------------------------------------------------------------------------

-- Q10 NATIVE
SELECT c_custkey, c_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue, c_acctbal, n_name, c_address, c_phone, c_comment FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.customer_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_nat WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey AND o_orderdate >= DATE '1993-10-01' AND o_orderdate < DATE '1994-01-01' AND l_returnflag = 'R' AND c_nationkey = n_nationkey GROUP BY c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment ORDER BY revenue DESC LIMIT 20;

-- Q10 ICEBERG
SELECT c_custkey, c_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue, c_acctbal, n_name, c_address, c_phone, c_comment FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.customer_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_ice WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey AND o_orderdate >= DATE '1993-10-01' AND o_orderdate < DATE '1994-01-01' AND l_returnflag = 'R' AND c_nationkey = n_nationkey GROUP BY c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment ORDER BY revenue DESC LIMIT 20;

-- Q10 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%l_returnflag%' AND query LIKE '%1993-10-01%' AND query LIKE '%c_custkey%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 10, 'Q10: Returned Item Reporting',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  '4-table join, date filter on O_ORDERDATE'
FROM latest WHERE rn = 1;


-- ---------------------------------------------------------------------------
-- Q11: Important Stock Identification
-- ---------------------------------------------------------------------------

-- Q11 NATIVE
SELECT ps_partkey, SUM(ps_supplycost * ps_availqty) AS value FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.partsupp_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_nat WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey AND n_name = 'GERMANY' GROUP BY ps_partkey HAVING SUM(ps_supplycost * ps_availqty) > (SELECT SUM(ps_supplycost * ps_availqty) * 0.0001 FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.partsupp_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_nat WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey AND n_name = 'GERMANY') ORDER BY value DESC;

-- Q11 ICEBERG
SELECT ps_partkey, SUM(ps_supplycost * ps_availqty) AS value FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.partsupp_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_ice WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey AND n_name = 'GERMANY' GROUP BY ps_partkey HAVING SUM(ps_supplycost * ps_availqty) > (SELECT SUM(ps_supplycost * ps_availqty) * 0.0001 FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.partsupp_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_ice WHERE ps_suppkey = s_suppkey AND s_nationkey = n_nationkey AND n_name = 'GERMANY') ORDER BY value DESC;

-- Q11 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%ps_supplycost * ps_availqty%' AND query LIKE '%GERMANY%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 11, 'Q11: Important Stock Identification',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  'HAVING subquery, 3-table join'
FROM latest WHERE rn = 1;


-- ---------------------------------------------------------------------------
-- Q12: Shipping Modes and Order Priority (LINEITEM date filter)
-- ---------------------------------------------------------------------------

-- Q12 NATIVE
SELECT l_shipmode, SUM(CASE WHEN o_orderpriority = '1-URGENT' OR o_orderpriority = '2-HIGH' THEN 1 ELSE 0 END) AS high_line_count, SUM(CASE WHEN o_orderpriority <> '1-URGENT' AND o_orderpriority <> '2-HIGH' THEN 1 ELSE 0 END) AS low_line_count FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat WHERE o_orderkey = l_orderkey AND l_shipmode IN ('MAIL', 'SHIP') AND l_commitdate < l_receiptdate AND l_shipdate < l_commitdate AND l_receiptdate >= DATE '1994-01-01' AND l_receiptdate < DATE '1995-01-01' GROUP BY l_shipmode ORDER BY l_shipmode;

-- Q12 ICEBERG
SELECT l_shipmode, SUM(CASE WHEN o_orderpriority = '1-URGENT' OR o_orderpriority = '2-HIGH' THEN 1 ELSE 0 END) AS high_line_count, SUM(CASE WHEN o_orderpriority <> '1-URGENT' AND o_orderpriority <> '2-HIGH' THEN 1 ELSE 0 END) AS low_line_count FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice WHERE o_orderkey = l_orderkey AND l_shipmode IN ('MAIL', 'SHIP') AND l_commitdate < l_receiptdate AND l_shipdate < l_commitdate AND l_receiptdate >= DATE '1994-01-01' AND l_receiptdate < DATE '1995-01-01' GROUP BY l_shipmode ORDER BY l_shipmode;

-- Q12 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%high_line_count%' AND query LIKE '%MAIL%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 12, 'Q12: Shipping Modes and Order Priority',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  'Date filter on L_RECEIPTDATE, join ORDERS+LINEITEM'
FROM latest WHERE rn = 1;


-- ---------------------------------------------------------------------------
-- Q13: Customer Distribution
-- ---------------------------------------------------------------------------

-- Q13 NATIVE
SELECT c_count, COUNT(*) AS custdist FROM (SELECT c_custkey, COUNT(o_orderkey) AS c_count FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.customer_nat LEFT OUTER JOIN `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_nat ON c_custkey = o_custkey AND o_comment NOT LIKE '%special%requests%' GROUP BY c_custkey) AS c_orders GROUP BY c_count ORDER BY custdist DESC, c_count DESC;

-- Q13 ICEBERG
SELECT c_count, COUNT(*) AS custdist FROM (SELECT c_custkey, COUNT(o_orderkey) AS c_count FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.customer_ice LEFT OUTER JOIN `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_ice ON c_custkey = o_custkey AND o_comment NOT LIKE '%special%requests%' GROUP BY c_custkey) AS c_orders GROUP BY c_count ORDER BY custdist DESC, c_count DESC;

-- Q13 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%custdist%' AND query LIKE '%c_count%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 13, 'Q13: Customer Distribution',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  'LEFT OUTER JOIN, NOT LIKE filter'
FROM latest WHERE rn = 1;


-- ---------------------------------------------------------------------------
-- Q14: Promotion Effect (LINEITEM date filter)
-- ---------------------------------------------------------------------------

-- Q14 NATIVE
SELECT 100.00 * SUM(CASE WHEN p_type LIKE 'PROMO%' THEN l_extendedprice * (1 - l_discount) ELSE 0 END) / SUM(l_extendedprice * (1 - l_discount)) AS promo_revenue FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.part_nat WHERE l_partkey = p_partkey AND l_shipdate >= DATE '1995-09-01' AND l_shipdate < DATE '1995-10-01';

-- Q14 ICEBERG
SELECT 100.00 * SUM(CASE WHEN p_type LIKE 'PROMO%' THEN l_extendedprice * (1 - l_discount) ELSE 0 END) / SUM(l_extendedprice * (1 - l_discount)) AS promo_revenue FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.part_ice WHERE l_partkey = p_partkey AND l_shipdate >= DATE '1995-09-01' AND l_shipdate < DATE '1995-10-01';

-- Q14 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%promo_revenue%' AND query LIKE '%PROMO%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 14, 'Q14: Promotion Effect',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  'Narrow date filter on L_SHIPDATE (1 month)'
FROM latest WHERE rn = 1;


-- ---------------------------------------------------------------------------
-- Q15: Top Supplier (LINEITEM date filter)
-- ---------------------------------------------------------------------------

-- Q15 NATIVE
WITH revenue AS (SELECT l_suppkey AS supplier_no, SUM(l_extendedprice * (1 - l_discount)) AS total_revenue FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat WHERE l_shipdate >= DATE '1996-01-01' AND l_shipdate < DATE '1996-04-01' GROUP BY l_suppkey) SELECT s_suppkey, s_name, s_address, s_phone, total_revenue FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_nat, revenue WHERE s_suppkey = supplier_no AND total_revenue = (SELECT MAX(total_revenue) FROM revenue) ORDER BY s_suppkey;

-- Q15 ICEBERG
WITH revenue AS (SELECT l_suppkey AS supplier_no, SUM(l_extendedprice * (1 - l_discount)) AS total_revenue FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice WHERE l_shipdate >= DATE '1996-01-01' AND l_shipdate < DATE '1996-04-01' GROUP BY l_suppkey) SELECT s_suppkey, s_name, s_address, s_phone, total_revenue FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_ice, revenue WHERE s_suppkey = supplier_no AND total_revenue = (SELECT MAX(total_revenue) FROM revenue) ORDER BY s_suppkey;

-- Q15 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%total_revenue%' AND query LIKE '%supplier_no%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 15, 'Q15: Top Supplier',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  'Date filter on L_SHIPDATE (3 months), CTE'
FROM latest WHERE rn = 1;


-- ---------------------------------------------------------------------------
-- Q16: Parts/Supplier Relationship
-- ---------------------------------------------------------------------------

-- Q16 NATIVE
SELECT p_brand, p_type, p_size, COUNT(DISTINCT ps_suppkey) AS supplier_cnt FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.partsupp_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.part_nat WHERE p_partkey = ps_partkey AND p_brand <> 'Brand#45' AND p_type NOT LIKE 'MEDIUM POLISHED%' AND p_size IN (49, 14, 23, 45, 19, 3, 36, 9) AND ps_suppkey NOT IN (SELECT s_suppkey FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_nat WHERE s_comment LIKE '%Customer%Complaints%') GROUP BY p_brand, p_type, p_size ORDER BY supplier_cnt DESC, p_brand, p_type, p_size;

-- Q16 ICEBERG
SELECT p_brand, p_type, p_size, COUNT(DISTINCT ps_suppkey) AS supplier_cnt FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.partsupp_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.part_ice WHERE p_partkey = ps_partkey AND p_brand <> 'Brand#45' AND p_type NOT LIKE 'MEDIUM POLISHED%' AND p_size IN (49, 14, 23, 45, 19, 3, 36, 9) AND ps_suppkey NOT IN (SELECT s_suppkey FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_ice WHERE s_comment LIKE '%Customer%Complaints%') GROUP BY p_brand, p_type, p_size ORDER BY supplier_cnt DESC, p_brand, p_type, p_size;

-- Q16 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%supplier_cnt%' AND query LIKE '%Brand#45%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 16, 'Q16: Parts/Supplier Relationship',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  'NOT IN subquery, multi-value IN list'
FROM latest WHERE rn = 1;


-- ---------------------------------------------------------------------------
-- Q17: Small-Quantity-Order Revenue
-- ---------------------------------------------------------------------------

-- Q17 NATIVE
SELECT SUM(l_extendedprice) / 7.0 AS avg_yearly FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.part_nat WHERE p_partkey = l_partkey AND p_brand = 'Brand#23' AND p_container = 'MED BOX' AND l_quantity < (SELECT 0.2 * AVG(l_quantity) FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat WHERE l_partkey = p_partkey);

-- Q17 ICEBERG
SELECT SUM(l_extendedprice) / 7.0 AS avg_yearly FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.part_ice WHERE p_partkey = l_partkey AND p_brand = 'Brand#23' AND p_container = 'MED BOX' AND l_quantity < (SELECT 0.2 * AVG(l_quantity) FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice WHERE l_partkey = p_partkey);

-- Q17 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%avg_yearly%' AND query LIKE '%MED BOX%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 17, 'Q17: Small-Quantity-Order Revenue',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  'Correlated subquery on LINEITEM'
FROM latest WHERE rn = 1;


-- ---------------------------------------------------------------------------
-- Q18: Large Volume Customer
-- ---------------------------------------------------------------------------

-- Q18 NATIVE
SELECT c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, SUM(l_quantity) FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.customer_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat WHERE o_orderkey IN (SELECT l_orderkey FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat GROUP BY l_orderkey HAVING SUM(l_quantity) > 300) AND c_custkey = o_custkey AND o_orderkey = l_orderkey GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice ORDER BY o_totalprice DESC, o_orderdate LIMIT 100;

-- Q18 ICEBERG
SELECT c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, SUM(l_quantity) FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.customer_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice WHERE o_orderkey IN (SELECT l_orderkey FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice GROUP BY l_orderkey HAVING SUM(l_quantity) > 300) AND c_custkey = o_custkey AND o_orderkey = l_orderkey GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice ORDER BY o_totalprice DESC, o_orderdate LIMIT 100;

-- Q18 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%o_totalprice%' AND query LIKE '%SUM(l_quantity) > 300%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 18, 'Q18: Large Volume Customer',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  'HAVING subquery, 3-table join'
FROM latest WHERE rn = 1;


-- ---------------------------------------------------------------------------
-- Q19: Discounted Revenue
-- ---------------------------------------------------------------------------

-- Q19 NATIVE
SELECT SUM(l_extendedprice* (1 - l_discount)) AS revenue FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.part_nat WHERE (p_partkey = l_partkey AND p_brand = 'Brand#12' AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG') AND l_quantity >= 1 AND l_quantity <= 11 AND p_size BETWEEN 1 AND 5 AND l_shipmode IN ('AIR', 'AIR REG') AND l_shipinstruct = 'DELIVER IN PERSON') OR (p_partkey = l_partkey AND p_brand = 'Brand#23' AND p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK') AND l_quantity >= 10 AND l_quantity <= 20 AND p_size BETWEEN 1 AND 10 AND l_shipmode IN ('AIR', 'AIR REG') AND l_shipinstruct = 'DELIVER IN PERSON') OR (p_partkey = l_partkey AND p_brand = 'Brand#34' AND p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG') AND l_quantity >= 20 AND l_quantity <= 30 AND p_size BETWEEN 1 AND 15 AND l_shipmode IN ('AIR', 'AIR REG') AND l_shipinstruct = 'DELIVER IN PERSON');

-- Q19 ICEBERG
SELECT SUM(l_extendedprice* (1 - l_discount)) AS revenue FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.part_ice WHERE (p_partkey = l_partkey AND p_brand = 'Brand#12' AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG') AND l_quantity >= 1 AND l_quantity <= 11 AND p_size BETWEEN 1 AND 5 AND l_shipmode IN ('AIR', 'AIR REG') AND l_shipinstruct = 'DELIVER IN PERSON') OR (p_partkey = l_partkey AND p_brand = 'Brand#23' AND p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK') AND l_quantity >= 10 AND l_quantity <= 20 AND p_size BETWEEN 1 AND 10 AND l_shipmode IN ('AIR', 'AIR REG') AND l_shipinstruct = 'DELIVER IN PERSON') OR (p_partkey = l_partkey AND p_brand = 'Brand#34' AND p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG') AND l_quantity >= 20 AND l_quantity <= 30 AND p_size BETWEEN 1 AND 15 AND l_shipmode IN ('AIR', 'AIR REG') AND l_shipinstruct = 'DELIVER IN PERSON');

-- Q19 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%DELIVER IN PERSON%' AND query LIKE '%Brand#12%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 19, 'Q19: Discounted Revenue',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  'Complex OR predicates, join LINEITEM+PART'
FROM latest WHERE rn = 1;


-- ---------------------------------------------------------------------------
-- Q20: Potential Part Promotion (LINEITEM date filter)
-- ---------------------------------------------------------------------------

-- Q20 NATIVE
SELECT s_name, s_address FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_nat WHERE s_suppkey IN (SELECT ps_suppkey FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.partsupp_nat WHERE ps_partkey IN (SELECT p_partkey FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.part_nat WHERE p_name LIKE 'forest%') AND ps_availqty > (SELECT 0.5 * SUM(l_quantity) FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey AND l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01')) AND s_nationkey = n_nationkey AND n_name = 'CANADA' ORDER BY s_name;

-- Q20 ICEBERG
SELECT s_name, s_address FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_ice WHERE s_suppkey IN (SELECT ps_suppkey FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.partsupp_ice WHERE ps_partkey IN (SELECT p_partkey FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.part_ice WHERE p_name LIKE 'forest%') AND ps_availqty > (SELECT 0.5 * SUM(l_quantity) FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice WHERE l_partkey = ps_partkey AND l_suppkey = ps_suppkey AND l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01')) AND s_nationkey = n_nationkey AND n_name = 'CANADA' ORDER BY s_name;

-- Q20 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%forest%' AND query LIKE '%CANADA%' AND query LIKE '%ps_availqty%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 20, 'Q20: Potential Part Promotion',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  'Nested subqueries, date filter on L_SHIPDATE'
FROM latest WHERE rn = 1;


-- ---------------------------------------------------------------------------
-- Q21: Suppliers Who Kept Orders Waiting
-- ---------------------------------------------------------------------------

-- Q21 NATIVE
SELECT s_name, COUNT(*) AS numwait FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat l1, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_nat, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_nat WHERE s_suppkey = l1.l_suppkey AND o_orderkey = l1.l_orderkey AND o_orderstatus = 'F' AND l1.l_receiptdate > l1.l_commitdate AND EXISTS (SELECT * FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat l2 WHERE l2.l_orderkey = l1.l_orderkey AND l2.l_suppkey <> l1.l_suppkey) AND NOT EXISTS (SELECT * FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_nat l3 WHERE l3.l_orderkey = l1.l_orderkey AND l3.l_suppkey <> l1.l_suppkey AND l3.l_receiptdate > l3.l_commitdate) AND s_nationkey = n_nationkey AND n_name = 'SAUDI ARABIA' GROUP BY s_name ORDER BY numwait DESC, s_name LIMIT 100;

-- Q21 ICEBERG
SELECT s_name, COUNT(*) AS numwait FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.supplier_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice l1, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_ice, `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.nation_ice WHERE s_suppkey = l1.l_suppkey AND o_orderkey = l1.l_orderkey AND o_orderstatus = 'F' AND l1.l_receiptdate > l1.l_commitdate AND EXISTS (SELECT * FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice l2 WHERE l2.l_orderkey = l1.l_orderkey AND l2.l_suppkey <> l1.l_suppkey) AND NOT EXISTS (SELECT * FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.lineitem_ice l3 WHERE l3.l_orderkey = l1.l_orderkey AND l3.l_suppkey <> l1.l_suppkey AND l3.l_receiptdate > l3.l_commitdate) AND s_nationkey = n_nationkey AND n_name = 'SAUDI ARABIA' GROUP BY s_name ORDER BY numwait DESC, s_name LIMIT 100;

-- Q21 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%numwait%' AND query LIKE '%SAUDI ARABIA%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 21, 'Q21: Suppliers Who Kept Orders Waiting',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  'EXISTS/NOT EXISTS, 4-table join'
FROM latest WHERE rn = 1;


-- ---------------------------------------------------------------------------
-- Q22: Global Sales Opportunity
-- ---------------------------------------------------------------------------

-- Q22 NATIVE
SELECT cntrycode, COUNT(*) AS numcust, SUM(c_acctbal) AS totacctbal FROM (SELECT SUBSTR(c_phone, 1, 2) AS cntrycode, c_acctbal FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.customer_nat WHERE SUBSTR(c_phone, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17') AND c_acctbal > (SELECT AVG(c_acctbal) FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.customer_nat WHERE c_acctbal > 0.00 AND SUBSTR(c_phone, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17')) AND NOT EXISTS (SELECT * FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_nat WHERE o_custkey = c_custkey)) AS custsale GROUP BY cntrycode ORDER BY cntrycode;

-- Q22 ICEBERG
SELECT cntrycode, COUNT(*) AS numcust, SUM(c_acctbal) AS totacctbal FROM (SELECT SUBSTR(c_phone, 1, 2) AS cntrycode, c_acctbal FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.customer_ice WHERE SUBSTR(c_phone, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17') AND c_acctbal > (SELECT AVG(c_acctbal) FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.customer_ice WHERE c_acctbal > 0.00 AND SUBSTR(c_phone, 1, 2) IN ('13', '31', '23', '29', '30', '18', '17')) AND NOT EXISTS (SELECT * FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.orders_ice WHERE o_custkey = c_custkey)) AS custsale GROUP BY cntrycode ORDER BY cntrycode;

-- Q22 RECORD RESULTS
INSERT INTO `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
WITH jobs AS (
  SELECT total_slot_ms, creation_time,
    CASE WHEN (query LIKE '%lineitem_nat%' OR query LIKE '%orders_nat%' OR query LIKE '%customer_nat%' OR query LIKE '%part_nat%' OR query LIKE '%supplier_nat%' OR query LIKE '%nation_nat%' OR query LIKE '%region_nat%' OR query LIKE '%partsupp_nat%') THEN 'NATIVE'
         WHEN (query LIKE '%lineitem_ice%' OR query LIKE '%orders_ice%' OR query LIKE '%customer_ice%' OR query LIKE '%part_ice%' OR query LIKE '%supplier_ice%' OR query LIKE '%nation_ice%' OR query LIKE '%region_ice%' OR query LIKE '%partsupp_ice%') THEN 'ICEBERG' END AS ttype
  FROM `region-us-east4`.INFORMATION_SCHEMA.JOBS
  WHERE creation_time > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 10 MINUTE)
    AND state = 'DONE' AND statement_type = 'SELECT' AND error_result IS NULL
    AND query LIKE '%cntrycode%' AND query LIKE '%totacctbal%'
    AND query LIKE '%tpch_iceberg_benchmark%'
    AND query NOT LIKE '%INFORMATION_SCHEMA%'
),
latest AS (
  SELECT ttype, total_slot_ms,
    ROW_NUMBER() OVER (PARTITION BY ttype ORDER BY creation_time DESC) AS rn
  FROM jobs WHERE ttype IS NOT NULL
)
SELECT 22, 'Q22: Global Sales Opportunity',
  MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END),
  MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END),
  ROUND((MAX(CASE WHEN ttype='ICEBERG' THEN total_slot_ms END) - MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END)) * 100.0 / GREATEST(MAX(CASE WHEN ttype='NATIVE' THEN total_slot_ms END), 1), 1),
  'NOT EXISTS subquery, SUBSTR filter'
FROM latest WHERE rn = 1;


-- =============================================================================
-- STEP 3: View results (sorted by best Iceberg performance)
-- =============================================================================

SELECT
  query_number,
  query_name,
  native_slot_ms,
  iceberg_slot_ms,
  notes
FROM `bq-iceberg-benchmarks`.tpch_iceberg_benchmark.benchmark_results
ORDER BY query_number;


-- =============================================================================
-- CLEANUP (optional)
-- =============================================================================
-- DROP SCHEMA `bq-iceberg-benchmarks`.tpch_iceberg_benchmark CASCADE;
