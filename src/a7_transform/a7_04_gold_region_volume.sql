-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 地域別・日別の物量（gold）
-- MAGIC
-- MAGIC 配車計画が参照する集計テーブルです。返送（`returned`）を除いた荷物の個数と重量を、サイズ別に出します。

-- COMMAND ----------

USE CATALOG demo_hatakeyama_catalog;
USE SCHEMA a7_genie_zero_ops;

-- COMMAND ----------

CREATE OR REPLACE TABLE a7_gold_region_volume
COMMENT '地域別・日別・サイズ別の荷物の個数と重量（返送を除く）'
AS
SELECT
  delivery_date,
  region,
  package_size,
  COUNT(*) AS package_count,
  ROUND(SUM(weight_kg), 1) AS total_weight_kg
FROM a7_silver_deliveries
WHERE status IN ('delivered', 'absent')
GROUP BY delivery_date, region, package_size;
