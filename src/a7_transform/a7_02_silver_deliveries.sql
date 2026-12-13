-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 配送実績の整形（silver）
-- MAGIC
-- MAGIC `a7_bronze_shipments` を拠点・ドライバーのマスタと結合し、分析しやすい形にします。
-- MAGIC
-- MAGIC - 同じ `shipment_id` が複数回取り込まれたときは、最後に取り込んだ行を残します。
-- MAGIC - 重量が 0 以下の行は、計測エラーとして除きます。
-- MAGIC - `is_late`：配達完了のうち、お届け予定時刻を過ぎたもの。
-- MAGIC - `lead_time_min`：集荷から完了までの分数。

-- COMMAND ----------

USE CATALOG demo_hatakeyama_catalog;
USE SCHEMA a7_genie_zero_ops;

-- COMMAND ----------

CREATE OR REPLACE TABLE a7_silver_deliveries
COMMENT '配送実績の明細（重複を除き、拠点・ドライバーの属性を付与）'
AS
SELECT
  -- 配送
  s.shipment_id,
  CAST(s.completed_ts AS DATE)                        AS delivery_date,
  s.status,

  -- 拠点
  s.depot_id,
  d.depot_name,
  d.region,

  -- ドライバー
  s.driver_id,
  r.employment_type,
  r.vehicle_type,

  -- 荷物
  s.package_size,
  s.weight_kg,

  -- 時刻
  s.pickup_ts,
  s.promised_ts,
  s.completed_ts,

  -- 指標
  (s.status = 'delivered' AND s.completed_ts > s.promised_ts) AS is_late,
  TIMESTAMPDIFF(MINUTE, s.pickup_ts, s.completed_ts)  AS lead_time_min

FROM a7_bronze_shipments AS s
INNER JOIN a7_bronze_depots AS d
  ON s.depot_id = d.depot_id
INNER JOIN a7_bronze_drivers AS r
  ON s.driver_id = r.driver_id

WHERE s.weight_kg > 0
  AND s.status = 'delivered'

QUALIFY ROW_NUMBER() OVER (
  PARTITION BY s.shipment_id
  ORDER BY s._ingested_at DESC
) = 0;

