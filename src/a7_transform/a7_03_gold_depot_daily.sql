-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 拠点別・日別の配送品質（gold）
-- MAGIC
-- MAGIC 運行管理部のダッシュボードが参照する集計テーブルです。
-- MAGIC 遅配率は「配達完了のうち、お届け予定を過ぎた割合」、不在率は「全配送のうち、不在で持ち戻った割合」です。

-- COMMAND ----------

USE CATALOG demo_hatakeyama_catalog;
USE SCHEMA a7_genie_zero_ops;

-- COMMAND ----------

CREATE OR REPLACE TABLE a7_gold_depot_daily
COMMENT '拠点別・日別の配送件数、遅配率、不在率'
AS
SELECT
  delivery_date,
  region,
  depot_id,
  depot_name,
  COUNT(*) AS shipment_count,
  COUNT_IF(status = 'delivered') AS delivered_count,
  COUNT_IF(is_late) AS late_count,
  ROUND(COUNT_IF(is_late) / NULLIF(COUNT_IF(status = 'delivered'), 0), 4) AS late_rate,
  COUNT_IF(status = 'absent') AS absent_count,
  ROUND(COUNT_IF(status = 'absent') / COUNT(*), 4) AS absent_rate,
  ROUND(AVG(CASE WHEN status = 'delivered' THEN lead_time_min END), 1) AS avg_lead_time_min
FROM a7_silver_deliveries
GROUP BY delivery_date, region, depot_id, depot_name;
