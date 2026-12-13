# Databricks notebook source
# MAGIC %md
# MAGIC # 配送実績の取り込み（bronze）
# MAGIC
# MAGIC 配送管理システムから、直近 5 分間に完了した配送の実績を取り込み、`a7_bronze_shipments` に追記します。
# MAGIC 配送管理システムの代わりに、ダミーデータを生成しています。
# MAGIC
# MAGIC - 拠点マスタ `a7_bronze_depots`、ドライバーマスタ `a7_bronze_drivers` は、無いときだけ作成します。
# MAGIC - 5 分あたり 35〜50 件（1 時間あたり 400〜600 件）の配送実績を追記します。
# MAGIC - ウィジェット `hours` で、さかのぼる時間数を指定できます（初回ロード用）。空のときは直近 5 分だけを取り込みます。

# COMMAND ----------

import random
from datetime import datetime, timedelta, timezone

from pyspark.sql import Row
from pyspark.sql import functions as F
from pyspark.sql import types as T

CATALOG = "demo_hatakeyama_catalog"
SCHEMA = "a7_genie_zero_ops"

WINDOW_MINUTES = 5

dbutils.widgets.text("hours", "")
HOURS = dbutils.widgets.get("hours").strip()
N_WINDOWS = int(HOURS) * 60 // WINDOW_MINUTES if HOURS else 1

spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"USE SCHEMA {SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## マスタ（初回のみ作成）

# COMMAND ----------

DEPOTS = [
    # depot_id, depot_name, region
    ("D01", "江東センター", "関東"),
    ("D02", "川崎センター", "関東"),
    ("D03", "さいたまセンター", "関東"),
    ("D04", "千葉センター", "関東"),
    ("D05", "名古屋センター", "中部"),
    ("D06", "浜松センター", "中部"),
    ("D07", "大阪南港センター", "関西"),
    ("D08", "神戸センター", "関西"),
    ("D09", "京都センター", "関西"),
    ("D10", "福岡センター", "九州"),
    ("D11", "札幌センター", "北海道"),
    ("D12", "仙台センター", "東北"),
]
DEPOT_WEIGHTS = [14, 11, 10, 9, 10, 5, 11, 7, 6, 8, 5, 4]
# 拠点ごとの遅配のしやすさ（デモ用に差をつける）
DEPOT_DELAY_RATE = {d[0]: r for d, r in zip(DEPOTS, [0.08, 0.06, 0.07, 0.05, 0.06, 0.04, 0.10, 0.05, 0.06, 0.07, 0.12, 0.09])}
DRIVERS_PER_DEPOT = 25

if not spark.catalog.tableExists("a7_bronze_depots"):
    depots = [Row(depot_id=d[0], depot_name=d[1], region=d[2]) for d in DEPOTS]
    spark.createDataFrame(depots).write.saveAsTable("a7_bronze_depots")
    spark.sql("COMMENT ON TABLE a7_bronze_depots IS '拠点マスタ（配送管理システムから連携）'")

if not spark.catalog.tableExists("a7_bronze_drivers"):
    rnd = random.Random(42)
    drivers = [
        Row(
            driver_id=f"{d[0]}-{n:03d}",
            depot_id=d[0],
            employment_type=rnd.choices(["社員", "委託"], weights=[60, 40])[0],
            vehicle_type=rnd.choices(["軽バン", "2t トラック"], weights=[70, 30])[0],
        )
        for d in DEPOTS
        for n in range(1, DRIVERS_PER_DEPOT + 1)
    ]
    spark.createDataFrame(drivers).write.saveAsTable("a7_bronze_drivers")
    spark.sql("COMMENT ON TABLE a7_bronze_drivers IS 'ドライバーマスタ（配送管理システムから連携）'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 配送実績（5 分ごとに追記）
# MAGIC
# MAGIC | 列 | 内容 |
# MAGIC |---|---|
# MAGIC | `status` | `delivered`（配達完了）/ `absent`（不在で持ち戻り）/ `returned`（受取拒否・住所不明で返送） |
# MAGIC | `promised_ts` | お届け予定時間帯の終了時刻 |
# MAGIC | `completed_ts` | 配達完了・持ち戻り・返送を記録した時刻 |

# COMMAND ----------

SHIPMENT_SCHEMA = T.StructType(
    [
        T.StructField("shipment_id", T.StringType(), False),
        T.StructField("depot_id", T.StringType(), False),
        T.StructField("driver_id", T.StringType(), False),
        T.StructField("package_size", T.StringType(), False),
        T.StructField("weight_kg", T.DoubleType(), False),
        T.StructField("pickup_ts", T.TimestampType(), False),
        T.StructField("promised_ts", T.TimestampType(), False),
        T.StructField("completed_ts", T.TimestampType(), False),
        T.StructField("status", T.StringType(), False),
    ]
)

SIZES = ["S", "M", "L"]
SIZE_WEIGHTS = [50, 35, 15]
WEIGHT_RANGE = {"S": (0.2, 2.0), "M": (2.0, 10.0), "L": (10.0, 25.0)}

now = datetime.now(timezone.utc).replace(tzinfo=None)
latest_end = now.replace(minute=now.minute - now.minute % WINDOW_MINUTES, second=0, microsecond=0)

rnd = random.Random()
depot_ids = [d[0] for d in DEPOTS]

shipments = []
for w in range(N_WINDOWS, 0, -1):
    window_start = latest_end - timedelta(minutes=WINDOW_MINUTES * w)
    batch_id = window_start.strftime("%Y%m%d%H%M")
    for i in range(rnd.randint(35, 50)):
        depot_id = rnd.choices(depot_ids, weights=DEPOT_WEIGHTS)[0]
        size = rnd.choices(SIZES, weights=SIZE_WEIGHTS)[0]
        completed_ts = window_start + timedelta(seconds=rnd.randint(0, WINDOW_MINUTES * 60 - 1))
        pickup_ts = completed_ts - timedelta(minutes=rnd.randint(30, 360))
        late = rnd.random() < DEPOT_DELAY_RATE[depot_id]
        if late:
            promised_ts = completed_ts - timedelta(minutes=rnd.randint(5, 120))
        else:
            promised_ts = completed_ts + timedelta(minutes=rnd.randint(0, 120))
        shipments.append(
            (
                f"S{batch_id}{i:03d}",
                depot_id,
                f"{depot_id}-{rnd.randint(1, DRIVERS_PER_DEPOT):03d}",
                size,
                round(rnd.uniform(*WEIGHT_RANGE[size]), 1),
                pickup_ts,
                promised_ts,
                completed_ts,
                rnd.choices(["delivered", "absent", "returned"], weights=[88, 10, 2])[0],
            )
        )

# 障害注入テスト：上流だけ重量列の命名を変更する。
# 下流は旧名 weight_kg を参照するため、列解決エラーになる想定。
# 実行前に、検証用テーブルの列名も対応する移行手順で変更すること。
df = (
    spark.createDataFrame(shipments, SHIPMENT_SCHEMA)
    .withColumnRenamed("weight_kg", "package_weight_kg")
    .withColumn("_ingested_at", F.current_timestamp())
)
df.write.mode("append").saveAsTable("a7_bronze_shipments")

print(f"{latest_end - timedelta(minutes=WINDOW_MINUTES * N_WINDOWS):%Y-%m-%d %H:%M} 〜 {latest_end:%H:%M}（UTC）の {len(shipments)} 件を a7_bronze_shipments に追記しました")
