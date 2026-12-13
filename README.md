# a7 配送実績パイプライン

配送管理システムから配送実績を取り込み、拠点別の配送品質と地域別の物量を集計するパイプラインです。

```
配送管理システム ──(毎時)──▶ a7_bronze_shipments ─┐
                             a7_bronze_depots    ─┼─▶ a7_silver_deliveries ─┬─▶ a7_gold_depot_daily
                             a7_bronze_drivers   ─┘                        └─▶ a7_gold_region_volume
```

| ジョブ | 起動 | 内容 |
|---|---|---|
| `a7_ingest_shipments_job` | 毎時 5 分（Asia/Tokyo） | 1 時間分の配送実績を `a7_bronze_shipments` に追記する |
| `a7_transform_delivery_job` | `a7_bronze_shipments` の更新 | silver と gold を作り直す |

- カタログ・スキーマ：`demo_hatakeyama_catalog.a7_genie_zero_ops`
- コンピュート：サーバーレス
- ジョブはこのリポジトリの `main` ブランチのコードで動きます（Git ソース）。

## 主なテーブル

| テーブル | 粒度 | 主な利用者 |
|---|---|---|
| `a7_silver_deliveries` | 配送 1 件 | アナリスト |
| `a7_gold_depot_daily` | 日 × 拠点 | 運行管理部（遅配率・不在率のダッシュボード） |
| `a7_gold_region_volume` | 日 × 地域 × サイズ | 配車計画 |

- `status` は `delivered`（配達完了）、`absent`（不在で持ち戻り）、`returned`（返送）のいずれかです。
- 遅配率は、配達完了のうち、お届け予定時刻を過ぎた割合です。

## デプロイ

```bash
databricks bundle deploy -p fe-vm-demo-hatakeyama
```

変更は Pull Request でレビューしてから `main` にマージしてください。
