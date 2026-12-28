# deployvera-heartbeat-probe

## 繁體中文

零金鑰的 24 小時容器心跳與喚醒延遲測試程式，用於驗證 DeployVera Container Free（$0/月）是否會休眠、喚醒是否延遲，以及重啟後磁碟是否保留資料。

- 完全不含任何金鑰、API Key 或交易／下單程式碼。
- 只用 Python 3.12 標準函式庫，沒有任何 pip 相依套件。
- 監聽 `0.0.0.0:$PORT`（未設定 `PORT` 時預設 `8080`）。
- 每分鐘在 UTC `HH:MM:05` 記錄一次 tick，並計算相對排程時間的延遲 `delay_s`；每小時 UTC `HH:01:05` 另外記為 hourly tick，並重新查詢 Binance 公開時間接口。
- 啟動時讀取 `/app/data/heartbeat.jsonl` 內先前的 boot 紀錄，用來判斷容器是否重啟、資料是否跨重啟保留。
- 啟動時以唯讀方式查詢出口 IP 地區（ipinfo.io，失敗時改用 ifconfig.co）與 Binance 公開接口 `/fapi/v1/time`（不需驗證，可看出是否回 HTTP 451 地區封鎖）。

端點（皆回傳 JSON）：

| 路徑 | 內容 |
| --- | --- |
| `/`、`/health` | 摘要：boot_id、啟動時間、運行秒數、先前 boot 次數、延遲統計、最近一次 tick、出口地區、Binance 探測結果 |
| `/hourly` | 本 boot 記錄的每小時 `HH:01:05` UTC tick（記憶體最多保留 72 筆） |
| `/recent` | 最近 120 筆每分鐘 tick |

注意：`/app/data` 若未掛載持久磁碟，容器重建後資料會消失；`prior_boots_seen` 為 0 即代表資料未保留或首次啟動。

## English

A zero-secret 24-hour container heartbeat and wake-latency probe for DeployVera Container Free ($0/mo). It contains no secrets, no API keys, and no trading or order code, and uses only the Python 3.12 standard library.

It listens on `0.0.0.0:$PORT` (default `8080`). Every minute at UTC `HH:MM:05` it records a tick and its delay versus the scheduled time; at UTC `HH:01:05` the tick is also recorded as an hourly tick and the public Binance time endpoint is re-checked. On startup it counts earlier boot records in `/app/data/heartbeat.jsonl` to detect restarts and disk persistence, and runs read-only egress geolocation and Binance public `/fapi/v1/time` probes.

Endpoints (JSON): `/` and `/health` (summary), `/hourly` (hourly `HH:01:05` UTC ticks), `/recent` (last 120 minute ticks).
