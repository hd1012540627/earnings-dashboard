# 財報季總覽：標普 500＋台灣 50（Supabase + yfinance）

```
Yahoo Finance（yfinance）──┐
Wikipedia（S&P 500 成分股）─┤
MoneyDJ（0050 持股權重）────┼─► etl/update.py ──► Supabase ──► web/index.html
證交所／公開資訊觀測站（月營收）┘      ▲ 每個交易日自動跑        （REST，publishable key 唯讀）
                                   GitHub Actions 或 Mac launchd
```

同一頁上方切換「標普 500｜台灣 50」（網址 `#sp500`／`#tw50`）。兩個指數都有：板塊／產業總覽（可排序、點進去看個股）、個股表（搜尋、篩選、排序）。台灣 50 另有「含／不含台積電」切換與月營收區塊。

## 檔案

| 路徑 | 用途 |
|---|---|
| `supabase/schema.sql` | 建表、唯讀 RLS、`v_earnings` 檢視表（已在你的 Supabase 專案建好） |
| `etl/update.py` | 抓成分股、EPS／營收／共識、公布時點、股價反應、月營收，upsert 進 Supabase；季別定稿時開 GitHub Issue |
| `web/index.html` + `web/config.js` | 儀表板。`config.js` 放 Supabase URL 與 publishable key（公開金鑰） |
| `.github/workflows/update.yml` | 雲端背景檢查（每個交易日 1 次） |
| `.github/workflows/pages.yml` | 把 `web/` 發布到 GitHub Pages |
| `scripts/install_mac_schedule.sh` | 改在本機跑背景檢查（每天 06:30） |

## 資料表

| 表 | 內容 |
|---|---|
| `companies` | 代碼、名稱、市場（US/TW）、板塊／產業中文、GICS 子產業 |
| `index_members` | 各指數目前成分股、0050 持股權重 |
| `seasons` | 每個指數每一季：公布家數、是否定稿（`status`、`completed_at`） |
| `earnings` | 每個指數 × 季 × 公司：EPS／營收實際與共識、Surprise、去年同季、股價反應 |
| `monthly_revenue` | 台股月營收（千元）：當月、上月、去年同月、累計 |
| `refresh_log` | 每次 ETL 執行紀錄（網頁右上角「資料更新」讀這裡） |

## 設定

1. `.env.example` 複製成 `.env`，填 `SUPABASE_URL`、`SUPABASE_SERVICE_ROLE_KEY`（Supabase → Project Settings → API Keys 的 **secret key** `sb_secret_…`，或舊版 `service_role`）。
2. 第一次灌資料：
   ```bash
   pip install -r etl/requirements.txt
   python3 etl/update.py                    # 兩個指數：本季＋前一季
   python3 etl/update.py --seasons 2026Q2   # 選用：回補更早的季別
   ```
3. 打開 `web/index.html`（或下面的 GitHub Pages 網址）。

本機預覽不連 Supabase：`python3 etl/update.py --sink json`，再 `python3 -m http.server 8765 --directory web`，開 `http://localhost:8765/?local`。

## GitHub Actions 自動更新 + GitHub Pages 網址

1. 把專案推到 GitHub（免費帳號建議 **public** repo：Actions 不計分鐘、Pages 免費；資料都是公開市價，金鑰只放在 Secrets）。
2. **Settings → Secrets and variables → Actions → New repository secret**，新增 `SUPABASE_URL`、`SUPABASE_SERVICE_ROLE_KEY`。有裝 GitHub CLI 的話：`gh secret set -f .env`
3. **Settings → Pages → Source 選「GitHub Actions」**，儀表板會在 `https://<帳號>.github.io/<repo>/`。
4. **Actions → 更新財報資料 → Run workflow** 手動跑一次確認成功。

| Workflow | 觸發 | 做什麼 |
|---|---|---|
| `update.yml` | 週一～五 UTC 22:30（台北 06:30），或手動 | 跑兩個指數的 ETL；定稿時開 Issue；重新啟用排程，避免公開 repo 60 天無活動被停用 |
| `pages.yml` | `web/` 有變更推上 main，或手動 | 發布 `web/` 到 GitHub Pages |

**通知**：某一季全數公布、股價窗口也結束 → 定稿時，workflow 會開一則 Issue「台灣 50 2026Q4 財報季定稿」，內含 Beat/Miss 比例、Surprise、年增與儀表板連結，GitHub 會寄信給你（需要在 GitHub → Settings → Notifications 開著 Email）。ETL 失敗時 GitHub 也會寄信，網頁右上角顯示「上次更新失敗」。

## 自動更新怎麼運作

- 每次執行，每個指數各自追蹤「本季＋前一季」中還沒定稿的季別。季別以財季結束月份分：2026Q3 = 2026/08–10（台股 9 月底的季報就在這季）。
- 尚未公布的公司：每次都保存最新的 EPS／營收共識與預計公布日。
- 公司公布後：寫入實際 EPS、營收、Beat/Meet/Miss，營收共識凍結在公布前最後一次快照；兩個交易日後補上股價反應。
- **全部公布、且最後一家的股價窗口結束** → 該季定稿（`status = complete`），之後不再改動並開 Issue 通知。Yahoo 完全沒資料的公司不擋定稿；季別結束 120 天後一律定稿。
- **網頁預設只看定稿的季別**，新一季定稿後自動換過去；進行中的季可從右上角選單切換（標示「未定稿」）。網頁不做即時輪詢。
- 背景檢查每個交易日只跑一次（約 2 分鐘）。不能等季末才跑：營收 Surprise 需要每家公司**公布前**的共識，而且 Supabase 免費專案 7 天沒有活動會被自動暫停。
- 台灣 50 的成分股與權重每天從 MoneyDJ 的 0050 持股頁更新；抓不到時沿用資料庫裡的名單。月營收每天抓證交所最新月份。

## 指標定義

- **EPS 結果**：實際 EPS 與四捨五入到 0.01（美元／新台幣）的共識相同為「符合」，高於為「超預期」。
- **Surprise／年增（板塊）**：加總後再比，獲利 = EPS × 流通股數。Surprise 與「已公布」只算已公布公司；「含預估」把未公布公司換成最新共識。不到一半公司有資料的格子顯示「—」。
- **財報後股價**：公告前最後一個未受影響的收盤 → 消化公告後第 2 個交易日收盤（收盤後公布從隔天算起；美股 16:00、台股 13:30）。超額 = 同期間減去 S&P 500／加權指數。
- 同公司多股權（GOOGL/GOOG、FOXA/FOX、NWSA/NWS）彙總只算一次。
- EPS Surprise 超過 ±100% 的公司不計入獲利的 Surprise／年增加總（多半是一次性損益）。
- **台灣 50**：產業用證交所分類，依權重排序。「不含台積電」把 2330 從總覽、個股表、月營收一起拿掉。營收年增優先用公開資訊觀測站月營收加總（與 Yahoo 季營收差 3% 內才用；金控等口徑不同改用 Yahoo 損益表）。
- **月營收**：單位億元；產業列的月增、年增是加總後的營收相比。

## 已知限制

- **營收 Surprise**：Yahoo 不提供歷史營收共識，只能靠公布前的快照。系統上線前已公布的公司這欄是「—」；上線後才公布的公司都會有。
- **回補的舊季別**：Yahoo 損益表只保留最近 5 季，回補 2026Q2 時多數美股查不到去年同季營收，那一季營收年增顯示「—」。
- 少數公司 Yahoo 缺資料（Loews 沒有 EPS；富邦金、合庫金缺季度 EPS），顯示未公布、不擋定稿。
- 台股公告若 Yahoo 只有日期沒有時間，時點顯示空白，股價窗口涵蓋公告當天與隔天。
- Yahoo 偶爾對雲端主機 IP 限流；若 GitHub Actions 常失敗，改用 Mac 排程。
