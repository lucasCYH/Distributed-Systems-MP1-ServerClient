# MP4 (RainStorm) 完整檢測與 Demo 驗收指南

本指南涵蓋 **本機單元測試**、**10 台 VM 部署啟動**，以及 **Demo Test 0 ~ Test 3 的完整驗收與標準答案比對方法**。

---

## 一、 本機單元與整合測試（macOS / Linux）

在 repo 根目錄 `Distributed-Systems/` 執行：

```bash
# Linux / CS VM:
make -C MP4 test

# 若本機 macOS 遇到 SDK 版本差異（tapi error）：
SDKROOT=/Library/Developer/CommandLineTools/SDKs/MacOSX26.5.sdk make -C MP4 test
```

預期看到全部 5 組共 **12 個測試案例通過**：
- `dkvs_client`：3 passed（Put/Get、missing key、1 MiB 上限檢查）
- `agent_leader`：2 passed（ISO 時間戳 Audit Log、跨 Agent 拉起/`kill -9`/`terminate_run`）
- `pipeline`：3 passed（轉義/路由、外部算子 pipe、200 tuples/s 雙階段串流）
- `exactly_once`：2 passed（Filter/Aggregate/Transform 算子、App 1 中途殺掉 Stage 1 後重啟恢復且無重複）
- `autoscaling`：2 passed（3 秒內擴容/縮容 + at-least-once 不掉包）

---

## 二、 10 台 VM 叢集部署與啟動（從本機執行）

在 repo 根目錄 `Distributed-Systems/` 依序執行（預設帳號 `cluster_user`，可用 `VM_USER=<netid>` 覆寫）：

```bash
# 1. 同步程式碼並在 10 台 VM 編譯 MP1 + MP4
./MP4/scripts/cluster.sh deploy

# 2. 將本機 MP4/MP4-data.zip 派發到每台 VM 的 MP4/data/ 並解壓
./MP4/scripts/cluster.sh fetch_data

# 3. 啟動 10 台 VM 的常駐服務 (MP1 server + MP3 DKVS + rs_agent)
./MP4/scripts/cluster.sh start

# 4. 確認 10 台 VM 上行程皆正常運作
./MP4/scripts/cluster.sh status
```

### 設定 MP3 為 `N=3, R=2, W=2`（Eventual 模式）
SSH 進 **VM1**（`cluster-vm-01.example.internal`），將 DKVS 切到 `eventual_norr`：
```bash
cd ~/Distributed-Systems
echo "consistency_mode eventual_norr" >> cmd_mp3_1.txt
```
*(可用 `tail -n 10 logs/mp3_1.log` 確認已切換成功)*

### 確認 Data 檔名
在 VM1 確認解壓後的兩個 CSV 檔名（若檔名不是 `dataset1.csv` / `dataset2.csv`，執行 Test 腳本時用 `SRC_FILE=MP4/data/<檔名>` 覆寫）：
```bash
ls -lh ~/Distributed-Systems/MP4/data/
```

---

## 三、 實機測試與正確性檢驗（在 VM1 執行）

所有指令均在 VM1 的 `~/Distributed-Systems` 目錄下執行。

### Test 0：Pre-test（Identity @ 200 tuples/s）
```bash
DEST_FILE="t0_out" SRC_FILE="MP4/data/<dataset1檔名>" ./MP4/scripts/run_test0.sh
```
1. 觀察 console 持續印出資料，等待 Source 跑完（約 15–20 秒）。
2. 在 Leader CLI 輸入：
   ```text
   > final_stage_output t0_out
   > terminate_run
   > quit
   ```
3. **驗證正確性**：
   ```bash
   wc -l MP4/data/<dataset1檔名> t0_out
   diff <(sort MP4/data/<dataset1檔名>) <(sort t0_out)
   ```
   - **通過標準**：行數完全一致，且 `diff` **無任何輸出**。

---

### Test 1：Application 1（Filter + AggregateByKey，無故障 @ 100 tuples/s）
```bash
PATTERN_A="Bicycle" COL_N=2 DEST_FILE="t1_out" SRC_FILE="MP4/data/<dataset1檔名>" ./MP4/scripts/run_test1.sh
```
1. **Check 1（持續輸出）**：另開一個 SSH 視窗到 VM1 觀察：
   - 主視窗會持續印出中間計數（如 `R7-9A 1`, `R7-9A 2`, ...）。
   - 或用 `tail -f logs/worker_s2_*.log` 看即時產出。
2. **Check 2（正確性）**：跑完後在 Leader CLI 執行：
   ```text
   > final_stage_output t1_out
   > terminate_run
   > quit
   ```
   用 Python `csv` 模組算出標準答案並比對：
   ```bash
   python3 -c '
   import csv, collections
   cnt = collections.Counter()
   with open("MP4/data/<dataset1檔名>") as f:
       for line in f:
           if "Bicycle" in line:
               row = next(csv.reader([line]))
               cnt[row[2] if len(row) > 2 else ""] += 1
   for k, v in sorted(cnt.items()):
       print(f"{k} {v}")
   ' > expected_t1.txt

   diff expected_t1.txt <(sort t1_out)
   ```
   *(若使用 Demo 預設範例 `Bicycle` / `col=2`，應看到 `R7-9A 25`、`D11-1 9`、`R3-17 8`、`R4-4 2`、`R7-9 2`、`R7-201P 1`、`R9-5 1`)*
3. **Check 3（效能）**：從啟動到跑完應在 **30 ± 誤差秒** 內。

---

### Test 2：Application 1（Exactly-Once 故障恢復 @ 100 tuples/s）
```bash
PATTERN_A="Bicycle" COL_N=2 DEST_FILE="t2_out" SRC_FILE="MP4/data/<dataset1檔名>" ./MP4/scripts/run_test2.sh
```
1. 啟動後立刻輸入 `list_tasks` 記下某個 **Stage 1（`op_filter`）** 任務的 `<VM-id>` 與 `<PID>`。
2. 等約 **10 秒**（串流進行中），輸入：
   ```text
   > kill_task <VM-id> <PID>
   ```
3. 等待 2–3 秒後再輸入 `list_tasks`，確認同一 `task_id` 已在某台 VM 上用新 PID 重啟成功。
4. 等全部資料跑完後執行：
   ```text
   > final_stage_output t2_out
   > dump_log <VM-id> <PID> dumped_s1.log
   > terminate_run
   > quit
   ```
5. **驗證正確性（TA 必查指令）**：
   ```bash
   # 1. 檢查絕無重複（每行前面數字必須都是 1）
   sort t2_out | uniq -c

   # 2. 與無故障 Test 1 的結果必須完全相同（diff 無輸出）
   diff <(sort t1_out) <(sort t2_out)

   # 3. 檢查 Leader 與 Worker Audit Trail 紀錄
   grep -E "TASK_FAILED|TASK_RESTART|WORKER_RECOVERED|REJECTED_DUP" logs/leader_*.log logs/worker_*.log
   ```

---

### Test 3：Application 2（Filter + Transform 0–2，Autoscaling）
```bash
PATTERN_B="<TA給的pattern>" RATE=<TA給的RATE> LW=<TA給的LW> HW=<TA給的HW> DEST_FILE="t3_out" SRC_FILE="MP4/data/<dataset2檔名>" ./MP4/scripts/run_test3.sh
```
1. 過程中每隔 1–2 秒在 Leader CLI 輸入 `list_tasks`，觀察 Stage 2 任務數隨流量動態增減（> HW 時 +1，< LW 時 -1）。
2. 跑完後執行：
   ```text
   > final_stage_output t3_out
   > terminate_run
   > quit
   ```
3. **驗證正確性**：
   ```bash
   # 1. 檢查 Leader Audit Trail 是否在 3 秒內完成擴/縮容
   grep -E "AUTOSCALE|RATE" logs/leader_*.log

   # 2. 檢查 At-least-once（輸出行數 >= 原檔符合 patternB 的行數）
   grep -c "<TA給的pattern>" MP4/data/<dataset2檔名>
   wc -l t3_out

   # 3. 抽查前 3 欄格式是否正確
   head -n 10 t3_out
   ```

---

## 四、 Demo 前 5 分鐘 Checklist

- [ ] 10 台 VM 已執行 `cluster.sh start` 且 `cluster.sh status` 皆正常
- [ ] VM1 的 `mp3` 已切到 `eventual_norr`（`N=3, R=2, W=2`）
- [ ] 確認 10 台 VM 之間免密 SSH 暢通（TA 可直接從任一台 ssh 到其他台）
- [ ] 確認 `MP4/data/` 下兩個 CSV 檔在 10 台 VM 都存在
- [ ] 清理測試前殘留的舊 `t*_out` 檔案（但**不要刪除**要求保留的 Audit Trail 檔案，每次 run 會自動產生新檔名）
- [ ] 兩人各自準備好 10 秒鐘的分工介紹，並能看懂並解釋 `rs_leader.cpp`、`rs_worker.cpp`、`rs_operator.cpp`、`rs_agent.cpp`
