# CS425 MP3: Distributed Key-Value Store (DKVS) Design Document

本文檔用於記錄 MP3 開發過程中的架構設計、關鍵技術決策（Design Decisions）、六大研發步驟（Roadmap）以及各模組的實作規範。

---

## 一、關鍵架構與技術決策 (Design Decisions)

### 1. 一致性雜湊環 (Consistent Hashing Ring)
* **Hash 演算法**：**SHA-1**
  * SHA-1 產生 160-bit (20 bytes) 摘要。
  * **Ring 空間映射方式**：取 SHA-1 摘要的前 8 個 bytes（轉為大端序 64 位元無號整數 `uint64_t`），映射至 $[0, 2^{64}-1]$ 的環狀整數空間。
  * **優點**：分佈極均勻且計算迅速，`uint64_t` 容易進行數值比較、排序與二分搜尋（Binary Search）。
* **節點 Ring ID 輸入**：**Node IP**
  * 在 10 台 VM 正式環境下，各機器擁有唯一 IP（例如 `10.0.0.1`）。以 IP 作為 SHA-1 輸入字串計算其 Ring ID。
  * *(備註：若在同一台機器以不同 Port 進行本機單元測試時，可彈性支援以 `IP:Port` 作為備用識別)*。
* **Key ID 計算方式**：使用與節點完全相同的 SHA-1 邏輯，以字串 Key 計算其 64-bit Hash 值。
* **副本放置規則 (Replication Factor $N = 5$)**：
  * 給定 Key ID，在環上順時針尋找第一個 $\ge \text{Key ID}$ 的節點（若到底則環狀繞回至第 0 個節點）。
  * 該節點即為 Primary Replica，接著順時針取接續的節點，組成總共 **$N = 5$ 個不同節點** 的 Replica Set。

---

## 二、六大研發推進步驟 (Development Roadmap)

### 步驟一：一致性雜湊環與節點路由 (Consistent Hashing Ring & Routing) 【✅ 已完成】
- [x] **SHA-1 演算法實作**：撰寫無外部依賴的 `SHA1.hpp`，提供 64-bit Hash 轉換。
- [x] **環結構維護**：在 `MembershipList` 中維護 `ring_nodes`，依 `ring_id` 升序排列。
- [x] **複本查找邏輯 (`get_replicas`)**：實作二分搜尋與順時針取模運算，給定 Key 輸出 $N=5$ 個負責節點。
- [x] **動態發現與查表法**：Gossip 發現新鄰居時自動加入 `ring_nodes` 並按查表法記錄 `node_id`。
- [x] **CLI 指令支援**：實作 `ls <key>` 查詢複本資訊，以及 `list_mem_ids`（依 `nodeID` 升序輸出各節點成員與 Ring ID）。

---

### 步驟二：MP2 成員管理與故障模型微調 (Fail-Recover Model) 【✅ 已完成】
- [x] **調整為 Fail-Recover 模型**：
  - 將 Gossip 的疑慮逾時（suspicion timeout）設為無限大，節點心跳超時時標記為 `suspected` / `down`，**嚴禁從清單除名**。
  - 節點重啟後發送 `refute` 訊息公告自己已復活，狀態刷回 `alive` / `up`。
- [x] **固定初始拓撲**：10 台機器就位後，不處理動態節點 Join/Leave；即使崩潰，節點在環上的位置與 Ring ID 永久保留。

---

### 步驟三：本地儲存引擎與持久化 (Local Storage Engine & Durability) 【✅ 已完成】
- [x] **本地 KV 儲存設計**：
  - 支援任意二進位資料（opaque bytes，最大 1 MiB）。
  - 明確區分「空字節（Empty bytes）」與「查無此值（`NOT_FOUND`）」。
  - 採用細粒度鎖（Per-key lock 或 Lock striping），**嚴禁使用全局鎖 (No Global Locks)**。
- [x] **磁碟持久化 (Durability) 與崩潰復原 (Crash Recovery)**：
  - 收到寫入並在發送 ACK 前，必須寫入磁碟並執行 `fsync`，記錄 Key、Value、版本資訊（Timestamp/Tag）。
  - 節點重啟時自動從硬碟載入已持久化的資料與元數據。
- [x] **模式切換資料清空**：支援在切換 Consistency Mode（Strong $\leftrightarrow$ Eventual）時清空所有 KV 資料與 metadata。
- [x] **CLI 指令支援**：實作 `liststore` 列出本地儲存的所有 Key 名稱、KeyID 與本機 Ring ID。

---

### 步驟四：網路 RPC 與通訊架構 (Networking & Concurrency) 【✅ 已完成】
- [x] **通訊層建立**：建立高併發 TCP Server/Client，支援 1 MiB 傳輸與 `SO_REUSEADDR`。
- [x] **通訊協定規範**：定義二進位長度前綴 `KVMessage` 與 `kv_protocol` 序列化/反序列化（PUT, GET, GET_TAG, CLEAR 等）。
- [x] **終端即時輸出規範**：
  - Replica 收到與回應請求時，即時印出：
    `<local timestamp>: <received|responded><get|put> <key>`
  - Client 端在操作完成時印出完成狀態，PUT 需列出被寫入成功的 VMs。
- [x] **逾時與容錯機制**：使用非阻塞 `connect` 與 `poll` 實作精確逾時（預設 2 秒），連線失敗或超時立即回報，嚴禁誤判為 `NOT_FOUND`。
- [x] **單一副本讀取與 CLI 整合**：實作 `get_from_replica` 專供測試讀取指定單一節點，並在 `main.cpp` 支援 `getfromreplica <VMaddress> <key> <localfilename>` CLI 指令。
- [x] **主程式啟動與整合**：在 `main.cpp` 啟動 `KVServer`（背景監聽 `gossip_port + 500`），初始化 `KVCoordinator`，並於結束時優雅關閉。Makefile 納入 `kv_coordinator.o`。

---

### 步驟五：三種一致性模式實作 (Consistency Protocols)
- [ ] **`eventual-noRR`（最終一致性，無讀修復）**：
  - 支援可配置 $R, W$（預設 $R=2, W=2, N=5$）。
  - PUT 廣播給所有可達 replicas，收到 $W$ 個持久化 ACK 後即回覆 Client，其餘非同步傳播。
  - GET 向 replicas 收集 $R$ 個合格回應取最新版本。衝突依 LWW 解決，時間戳格式為 `(timestamp, processID)`。
- [ ] **`eventual-RR`（最終一致性，具讀修復）**：
  - GET 收集 $R$ 個回應即回覆 Client，隨後在背景向所有可達 replicas 比對版本，針對落後或缺漏者發起 Read Repair。
  - 詳細記錄修復日誌（回傳版本、可達 replicas、收到的回應與修復動作）。
- [ ] **`strong`（線性一致性 Linearizability - 兩階段 ABD 演算法）**：
  - PUT Phase 1：向 Quorum 查詢最新 Tag $(ts, pid)$，選定新 Tag $(ts_{max}+1, my\_id)$。
  - PUT Phase 2：將新值與新 Tag 寫入 Quorum 並等待 ACK。
  - GET Phase 1：向 Quorum 查詢取得最新 Tag/Value。
  - GET Phase 2：將讀到的最新值寫回 Quorum（Write-back），確保 Linearizability。
- [ ] **擴充 CLI 指令**：
  - `consistency_mode {strong, eventual-noRR, eventual-RR}`：全局模式切換。
  - `getfromreplica VMaddress key localfilename`：專供測試讀取單一副本，不觸發 read repair。
  - `multiput (key, VMi, ..., VMj)`：多節點併發寫入測試。

---

### 步驟六：測試、效能評測與報告 (Testing, Benchmarks & Report)
- [ ] **MP1 日誌整合**：Key 操作日誌格式相容 MP1 grep 查詢，支援 Demo 驗證。
- [ ] **單元測試與線性一致性驗證**：撰寫測試腳本，建議使用 Porcupine / Jepsen 檢驗 Strong 模式。
- [ ] **容錯測試**：使用 `kill -9` 模擬節點崩潰與重啟復原。
- [ ] **實驗 (i) 效能比較**：
  - 比較 `Strong`、`Eventual-noRR (R=1, W=1)`、`Eventual-noRR (R=2, W=2)`。
  - 10 VMs, 100,000 keys, 1 KiB, 1~10 clients 均勻分佈。
  - 繪製 Throughput (y) vs. Mean Latency (x) 曲線圖。
- [ ] **實驗 (ii) Read Repair 影響**：
  - 比較 `Eventual-noRR` vs. `Eventual-RR` ($R=1, W=1$, 10 clients)。
  - 99% 操作集中在 10 個熱門 Key。
  - 繪製 Throughput 與 Mean Latency 長條圖 (Bar plot)。
- [ ] **報告撰寫與整理**：撰寫報告（< 3 頁，12pt）並在 `llm_use/` 儲存對話紀錄。

---

## 三、決策歷史紀錄 (Changelog)

* **2026-10-18**：
  * 完成「步驟三 CLI 收尾」：在 `main.cpp` 整合 `Storage`，實作 `liststore` 指令列出本地所有 Key、KeyID 與本機 Ring ID。
  * 完成「步驟四：網路 RPC 與通訊架構 (Networking & Concurrency)」之核心實作：
    * 設計並實作二進位長度前綴協定 `KVMessage` 與 `kv_protocol`（支援 1 MiB 任意二進位資料與 null byte）。
    * 實作 `KVServer` TCP 副本服務端，支援多執行緒併發連線，並符合規格要求的精準時間戳記終端日誌。
    * 實作 `KVCoordinator` 客戶端基石：非阻塞 `connect` 與 `poll` 2 秒逾時保護、`call_rpc` 與 `get_from_replica`。
    * 撰寫 `test_step4_rpc.cpp` 整合測試，6 大測試項目（Server 啟停、PUT/GET RPC、NOT_FOUND 判定、1 MiB 傳輸、逾時保護）全數通過。
* **2026-10-17**：
  * 完成「步驟二：MP2 成員管理與故障模型微調 (Fail-Recover Model)」：移除清理刪除節點機制，支援節點重啟後以較大心跳直接恢復為 Alive，拓撲與環保持永久固定，新增 `test_step2.cpp` 通過測試。
  * 完成「步驟三：本地儲存引擎與持久化 (Local Storage Engine & Durability)」：設計並實作 `Storage` 類別，採用 64 個 Lock Striping 分段鎖消除全局鎖競爭；支援 1 MiB 任意 binary 資料與 `fsync` 原子檔案替換持久化；實作崩潰自動復原與清理未完成暫存檔；新增 `test_storage.cpp` 通過測試。
* **2026-10-16**：
  * 決定 Hash 函數採用 **SHA-1**（前 64-bit 作為 Ring ID）。
  * 決定 Node Hash 輸入以 **IP** 為主。
  * 確立六大研發步驟與模組推進方針。
  * 完成「步驟一：一致性雜湊環與節點路由」之設計、實作與編譯驗證。
