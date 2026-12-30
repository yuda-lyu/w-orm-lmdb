# 規則帳本

本檔為套件設計與開發階段之規則帳本,為要求程式碼須長成什麼樣,或由規格產出之測試(項目/說明/流程)有哪些,包含軸、單一擁有者、已知限制、破壞性變更紀錄,以及對應是哪些測試檔案或指令等,由agent自行編列、擴充與維護.

- 系列規格: `w-orm系列套件統一規格.md`(2026-10-12 由 `資料庫函數回傳定義計算.md` 改名;他專案之引用已同步).以下「規格」即指此檔.
- 全套測試: `npm test`(即 `mocha --parallel "test/*.test.mjs" --timeout 180000`),2026-10-14 為 16 檔 206 案, 2026-10-17 增 `unit-find-whitelist.test.mjs` 為 17 檔(本行原記 458 案,與 R-FIND-01 所記 492 不一致;2026-10-18 基準實測 492 案 = 206 + 286), 2026-10-18 增 `unit-save-merge.test.mjs`(63 案)為 18 檔 555 案;2026-10-20 增 `unit-wellformed.test.mjs`(案例表逐案,2630 passing + 210 pending)與 `unit-backup.test.mjs`(25 案)為 20 檔,全套 3224 passing、210 pending、0 failing(本行 555 案之基準與實測有出入,以當次實測為準);2026-10-28 增 `unit-diaglog.test.mjs`(56)、`unit-diaglog-run.test.mjs`(28)、`unit-urlerr.test.mjs`(12)為 23 檔,全套 3320 passing、210 pending、0 failing(R-DIAG-01);2026-10-29(mig-lmdb)診斷輸出改用 wsemi 共用模組,`unit-diaglog`(26)、`unit-diaglog-run`(29)、`unit-urlerr`(16)改寫,新增 `unit-diagerr`(22)、`unit-diagsite`(10)為 24 檔,全套 3327 passing、210 pending、0 failing(以最後一次全套實測為準,見 `sgud/state/state.md`);2026-11-20(第 557 項,oro557c)增 `unit-pkgiven.test.mjs`(255)、`unit-readable.test.mjs`(189)與敵意值工廠 `test/tools/hostile.mjs`,全套 3771 passing、210 pending、0 failing(R-PKGIVEN-01、R-READABLE-01).單檔: `npx mocha --no-parallel test/<檔名> --timeout 180000`.
- 測試暫存落 `test/_tmp/<案名>/` 並於 after 刪除;備份測試之子程序工具 `test/tools/batchWriter.mjs`、`closeDuringBackup.mjs`、`killDuringBackup.mjs`、`countRows.mjs`(見 R-BACKUP-01);子程序工具 `test/tools/rawLmdbWriter.mjs`(裸 lmdb 寫入者,無讀取路徑,支援 put/remove 之提交標記檔、持續寫入、mark、reader slot 取樣)、`test/tools/closeAfterReject.mjs`(寫入遭整批性錯誤 reject 後立即 close,以離開碼與結束標記判定是否崩潰).
- **2026-10-20(第 66 項批 1a、issue #11)後 `src/WOrmLmdb.mjs` 之行號再大幅位移(建構、`procPk` 之後、`save`、`del`、`close` 各處新增,檔尾增 `backup`),以下舊規則之行號僅供參考,一律以函數名 Grep 定位**;本日新增規則(R-ORMSTR-01、R-BACKUP-01)之行號為 2026-10-20 現況.
- 行號以 2026-10-14 修正後之 `src/WOrmLmdb.mjs` 為準(2026-10-14 依 `git diff` 之 hunk 逐一對應並核對該行內容,腳本 `tmp/run03-linemap.mjs`).2026-10-18 `save` 增 `merge` 後,`save` 起(原 `:705`)之後的行號全數位移 +6~+17(外審修正 `merge` 取值移入 `try` 等又增行,分兩次對應),已依同腳本逐一對應(24 個舊行號核對內容皆 SAME)並以 `tmp/run04-remap-rulebook.mjs`、`tmp/run04-remap2-rulebook.mjs` 更新本檔(僅對應表內之舊行號,各 28 處);位移前之行號不變.

## 分冊索引

2026-12-30 起依類型分冊(只搬移,條號、節號、標題與內容不變).他處所引之「rulebook.md 之某條」依下表找到所在之檔.新增時編號續用、寫入所屬分冊,並更新本表.

| 檔 | 內容 | 條號或節 |
|---|---|---|
| `rulebook.md`(本檔) | 總說明(測試、行號之說明)、分冊索引、輸入之列與事件二類之指引 | — |
| `rulebook_row.md` | 輸入之列:列之單位、值為 `undefined` 之欄、`[{}]`、無數據時之選項檢核、同批同主鍵、`save` 之取代、二進位值之存入、各寫入入口之對照表 | R-ROWUNIT-01、R-UNDEF-01、R-EMPTYROW-01、R-EMPTYOPT-01、R-SAMEPK-01、R-MERGETYPE-01、R-VIEWBYTES-01、R-SAMESTORED-01 |
| `rulebook_evt.md` | 事件經 `evEmit` 派發、批次之元素須為物件、輸入之複製、`useCache` 之快取版次 | R-EVSEND-01、R-ROWSHAPE-01、R-OWNDATA-01、R-FILEKEY-01 |
| `rulebook_find.md` | 條件(find)之入口檢核、支援範圍、系列條件白名單、`delAll` 與 find 之頂層語意;條件以字串限定主鍵者只讀取該些列;`delAll` 之刪除對象 | R-PKFIND-01、R-DELALL-01、R-FIND-01、〈條件(find)之支援範圍〉、〈delAll 與 find 之頂層語意〉、〈系列條件白名單〉 |
| `rulebook_read.md` | 寫交易外之讀取須見他方已提交之資料(讀交易重設、整表讀取之分段與名額);讀取失敗不回報為查無;超過鍵長上限之主鍵視為未命中 | R-READ-01～R-READ-03 |
| `rulebook_write.md` | 存入之鍵與列內 `id` 一對一;`change` 事件不改變回傳、整批拒絕者不發;單一程序內之寫入原子性;整批性錯誤於寫入前檢出;`save` 之 `option.merge`、`autoInsert` 與內容相同之判定 | R-ROWKEY-01、R-EVENT-01、R-WRITE-01、R-WRITE-02、R-SAVE-01 |
| `rulebook_str.md` | 主鍵、寫入資料、opt 不得含孤立代理字元(主鍵並不得含 NUL) | R-ORMSTR-01 |
| `rulebook_pk.md` | 主鍵之「未帶」與「給了而非字串」;只認自有可列舉之資料屬性 | R-PKGIVEN-01、R-PKOWN-01 |
| `rulebook_readable.md` | 不可讀之輸入依原失敗通道以固定詞彙拒絕(wsemi `chkReadable`);全族對齊口徑 A1~A6 | R-READABLE-01 |
| `rulebook_conn.md` | 決定儲存位置之設定給了而無效者拒絕;路徑內外判定用 `isPathInside`、檔案函數 `{ error }` 之轉拋;`close()` 之後之操作一律拒絕 | R-CLOSE-01、R-STOREOPT-01、R-PATHIN-01 |
| `rulebook_backup.md` | `backup(fpTar, { compact })` 之規則、變異與已知限制 | R-BACKUP-01 |
| `rulebook_errmsg.md` | `getErrMsg` 永不拋錯、取值用 wsemi `getErrorMessage`、固定詞彙 `unknown error` 不經遮罩 | R-ERRMSG-01 |
| `rulebook_diag.md` | 用 wsemi 之 `getDiag`、`getDiagSecrets`;本套件宣告之秘密來源、代碼集合、具名樣式與 safe 鍵;站點全集 | R-DIAG-01 |
| `rulebook_breaking.md` | 各次不相容變更 | 〈破壞性變更紀錄〉 |

## R-ROWUNIT-01、R-UNDEF-01、R-EMPTYROW-01、R-EMPTYOPT-01、R-SAMEPK-01、R-MERGETYPE-01、R-VIEWBYTES-01 輸入之列

見分冊 `sgud/rule/rulebook_row.md`:列之單位、值為 `undefined` 之欄、`[{}]`、無數據時之選項檢核、同批同主鍵、`save` 之取代、二進位值之存入與 `Blob` 之拒絕,及各寫入入口之對照表.

## R-EVSEND-01、R-ROWSHAPE-01、R-OWNDATA-01、R-FILEKEY-01 事件、列之形狀、輸入之複製與快取之版次

見分冊 `sgud/rule/rulebook_evt.md`:`change`、`error` 經 wsemi `evEmit` 派發、批次之元素須為物件、檢核與寫入皆不執行呼叫端之程式、`useCache` 之快取以行程層之版次判定.
