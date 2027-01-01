# 狀態(現況)

本檔只記現況,不寫過程(過程見 `sgud/exp/experience.md`);各功能之規則與盤點指令見 `sgud/rule/rulebook.md`.

- 本輪(om2118,2027-01-02,晚於 1.0.132;w-orm-level、w-orm-lowdb、w-orm-postgresql 同時修正): 快取版次之鍵與 `backup` 之內外判定共用模組層之 `realOf`(R-FILEKEY-01、R-PATHIN-01);備份暫存夾名由 `wsemi` 之 `genTmpFilePath` 產生,前綴 `.backup-` 不變(R-BACKUP-01);`mingo` 直接匯入,`src/reqMingo.js` 與 `hasProtoName` 已刪(R-FIND-01).回傳、事件與訊息不變.
  - 驗證: `npm test` 為 **5,681 passing / 210 pending / 0 failing**;新寫或改寫之 4 案對改前 `src` 為紅;改前改後對拍 197 批 2,272 步 0 處不同;改動行之機械變異 12 項殺 11,存活 1 項為等價;建置之產物以 `require` 與 `import` 載入實跑相符.
  - 未涵蓋: 全套只於 Windows 執行;真實路徑之新舊比對另於 Linux 跑 16 格.
- 前輪(2027-01-01,主控,排程第 2107、2096 項,晚於 1.0.131): `save` 之列自有 `toJSON` 函數者,比對與寫入為同一次之輸出(R-ROWKEY-01 規則 4);`backup` 之來源位置於建構當下取得(R-BACKUP-01 規則 2).新案 9 項,改前 6 項為紅.只於 Windows 執行.
- 更早(or1923,2026-12-30～31,晚於 1.0.130;w-orm-lowdb、w-orm-lmdb、w-orm-level、w-orm-mongodb 一致): `src/hasRows.mjs`、`src/copyBytes.mjs`、`src/hideAccessors.mjs`、`src/chkStoreOpt.mjs` 四檔與其測試於四套件逐位元組相同(統一規格 T15);內建型別不看標籤,帶欄位者亦不是一列;不能讀取之位元組值整批拒絕;不是一列之元素不複製、不讀取;`opt` 為內建型別之物件者拒絕.本套件另改: `save` 合併寫入而列自有之 `toJSON` 回傳 `Blob` 者整批拒絕.統一規格增 T15〈共用檔〉,比對工具 `test/tools/cmpShared.mjs`.
  - 驗證: `npm test` 為 **5669 passing / 210 pending / 0 failing**(2026-12-31 發布前另改: 實際存入之列是否為一列以 `isRow` 判定,`toJSON` 回傳帶自訂標籤之物件而保有 `id` 者照收;README 之 `Blob` 一句限縮為實際拒絕之情形);改前改後對拍 300 組、4,200 個操作 0 處不同;機械變異 共用檔 335 項殺 327(其餘 6 項等價、2 項為懸置),`copyRows.mjs` 與 `cloneRows.mjs` 26 項、`WOrmLmdb.mjs` 16 項全殺.
  - 未涵蓋: 只於 Windows 執行.共用檔其後已由 w-orm-postgresql、w-orm-reladb、w-orm-mdb 套用(2027-01-01 比對七套件皆相同).
- 更早(ka1773 與續輪 ka1773b,2026-12-28～29,晚於 1.0.129;w-orm-lowdb、w-orm-level、w-orm-lmdb 一致): 事件改經 wsemi `evEmit` 派發;批次內有不是一列之元素者整批拒絕;檢核與寫入皆不執行呼叫端之程式;他領域之 `Date`、`Map`、`ArrayBuffer` 等與本領域者結果相同.本套件另改 `useCache` 之快取於同行程內任何實例寫入該資料表後失效.統一規格已同步;ka1773b 於本套件只加測試,未改 `src`.皆見 `rulebook_evt.md` 與 README〈Breaking changes〉.
  - 驗證: `npm test` 為 **5508 passing / 210 pending / 0 failing**;改前改後對拍 500 組有效輸入(3,000 次操作)0 處不同;機械變異抽樣 60 項殺 54,補案後轉被殺 2,等價 4;三套件共用四檔 100 項殺 94,補案後轉被殺 3,等價 2,懸置 1.
  - 未涵蓋: 只於 Windows 實測(快取版次之鍵另於 Linux 單獨驗過);本輪未另派外審.
- 更早(lm1685,2026-12-28;排程第 1685、1693 項,晚於 1.0.128): `select` 讀取整表時分段(每段 200 列或 4 毫秒,擇先到者)並於各段之間讓出主執行緒,結果仍為同一時點;同一程序至多 4 個同時,超過者排隊;`close()` 等其結束(R-READ-01 規則 3～8).`delAll` 維持一次讀完(R-DELALL-01 規則 1).`src/cloneRows.mjs` 之位元組值複製改用 wsemi 之 `cloneData`.
  - 驗證: `npm test` 為 **5379 passing / 210 pending / 0 failing**(`unit-backup` 之保留裝置名一案因 `wsemi` 已逾 1.9.128 而執行,pending 較前輪少 1);`unit-segread`、`unit-bufcopy` 連跑 20 次、併發類 3 檔連跑 10 次、下游 w-serv-orm 全套連跑 10 次皆無失敗;改前改後對拍 5,670 組 0 處不同;機械變異 184 項殺 173,存活 11 項中 1 項補案後轉被殺、10 項為等價;手寫變異 17 項全殺.
  - 量測(41 次中位數): 20,000 列 × 2 KB 之最長佔用 34.6 → 1.7 毫秒;5,000 列以上之總時增加 0～22%.
  - 主控驗收與外審後(同日): 另以整批插入與刪除為原子寫入之獨立程式驗同一時點(75 輪、17,987 次查詢 0 不符);外審 7 項已處置,已分離之 `Buffer` 改為整批拒絕;全套重跑 5379 passing / 210 pending / 0 failing(w-package-tools 1.1.45).
  - 未涵蓋: 只於 Windows 實測.已知限制: `Map` 之物件鍵不複製.
- 更早(oa1681b,2026-12-27;排程第 1681 項甲輪與其修正輪,w-orm-lmdb、w-orm-level、w-orm-lowdb 三套件一致): 決定儲存位置之設定(`opt` 本身、`opt.url`、`opt.db`、`opt.cl`)給了而無效者,及任一段以點結尾者,於建構時拋錯,不再改用預設位置;`save` 之 `option.autoInsert`、`option.merge` 讀取即拋錯者整批拒絕.皆為破壞性變更,見 README 與帳本〈破壞性變更紀錄〉.其餘四個 w-orm 套件尚未套用(乙輪).歷輪紀錄見 `state_rounds_20261224.md`.
- 版號與依賴: `package.json` 為 1.0.132;`lmdb ^3.5.12`、`mingo ^7.2.8`、`wsemi ^1.9.137`.`dist/`、`docs/` 於發布時產製.
- 前次驗證(oa1681b,2026-12-27,晚於 1.0.127): `npm test` 為 **5323 passing / 211 pending / 0 failing**;名稱以點結尾之 30 案對改前 `src` 為紅;改前改後對拍 1,200 組有效設定(6,058 次操作,含使用端回呼之次數與次序)0 處不同;逐行改壞 18 項皆抓到.五個下游以改動後之 `src` 試跑全數通過.只於 Windows 實測;本輪無外審.
- 前次驗證(2026-12-27,主控,第 1684、1687 項,晚於 1.0.126): lmd-1238: `npm test` 為 **4857 passing / 211 pending / 0 failing**;eslint 只有既有之 1 項.獨立驗收: `select` 12,000 組、`delAll` 1,200 組與自寫之判定 0 處不符.複製速度: 2 萬列 32 → 36 毫秒;含大型 `Buffer` 者大幅變快(20 列各 1 MB 為 6 毫秒,原 2 列即 313 毫秒).以改動後之 `src` 試跑五個下游(資料管線與四個知識套件)全數通過,失敗 0.逐行改壞 22 項,抓到 21 項,餘 1 項(列內 `id` 為繼承者)補案後亦抓到.本輪無外審.
- 前次驗證(lm1625,2026-12-27,條件以字串限定主鍵者只讀取該些列,晚於 1.0.125): `npm test` 為 **4846 passing / 211 pending / 0 failing**;`unit-find-bypk`、`unit-crossprocess` 於 wsemi 1.9.128 為 114 passing.改前改後對拍: `select` 4,200 組、`delAll` 420 組 0 處不同(不含 README 所載之三項差異).變異與修前紅見帳本 R-PKFIND-01.外審 1 項(相異之兩主鍵編碼為同一鍵時重複回傳)已修並增 1 案;只於 Windows 實測.
- 前次驗證(2026-12-26,`save` 以給了之欄整個取代、`SharedArrayBuffer` 以位元組存入、`Blob` 整批拒絕,晚於 1.0.124): 2026-12-27 改內容比對後 `npm test` 為 **4758 passing / 211 pending / 0 failing**.改前改後比對: 預設 5156 組新舊值中 327 組不同(有給之欄為陣列或物件而缺庫內內容者),17 組只差鍵序,餘 4812 組、`merge: false` 5156 組與 225 段操作序列 0 處不同.變異見 `rulebook_row.md`.
- 前次驗證(2026-12-26,主控,`package.json` 為 1.0.123,`wsemi ^1.9.127`): 全套 **4710 passing / 211 pending / 0 failing**;`unit-backup` 之保留裝置名一案改為安裝之 wsemi 為 1.9.128 以上才執行,較舊者計入 pending.
- 前次驗證(2026-12-26,輸入之列五條規則與 `save` 之合併、二進位值二條規則,晚於 1.0.123): 全套 **4711 passing / 210 pending / 0 failing**(以 wsemi 1.9.128 之編譯複本代換);wsemi 1.9.127 為 4710 passing、1 failing,紅者為 `unit-backup` 之保留裝置名(期望屬 1.9.128,改前 `src` 同樣為紅).改前改後比對: 五條規則 14642 案 0 處不同;二條規則 14846 案中 88 案不同,逐類核對皆為該二條規則所定者.變異見 `rulebook_row.md`;`src` 與改動之測試檔 eslint 0 錯誤.
- 前次驗證(2026-12-26,配合 wsemi 1.9.128,晚於 1.0.123): 以該版之編譯複本代換後執行全部 29 檔,4431 passing、8 failing、210 pending,8 案為 `unit-errmsg` 之 `AggregateError`(R-ERRMSG-01);期望改寫並增 9 案(`unit-errmsg` 8、`unit-backup` 1)後,該 2 檔 316 案全綠,於較舊之 wsemi 為紅.`src` 未改.
- 前次驗證(2026-12-24,ol1534): 全套 4439 passing、210 pending、0 failing(改前 4360 passing、210 pending);併發類 8 檔於另一工作目錄連跑 20 次無失敗;新測試對改前 `src` 34 案轉紅.機械變異 74 項殺 72,存活 2 項為等價(`merge` 之首引數 `{}` 改 `undefined`);自訂變異 23 項全殺.eslint(`src` 與改動之測試檔)0 錯誤,JSDoc 無 ERROR,README 檢核通過.未測: 懸空之符號連結與 POSIX 之懸空連結;本輪無外審.

## 功能現況

| 功能 | 現況 | 規則帳本條目 | 測試檔 |
|---|---|---|---|
| 基本讀寫(select、selectByPk、insert、insertBulk、save、del、delAll)、`useCache`、`autoGenPk` | 已套 | R-WRITE-01、R-WRITE-02 | `unit-basic`、`unit-cache`、`unit-autogenpk`、`unit-insert`、`unit-insertbulk`、`unit-save`、`unit-del`、`unit-delall`、`unit-returnlist`、`unit-writeerror`、`unit-multiinstance` |
| 讀取可見他方提交(跨程序、同程序多實例) | 已套 | R-READ-01 | `unit-crossprocess`、`unit-multiinstance`、`unit-concurrency`、`unit-readerror` |
| `select`、`delAll` 之條件以字串限定 `id` 者(等值、`$eq`、`$in`,含最上層 `$and` 之任一項)只讀取該些主鍵之列;其餘條件與 `useCache` 之 `select` 讀取整表 | 已套(2026-12-27,晚於 1.0.125) | R-PKFIND-01 | `unit-find-bypk`、`unit-crossprocess`(工具 `test/tools/spyReads.mjs`) |
| `select` 讀取整表時分段並讓出主執行緒,結果為同一時點;同一程序至多 4 個同時,超過者排隊;`close()` 等其結束;讀取期間有寫入者不成為快取 | 已套(2026-12-28,晚於 1.0.128) | R-READ-01 規則 3～8 | `unit-segread`、`unit-concurrency`(工具 `test/tools/spyReads.mjs`、`ormWriter.mjs`) |
| 存入之列其鍵與列內 `id` 一對一: 長 64 以上且含 U+0001～U+0004 之主鍵、`toJSON` 不含原 `id` 者於寫入時拒絕 | 已套(2026-12-27,晚於 1.0.126) | R-ROWKEY-01 | `unit-find-bypk` |
| 位元組值不與呼叫端、快取共用記憶體(含打包後之 `dist`) | 已套(2026-12-27,`Buffer` 於 `dist` 之部分晚於 1.0.126) | R-VIEWBYTES-01 規則 3(`rulebook_row.md`) | `unit-bufcopy`、`unit-rowfuncs` |
| `change`、`error` 之每個監聽函數皆被呼叫;同步拋錯與 Promise 被拒者各輸出一次診斷,不影響操作 | 已套(2026-12-28,晚於 1.0.129) | `rulebook_evt.md`: R-EVSEND-01 | `unit-eventsend`(工具 `test/tools/eventSendScenario.mjs`) |
| `insert`、`insertBulk`、`save` 之批次內有不是一列之元素者整批拒絕;陣列只以 `Array.isArray` 判定;內建型別(含 `Blob`、`URL` 等)帶欄位者亦不是一列,不是一列之元素原樣交回 `error` 事件 | 已套(2026-12-28,晚於 1.0.129) | `rulebook_evt.md`: R-ROWSHAPE-01 | `unit-rowshape`、`unit-hasrows` |
| 檢核與寫入皆不執行呼叫端之程式(遮蔽繼承之存取器);他領域之內建值與本領域者結果相同;不能讀取之位元組值(緩衝區已分離,或縮小至容不下該值)整批拒絕 | 已套(2026-12-28,晚於 1.0.129) | `rulebook_evt.md`: R-OWNDATA-01 | `unit-copyrows`、`unit-copybytes`、`unit-hideaccessors`、`unit-wellformed`、`unit-interfere`(工具 `test/tools/randOps.mjs`) |
| `useCache` 之快取於同行程內任何實例寫入該資料表後失效 | 已套(2026-12-28,晚於 1.0.129) | `rulebook_evt.md`: R-FILEKEY-01 | `unit-filekey` |
| 讀取失敗不回報為「查無」 | 已套 | R-READ-02 | `unit-readerror` |
| 主鍵超過 lmdb 鍵長上限之讀取側未命中 | 已套 | R-READ-03 | `unit-writeerror` |
| `close()` 後(含進行中)之操作 reject | 已套 | R-CLOSE-01 | `unit-closed` |
| `delAll` 命中判定(與 `select` 一致)、刪除當下再判條件、全有全無 | 已套 | R-DELALL-01 | `unit-delall`、`unit-multiinstance`、`unit-readerror`、`unit-closed`、`unit-writeerror` |
| `change`/`error` 事件不改變回傳 | 已套 | R-EVENT-01 | `unit-event`、`unit-closed` |
| 條件(`find`)白名單 | 已套 | R-FIND-01 | `unit-find-whitelist` |
| `save(data, { merge: false })` 整筆覆寫;`save` 只比對、存入自有可列舉欄位;`merge`、`autoInsert` 皆只有嚴格 `false` 生效,讀取即拋錯者整批拒絕 | 已套 | R-SAVE-01 | `unit-save-merge`、`unit-pk-own`、`unit-readable` |
| 輸入之列(w-orm 系列一致): 同一物件於一批出現多次者各自補主鍵、值為 `undefined` 之欄視為未給而不存入、`[{}]` 為一列、無數據時仍檢核選項、同批同主鍵以最後一筆為準 | 已套(2026-12-26,晚於 1.0.123) | R-ROWUNIT-01、R-UNDEF-01、R-EMPTYROW-01、R-EMPTYOPT-01、R-SAMEPK-01(`rulebook_row.md`) | `unit-rowinput`、`unit-rowfuncs`、`unit-save-merge` |
| `save` 預設為有給之欄整個取代、未給之欄保留,不往內合併;型別陣列、`DataView`、`ArrayBuffer`、`SharedArrayBuffer` 以位元組存入、讀回為 `Buffer`;`Blob` 整批拒絕 | 已套(2026-12-26;整個取代、`SharedArrayBuffer`、`Blob` 晚於 1.0.124,餘晚於 1.0.123) | R-MERGETYPE-01、R-VIEWBYTES-01(`rulebook_row.md`) | `unit-savetype` |
| 決定儲存位置之設定(`opt`、`opt.url`、`opt.db`、`opt.cl`)給了而無效者建構時拋錯,不改用預設;未給(`undefined`、`null`)者取預設;任一段以點結尾者拒絕 | 已套(2026-12-27,晚於 1.0.127) | R-STOREOPT-01 | `unit-storeopt`、`unit-chkstoreopt`(工具 `test/tools/storeOptCases.mjs`) |
| 字串良構(主鍵、資料、`opt`) | 已套 | R-ORMSTR-01 | `unit-wellformed` |
| 一致性備份 `backup(fpTar, { compact })` | 已套(目標內外判定用 wsemi `fsRealPath`(含目標尚不存在之連結)與 `isPathInside`;指回本機之 UNC 寫法解不開,使用限制;2026-12-17 起移入 `data.mdb`、移除暫存夾經 wsemi `fsRenameFileSafe`、`fsDeleteFolderSafe` 與 `chkFsResult`,失敗為固定詞彙、移入前他處建立之 `data.mdb` 不被覆寫〔wsemi 檢查與改名之間之極小空窗除外,見 R-BACKUP-01 已知限制 ⑥〕) | R-BACKUP-01、R-PATHIN-01 | `unit-backup` 68 案(子程序工具 `test/tools/*`;2026-12-17 lm1207b: 內外判定改單次 `isPathInside(…, { includeSelf: true })`,增 5 案: 目標帶 `\\?\` 前綴之同一路徑/子項/上層〔Windows 專屬,注入實體路徑解開失敗〕、`fpTar` 空字串或含 NUL 於判定前被擋、儲存位址含 NUL 建構即拋) |
| 錯誤訊息一律為字串、取訊息永不拋錯: `getErrMsg` 薄包裝 wsemi `getErrorMessage`(無原型物件、`message` 非字串或存取器拋錯、已撤銷之 Proxy 等外來拋出值,`'error'` 事件恰一次、原錯誤保留〔已撤銷之 Proxy 於整批性讀取站點為 `diag.err` 交出之遮罩後 `Error`,訊息 `***`〕;取不到任何訊息者〔`new Error('')`、`null`、`undefined`、空字串、`{ message: '' }`、自身與 `errors` 各項皆無訊息之 `AggregateError` 等〕一律為 `unknown error`〔lm1207b 起,不再沿用 `String(err)`〕且不經 `diag.mask`;外層訊息為空(或無 `message`)而帶 `cause` 者,`Error` 與非 `Error` 物件皆取 `cause` 之訊息) | 已套(2026-12-17,lm1207;同日 lm1207b 改一律 `unknown error` 並使該詞彙不經遮罩) | R-ERRMSG-01(規則 1、2、5、6) | `unit-errmsg`(244 案 = 逐站點逐拋出值 26 × 8 = 208 + 固定詞彙不經遮罩之原始碼變體組 36;`unit-readable` 之 `isestr` 計數 7 改 6) |
| 主鍵之「未帶」(`undefined`、`null`、`''`)與「給了而非字串」: 未帶依 `autoGenPk` 補值或整批 reject,給了而非字串一律 `invalid id: not a string at [data[k].id]`(不補值、不隨 `autoGenPk` 改變;insert/insertBulk 整批、save/del 逐筆、selectByPk 回 null) | 已套(2026-11-20,第 557 項) | R-PKGIVEN-01 | `unit-pkgiven`(工具 `test/tools/hostile.mjs`) |
| 主鍵只認自有可列舉之資料屬性: 列之 `id` 為繼承(原型鏈上,不論值為字串、數字或物件)或自有不可列舉者視為「未帶」——`autoGenPk` 真補新主鍵(以 `defineProperty` 設為自有可列舉資料屬性,原型唯讀或僅 getter 時賦值會拋 `TypeError`)、假依既有「未帶」整批 reject;`del` 視為未給(`ok:0`,`invalid id: not a string`,不刪同值既有列);`insert` 系不因繼承值跳過/撞鍵/寫入缺 id 欄之列,`save` 不覆寫同值列;取值先於查描述子,有效輸入之讀取次數同修前(繼承存取器 id 於 insert 類入口由修前之 5~6 次降為 1 次);`selectByPk` 收純量不適用 | 已套(2026-11-20,第 569 項;承 osv557 報告〈二〉、olw569 報告〈結論〉6) | R-PKOWN-01(補充 R-PKGIVEN-01) | `unit-pk-own`(167 案;修前 1.0.77 紅 116/綠 51);`unit-pkgiven` 18 案改釘 |
| 讀取即拋錯之輸入(已撤銷之 Proxy、`Symbol.toStringTag` 拋錯、`ownKeys` 拋錯、`[0]` 存取器拋錯之陣列)依原失敗通道以固定詞彙 `invalid <名稱>: must be a readable value` 拒絕: 建構 opt 與成員、insert/insertBulk/save/del 之 data、option 與成員(returnList、compact)、selectByPk 之 pk;改用 wsemi `chkReadable`,探針只置於判斷函數回 false 之後 | 已套(2026-11-20,第 557 項;同日第二輪全族對齊 A1~A6: 存取器拋錯與複製階段之巢狀不可讀值同為固定詞彙,入口階段拒絕之 error 事件 `data` 為 `null`;同日第三輪: 複製處之 catch 不分辨原因,過深之巢狀亦同) | R-READABLE-01(規則 6、7、9、10) | `unit-readable`(含站點盤點四案與 `family alignment` 區段 143 案;`unit-diagsite` 之計數同步) |
| **診斷輸出與對外錯誤值之遮罩: 用 wsemi 共用模組(`getDiag`、`getDiagSecrets`),預設不含個資、`opt.logDetail`、`opt.funLog`、診斷輸出遮儲存路徑與憑證、對外錯誤值只遮憑證** | **已套(本輪自自寫版本遷移)** | **R-DIAG-01(依 dspec 與 wsemi R-DIAG-01)** | `unit-diaglog`、`unit-diagerr`、`unit-urlerr`、`unit-diagsite`、`unit-diaglog-run`(工具 `test/tools/diagScenario.mjs`、`genDiagGolden.mjs`、`diagGolden.json`、`diagStream.mjs`) |

## 診斷輸出(R-DIAG-01)現況

- 無自寫之診斷或遮罩模組(`src/getDiag.mjs` 已刪);`src/WOrmLmdb.mjs` 建構段宣告 `getDiag(opt, { secrets: getDiagSecrets({ paths }), patterns: ['fsPathTail', 'receivedTail'], codes: ['lmdb'], safeKeys: ['mode'] })`.
- 語料 wire 案處置(`unit-diaglog` 之 `WIRE`,對 wsemi 1.9.116 語料 24 案全數登錄(R28 於 2026-12-16 登錄)): 經真實站點重跑 detail 9(T01、T07、K01、K09、V02、E01、E07、P01、S07)、brief 1(C01)、reject 2(R01、T07);自身等價案 4(R07、R11、O01、O15);不適用 9(R02、R04、R12、A01、A07、A11、C14、U22、R28,理由見該表註解).不適用之依據: `src/WOrmLmdb.mjs` 只引入 `getDiag` 與 `getDiagSecrets`(兩者皆不引入 `genDiagFunLog`)、宣告 `paths`/`codes:['lmdb']`/`safeKeys:['mode']`,無 `conns`、`types`.R28(持有共用之連線資源之錯誤值)之依據: 下層 lmdb 為內嵌式、無網路連線,錯誤為一般 `Error`(寫入失敗另附 `commitError` 之 Promise),不持有 agent、socket、http2 之 Session、undici 分派器.
- 診斷輸出站點 2 個(change、error 訂閱函數拋錯),`console.log`(stdout),預設 `label + { mode, errType[, errCode] }`;`logDetail: true` 為 `console.log(label, 遮罩拷貝)`;`funLog(label, safe, detail)` 取代 console.
- 對外錯誤值(reject、建構時 throw、`'error'` 事件訊息、`save`/`del` 逐筆 `err`)之外來值經 `diag.err`/`diag.mask`(全部 catch 站點見帳本站點全集表,共 15 站,由 `unit-diagsite` 以原始碼掃描鎖定);本套件自身以固定詞彙組成之錯誤(`mkErr` 登記)原樣交出.只遮憑證,不遮儲存路徑(dspec Q3).
- 回傳契約以修改前 HEAD(dfa8bb7)產生之固定預期值 `test/tools/diagGolden.json` 對照,不變.
- lmdb 驅動自身之輸出(JS 層 `console.error/warn`、原生層直寫 stderr,含 `compression.cpp:86-89` 於解壓失敗時傾印紀錄位元組)不攔,已於 README 與帳本寫明部署面之注意,依專案原則 15 不向上游通報.

## 已知缺口與待辦

- 已解(2026-12-17,lm1207b,主控裁示,承 lm1207 之 LM15 待裁示): 路徑內外判定改為單一呼叫 `isPathInside(來源, 目標, { includeSelf: true })`(取代 `path.relative(a, b) === '' || isPathInside(a, b)`);posix 之有效路徑無差異,win32 之差異只在「與資料表資料夾為同一路徑而一側帶 `\\?\` 前綴」(舊式判外、新式判內,只會多拒絕、不多放行;子項、`..foo`、同層、上層兩式皆同,實測 13 組代表對);空字串與含 NUL 之 `fpTar` 於入口即被擋、儲存位址含 NUL 者建構即拋、url/db/cl 為空字串者取預設值,皆不觸及判定,有測試釘住(R-PATHIN-01 規則 1、LM15 段).
- 已解(2026-12-17,lm1207b,主控裁示,承 lm1207 之訊息對齊待裁示): 取不到任何訊息之拋出值(`new Error('')`、`null`、`undefined`、空字串、`{ message: '' }`、自身與 `errors` 各項皆無訊息之 `AggregateError` 等)訊息一律為 `unknown error`(與同系列 mongodb 一致,無舊版相容;`getErrMsg` 之 `String(err)` 後備已移除);該固定詞彙於 `outMsg` 不經 `diag.mask`(R-ERRMSG-01 規則 6、已知限制 ③ 已解);本套件無可宣告之憑證,故以測試用之原始碼變體宣告密碼驗證.w-orm-level、w-orm-lowdb、w-orm-postgresql 之對齊由主控另輪處理,本輪不動.
- 觀察(2026-12-17,lm1207b,R-ERRMSG-01 已知限制 ①): 取不到任何訊息者之訊息為固定詞彙 `unknown error`,不含原拋出值之任何內容,亦不再顯示原型別名稱(`Error`、`null`、`undefined`).
- 已解(2026-11-30,第 737 項收尾輪 lm737b,主控裁定): ① 8.3 短名寫法之內外判定改用 `fs.realpathSync.native`(併同 `subst`、磁碟區路徑之連接點、`\\?\` 前綴);② UNC 目標之失敗清理已改正(併同 `\\?\` 前綴目標,原可能刪掉原有空資料夾);指回本機之 UNC 寫法仍判不出,列使用限制(主控裁定不做 dev/ino 上溯,見 R-PATHIN-01 已知限制 ①).
- 診斷輸出: 見 R-DIAG-01〈已知限制〉(驅動日誌不攔、對外值不遮儲存路徑〔Q3〕、`url` 之 `scheme://帳密@` 形式經路徑正規化後不再是網址形式而不被遮、預設 `_db` 現於診斷輸出被遮、POSIX 未實機驗證、測試接縫依賴 `msgpackr` 之 `Unpackr.prototype.decode` 與 `addExtension`).
- 已解(2026-11-20,第 557 項全族對齊輪,主控裁定): 資料複製階段之巢狀不可讀值與 `opt`/`option` 成員之存取器拋錯,已統一為固定詞彙(R-READABLE-01 規則 6、7);`selectByPk` 不可讀 pk 為 reject(A5).
- 已解(2026-11-20,第 557 項第三輪 oro557c3,主控裁示): ① 過深之巢狀(引擎堆疊溢位 `RangeError`)轉 `invalid data: must be a readable value`(複製處之 catch 不分辨原因,`isDeepErr` 已移除);② 已關閉之實例收到不可讀之資料容器時 error 事件之 `data` 傳 `null`(可讀者維持輸入)、原型上 `id` 存取器之加固: 維持(全族口徑/接受).
- 使用限制(R-PKOWN-01 已知限制 ③,2026-12-24 定,不改程式): 自有可列舉之 `id` 遮蔽唯讀或僅有 getter 之原型 `id` 者,整批拒為 `invalid data: must be a readable value`;原型之 `id` 有 setter 者,自有值遺失而視為未帶.一般物件與 JSON 來源之資料不會發生,README 載明請傳一般物件.
- 限制(R-PKFIND-01 已知限制 ①②): 鍵與列內 `id` 不同之列、長 64 以上且含 U+0001～U+0004 之主鍵,新寫入者已拒絕(R-ROWKEY-01);1.0.126 以前存入或他方直接寫入者仍在時,前者不能以列內之 `id` 查得,後者為條件未限定 `id` 之 `delAll` 刪不到(`delAll({ id })` 可刪).
- 限制(R-READ-01 已知限制): `delAll` 之條件未限定 `id` 者仍一次讀完整表而佔用主執行緒(R-DELALL-01 規則 1);`useCache` 為 true 者,`select` 交出前之複製不分段.
- 使用限制(R-DELALL-01 已知限制 ①~③): `delAll` 呼叫後他人才新增或才改為符合條件之列不保證刪除;多個程序同時寫入者不保證;他方寫入而值為 `undefined` 之列於有條件時不刪.
- 已解(2026-12-27,第 69 項,比較器): `save` 改以存入後讀回之內容比對(`isDeepStrictEqual`),`Map` 之鍵值互換與內層陣列之次序計為變更,自有鍵 `__wrapped__` 不再拋錯(R-SAMESTORED-01).
- 已解(2026-12-28,第 104 項): 繼承之存取器一律不讀取,檢核所見即寫入之值(R-OWNDATA-01).
- 維持(主控 2026-12-31;R-READABLE-01 已知限制 ③⑥⑧): 已關閉之實例之巢狀不可讀值不探,於入口即以已關閉拒絕.
- 其餘功能之已知限制見各條目(R-READ-02: 非關閉之環境層錯誤於 save/del 降為逐筆 `ok:0`;R-BACKUP-01 已知限制 ①–⑥;R-ORMSTR-01 已知限制 ①–⑤).
- 已解(2026-11-18,第 387 項): `unit-backup` 同程序案原以寫入端總批數門檻 `nBatch > 10` 判定,成因為門檻比的是寫入提交速度與約 10ms 備份長短之相對快慢(正確實作閒置時僅得 11,裕度 1 批),非產品阻擋寫入;已改事件同步之見證判準(R-BACKUP-01 規則 9、已知限制 ⑦).
- 已解(2026-11-18,主控裁示,R-BACKUP-01 已知限制 ⑧): 無間歇之持續寫入下備份大型資料庫偶有停住逾百秒(lmdb-js 層,裸 `db.backup` 同樣重現);採註明使用限制——已於 README 備份說明與 `src/WOrmLmdb.mjs` `backup` 之 JSDoc 註明,**不加逾時/停滯選項**(見 `sgud/feedback/feedback.md`).另跨程序案與 `test/tools/batchWriter.mjs` 之「約 80MB」註解已更正為實測值(`compression: true` 下約 6MB,未改填充行為).
- 接受現況(主控 2026-12-31;②～④ 為當時之說明,已無待辦): ① `url` 為資料夾,沒有帳密欄位,故 `url` 內之網址帳密形式(`http://user:pw@host/x`)於建構錯誤不遮(路徑正規化成 `http:\user:pw@host\x`);② 下游影響: 依賴本套件(`^1.0.45`)之 w-web-task、w-web-sso、w-web-perm、w-web-api、w-knowledge-extract、w-data-pipeline,經 Grep(各 `server`/`src` 之 `.mjs`)未見直接傳入本套件之 `logDetail`/`funLog` 或讀 `errCode`(其診斷經 w-serv-orm 之 funLog);建構錯誤 `err.path` 由 `'***'` 改為完整路徑、對外錯誤值不再遮路徑,為可見行為變化;③ `package-lock.json` 為 `npm i` 副作用(`resolved` 欄移除、頂層 version 跟到 1.0.46),是否採用由主控決定;④ quiet-run 回報 `web-tests` 槽有殘留鎖(owner=w-serv-webdata,pid 已不存在),未處理.
