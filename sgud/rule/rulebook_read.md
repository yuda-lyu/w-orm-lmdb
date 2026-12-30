# 規則帳本:讀取

本檔為 `rulebook.md` 之分冊(2026-12-30 起,只搬移),總說明與索引見該檔.內文之「本檔」「上節」「下表」等為拆分前之說法,所引之條號與節依索引找到所在之檔.

## R-READ-01 寫交易外之讀取須見呼叫前已由他方提交之資料

- 狀態: 已套(2026-10-12).
- 單一擁有者: `prepareRead`、`openScan`／`stepScan`／`endScan`(整表讀取之開始、一段、歸還;由 `readAll` 與 `readTable`／`readRest` 使用)、`readByPks`(2026-12-27 起,R-PKFIND-01)、`getValue`;分段讀取之名額與讓出為 `src/segGate.mjs`.各操作不得於寫交易外自行呼叫 lmdb 讀取 API.
- 規則:
  1. 寫交易外之讀取,讀取前經 `prepareRead` 呼叫 `client.resetReadTxn()`,且檢查與讀取之間不可 await.
  2. 他方 = 本實例以外之寫入者: 其他程序,以及同一程序之其他實例(同路徑另一次 open).lmdb-js 之讀交易屬於每次 `open()` 所得之實例(`node_modules/lmdb/open.js:191`、`:235`、`:534`),寫入只重設寫入者自身之讀交易(`write.js:579-582`).
  3. 整表讀取一律經 `openScan`／`stepScan`／`endScan`,須同步迭代;**持有明確之讀交易(`client.useReadTransaction()`)時,才可於各段之間讓出,且同時進行之分段讀取有上限**(2026-12-28 改,原為一律同步讀完).不可 for await,亦不可不持有讀交易而讓出: 併發之 select 交錯持有讀交易,重設時另開讀交易而耗盡 reader slot,且各段會讀到不同時點之資料.
  4. 分段(`readTable`,只供 select): 第一段於呼叫當下同步讀取,讀完整表者(未滿 200 列而於 4 毫秒內讀到尾端)即回傳而不讓出,微任務次數不變;恰讀滿一段者不另探有無下一列,仍讓出一次;未讀完者每讀一段以 `setImmediate` 讓出.一段為 200 列(`nSegRow`)或自第一列讀得後 4 毫秒(`msSeg`),擇先到者.判定與讀取同段進行,只收命中之列.`delAll` 不分段,見 R-DELALL-01.
  5. 名額(`segGate.mjs`): 同一程序各實例合計至多 4(`nMax`),各占一個 reader slot.無名額者先歸還第一段之讀交易再排隊,依先後;輪到時重設並另取讀交易,自第一列重新讀取.**讀取時點**: 未排隊者為呼叫當下,排隊者為輪到其讀取時,皆見得到呼叫前已提交之資料(規則 1).
  6. 讀交易、cursor 與名額一律於 finally 歸還,歸還之錯誤不得掩蓋原結果或原錯誤.`next()` 拋錯(數據無法解碼)時 for-of 不呼叫 `return()`,讀交易被孤立占用 reader slot 直到 GC.
  7. 分段讀取(含排隊中)登記於 `pmHolds`,`close()` 等其結束才關閉環境,同備份(R-BACKUP-01 規則 7);`readRest` 內不得以 `isClosed()` 拒絕已呼叫者.
  8. `useCache`: 分段讀取期間本實例有寫入者(`nDrop` 已變),所得不得成為快取;快取之重設一律經 `dropCache`.**2026-12-28 起以行程層之版次判定,不論由哪個實例寫入(R-FILEKEY-01).**
  9. 寫交易內之讀取(insert 之 ifNoExists、insertBulk 之 childTransaction、save 之 transaction、delAll 之 childTransaction)不重設.
- 依據: `read.js:1056-1058`(延至 timers 階段重設)、`README.md:409-411`(lmdb-js 文件)、`env.cpp:233`(重設後必 renew)、`txn.cpp:56-64`(使用中且有新提交即另開)、`env.cpp:297` 與 `lmdb.h:968-975`(reader slot 預設 126、跨程序共用);ECMA-262 for-of 於 next() 拋錯時不呼叫 return().
- 盤點指令: Grep `src/` 搜 `client\.(get|getRange|getMany|getAsync|getEntry|getValues|getKeys|getCount|doesExist)\(`,逐一判定是否位於交易回調內或經 prepareRead.另搜 `openScan\(|useReadTransaction\(|takeSeg\(|waitSeg\(|giveSeg\(|nextTurn\(`,預期 `openScan(` 3(`readAll`、`readTable`、`readRest` 各 1)、`useReadTransaction(` 2(`readTable`、`readRest`)、`takeSeg(` 1、`waitSeg(` 1、`giveSeg(` 1(`readRest` 之 finally)、`nextTurn(` 2;搜 `_cache = `,預期 3 處(宣告、`dropCache`、`getData`);搜 `dropCache\(\)`,預期 6 處,皆在寫入函數.
- 站點全集與判準(2026-10-12 盤點;2026-12-28 依盤點指令重取,共 7 處):
  - `openScan` 之 `client.getRange()`(`:262`;呼叫處 `readAll` `:305`、`readTable` `:332`、`readRest` `:366`): 已套(規則 1、3～8).
  - `readByPks` 之 `client.get()`(`:406`;呼叫處 `getData` `:459`、delAll `:1859`): 已套(規則 1;全部主鍵於同一次同步執行內取完,R-PKFIND-01 規則 4).
  - `getValue` 之 `client.get()`(`:887`;呼叫處 selectByPk、save、del 各 1): 已套.
  - insertBulk 交易內 `client.doesExist`(`:1248`)、save 交易內 `client.get`、delAll 交易內 `client.doesExist`(`:1886`)與 `client.get`: 刻意不套(寫交易內).
- 軸: 操作 × 他方先行異動(新增/更新/刪除/改入改出條件)× 他方種類(他程序/同程序他實例)× 併發 × 數據可否解碼 × useCache.
- 已知限制: 分段讀取期間持有讀交易,其間他人改寫所空出之頁要到讀取結束後才能重用(LMDB 之既有性質,另未量測);`useCache` 為 true 者,交出前之複製不分段,仍佔用主執行緒;名額以模組計,同一程序載入兩份本套件(如不同版本)者各自計算;select 於 useCache 快取命中時回傳快取(只反映本實例之寫入);原列「del、delAll 之先讀後寫非原子,多程序同時寫入時可能多報或誤刪」者,實則於單一程序內併發時亦發生(2026-12-24 實測: 併發 save 改為不符條件之列 20/20 被刪、兩個 del 刪同一筆 30/30 皆回報已刪),已於 2026-12-24 修正(R-DELALL-01 規則 3~5、R-WRITE-01 規則 6),多程序同時寫入仍不保證(README 已排除);讀前重設使 lmdb-js 每次讀取排一個計時器(實測不劣於修正前).
- 測試: `test/unit-crossprocess.test.mjs`(32 格×2,子程序提交後寫標記檔、父程序同步等待,1～27 修正前確定紅;28～32 為 2026-12-27 增之以主鍵限定條件者)、`test/unit-multiinstance.test.mjs`(同程序裸 lmdb putSync 確定性 5 格×2、兩實例 save×20、useCache 之 delAll)、`test/unit-concurrency.test.mjs`(併發 1000+1000,slot ≤2,突發期間他程序提交 ≥100,結果正確;定位為防「只加重設而未限制讀交易之數」之守門;2026-12-28 起該表須分段,slot 上限改為 6 = 分段 4 + 其餘 2)、`test/unit-readerror.test.mjs` 之 readerror reader slot(壞數據＋他程序持續提交＋select×150,無 READERS_FULL、slot ≤2)、`test/unit-segread.test.mjs`(規則 3～8: 段界、讓出、三種寫入者 × 六種操作之同一時點、名額、排隊、關閉、無法解碼、`useCache`;工具 `test/tools/spyReads.mjs` 之 `onRow`、`test/tools/ormWriter.mjs`).
- 變更紀錄:
  - 2026-10-12: 讀前重設、同步迭代、finally 歸還 cursor、移除 waitOpen.修正前實測: 跨程序 14/25 格 77~96%、同程序兩實例 save 遺失 64~97%、壞數據反覆 select 約 126 次後全環境 MDB_READERS_FULL.
  - 2026-12-28(排程第 1685 項,晚於 1.0.128): select 之整表讀取分段並讓出(規則 3～8).lmdb-js 3.5.12 之明確讀交易實測: 跨 `setImmediate` 仍為同一時點(其間本實例、同程序他實例寫入,`resetReadTxn` 亦然);不持有者讀到混合時點;歸還後 slot 為 0;占滿 126 者 `MDB_READERS_FULL`,歸還後可再占滿;行程遭強制結束所留之 slot 由 `readerCheck` 回收.量測見 README.

## R-READ-02 讀取失敗不得回報為「查無」

- 狀態: 已套(2026-10-12).
- 單一擁有者: `getValue`(`:318`,不攔錯).
- 規則:
  1. `getValue` 不攔下 `client.get` 與 `prepareRead` 之錯誤;selectByPk 由其 catch 轉 reject(規格第 261 行),del 由逐筆 catch 轉 `{n:1,nDeleted:0,ok:0,err}`(規格第 388 行).
  2. save 之快速路徑例外: 讀取失敗而實例未關閉時放棄快速路徑、續走寫交易(`:778-781`),結果由交易內之讀取決定;快速路徑為選擇性優化,不得使可由寫交易完成之儲存失敗.
  3. lmdb-js 查無時回 undefined 不拋錯(`read.js:94-96`),故會拋出者皆為真錯誤.
- 盤點指令: Grep `src/` 搜 `getValue\(|catch \(err\)`.
- 站點全集與判準: selectByPk(`:429`)、del(`:1015`): 已套;save 快速路徑(`:773`): 刻意例外(規則 2).
- 已知限制: 非關閉之環境層錯誤(MDB_READERS_FULL、環境失效、提交失敗)於 save、del 仍降為逐筆 ok:0,未依 T4 升為整批(待討論,已知觸發源已根除);無法解碼之數據無法以 del 刪除,且使整表 select、delAll 失敗.
- 測試: `test/unit-readerror.test.mjs` 1~10.
- 變更紀錄: 2026-10-12 移除吞錯;修正前無法解碼之數據或 MDB_READERS_FULL 使 selectByPk 回 null、del 回 `{n:0,nDeleted:0,ok:1}`.

## R-READ-03 主鍵超過 lmdb 鍵長上限者,讀取側一律視為未命中

- 狀態: 已套(2026-10-14,主控裁示 D5).
- 單一擁有者: `keyFits`(`:284`,與 R-WRITE-02 共用);站點 `getValue`(`:318`,判定於 `:323`;服務 selectByPk、save 快速路徑、del)與 save 交易內之讀取(`:806`).
- 規則:
  1. 鍵經 lmdb 之鍵編碼後超過 `maxKeySize`(1978)者必不存在,讀取側一律視為未命中: selectByPk 回 null;del 該筆回 `{n:0,nDeleted:0,ok:1}`;save 視為不存在——autoInsert 為 false 回 `{n:0,nInserted:0,nModified:0,ok:1}`,為 true 則其寫入失敗而該筆 ok:0,err 為 lmdb 之 `Key size is larger than the maximum key size (1978)`.
  2. 不呼叫 lmdb 之讀取 API: 其以 4096 位元組之固定緩衝寫鍵(`node_modules/lmdb/open.js:583-594`),4092 位元組以內回 undefined、4093 起拋 `String does not fit in target buffer`(2026-10-14 實測),直接呼叫則同為不存在之鍵依長度而回未命中或錯誤.
  3. 判定位於 `prepareRead` 之後: 已關閉之判斷須先於鍵長判斷,否則已關閉之實例對超長鍵回未命中而與查無同形(R-CLOSE-01).
  4. 不屬規格之「主鍵值無效(未給、型別不符)」: 鍵型別正確,僅超過本後端之上限;規格共通條文不改(他後端上限不同),只載於規格之 w-orm-lmdb 段.
- 盤點指令: Grep `src/WOrmLmdb.mjs` 搜 `client\.(get|doesExist|getRange)\(|getValue\(|keyFits\(`,逐一判定是否經 keyFits.
- 站點全集與判準: `getValue` 已套;`readByPks` 已套(2026-12-27,超長鍵不讀取而視為無該列);save 交易內之 `client.get` 已套;insertBulk 交易內之 `client.doesExist` 刻意不套(其前 procWritable 已整批擋下超長鍵);`openScan` 之 `getRange` 不適用(無鍵).
- 已知限制(主控裁示 D9): 值非物件之紀錄(他方寫入,或修正前經陣列等元素寫入)於 insert、insertBulk 以鍵層判定為存在,於 save、del、selectByPk 以 `iseobj(值)` 判定為不存在(規格要求命中認定一致);本次不統一.
- 測試: `test/unit-writeerror.test.mjs` 之鍵超長讀取案(1979、4092、4093、70000 位元組 × selectByPk、del、save 兩種 autoInsert).
- 變更紀錄: 2026-10-14;修正前 1979–4092 位元組 del 回未命中、selectByPk 回 null,4093 位元組起 del 回 `{n:1,nDeleted:0,ok:0,err}`、selectByPk reject,save 之 err 依長度而異.
