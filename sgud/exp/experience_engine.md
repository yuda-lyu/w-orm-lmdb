# 累積經驗:lmdb-js 之行為、審查與測試方法(2026-10-12～10-14)

本檔為 `experience.md` 之分冊(2026-12-30 起,只搬移),總說明與索引見該檔.內文之「本檔」「上節」「下表」等為拆分前之說法,所引之條號與節依索引找到所在之檔.

## 審外部建議(建議*.md)之流程: 提案方之實測通過不代表修法無副作用(2026-10-12)

- 流程: 逐條核對引用之 `file:line`(含相依套件原始碼與原生 C++)→ 先查本套件 README 之合約條款再判是否屬合約內 → 獨立重現(不沿用提案方腳本,另寫一份)→ 把提案方之情境擴成「操作 × 先行異動」全表並加不應受影響之對照組 → 對修法做副作用壓測(併發、多行程)→ 以實測檢驗錯誤處理之主張 → 於副本跑既有全套測試 → 量成本.
- 教訓: w-web-sso 之兩行修法(讀前 `resetReadTxn`)通過提案方 4 格實測與既有 114 案,但同一資料庫併發 2000 個 select 且他行程持續寫入時 1634/8000 次 `MDB_READERS_FULL`;其「重設之錯誤勿放入既有 try」一點於 closing 空窗實測無效(失敗的是其後之 `client.get`).兩者皆只有壓測與錯誤路徑實測才看得到.
- 判是否屬合約內時,README:42 承諾「多行程讀取安全」與「以鎖或佇列序列化寫入即可多行程」,此類條款決定真痛與否,先讀再分類.
- 讀碼推論須實測後才寫入帳本: 曾推論「鍵超過 maxKeySize 時 `client.get` 拋錯」,實測為回 `undefined`.

## 修正方案之獨立審查: 三位審查者找出撰寫者漏掉之六類(2026-10-12)

- 2 個 Opus 5.5 max 與 1 個 GPT-6.1 Sol max 獨立審 `tmp/review/修正方案.md`,共 78 條發現,高度重疊而互相印證;撰寫者之表漏了: 同程序他實例之舊快照、迭代錯誤路徑之 cursor 洩漏、delAll 經快取、delAll 之原型鍵誤刪、change 訂閱者改寫 res、整批 reject 時逐筆事件已發(牴觸 T10.1/T10.2).另有一格把推論填進「原版實測」欄.
- 漏的原因皆屬軸取自提案用詞而非系統: 軸要由原始碼推導(快照屬於誰 → 每次 open)、要列錯誤路徑之清理、要比對規格內兄弟套件之段落、要展開主鍵值域、要列事件訂閱者之行為(不只有無監聽).下次建表時對照這五點自問.
- 審查派工細節: 兩邊之限制句分開寫(Codex 讀檔即執行 shell,只寫「不得修改」並指定 `rg -n '^' -- <檔>`);提示詞要求先挑戰輸入空間表、最後才審方案;報告第一行原文引用含中文之 `src/WOrmLmdb.mjs:48` 作讀檔與編碼核對;禁止在 repo 根目錄跑 npm test(多位審查者同時建立 `./_db_*` 會互相干擾).三份皆 32~43 分鐘完成,sol 未用盡額度.

## 驗證測試之鑑別力: 以變體證明測試抓得到(2026-10-12)

- 把新測試套到「原版」「只加重設」「最終版拿掉某一處修正」等變體(副本於 `tmp/impl-<名>/`,以 `tmp/worm-stale/run-suite.mjs` 指定 cwd 跑 mocha),確認目標斷言恰好失敗;本次「拿掉 finally」恰 3 條紅、原版 37 條紅.
- before 鉤子內 await 一個可能 reject 之呼叫,失敗時整組以鉤子失敗呈現而各斷言不執行,應 `.catch()` 記錄結果再由斷言判讀.

## lmdb-js 讀交易之快照時點(2026-10-12)

- 讀交易屬於每次 `open()` 所得之實例(`open.js:191` 每次 `new Env()`、`:235` 每次定義 `LMDBStore`、`:534` 每次 `addReadMethods`),同一程序對同一路徑 open 兩次者共用原生 env 但不共用讀交易;寫入只重設寫入者自身之讀交易,故同程序之其他實例與他程序同樣看不到剛提交之資料.
- 寫交易外之讀取共用一個讀交易: 第一次讀取 renew 並排 `setTimeout(resetReadTxn, 0)`(`node_modules/lmdb/read.js:1056-1058`),到下一個 timers 階段(至少 1 ms 後)才重設;同一次事件迴圈內、以及計時器觸發前之 I/O 回呼內之讀取,皆沿用同一快照.
- 本行程之寫入於 commit 時重設(`write.js:579-582`),故單行程看不到此問題;他行程之 commit 不觸發重設.事件迴圈越忙(一輪處理越多 I/O 回呼),舊快照存活越久,不只 1 ms.
- `client.resetReadTxn()` 只在 `readTxnRenewed` 有值時作用,否則只遞增 renewId;重設後下一次原生讀取必 `mdb_txn_renew`(`src/env.cpp:233`).
- 重設時讀交易若被進行中之 cursor 持有(refCount>0),舊交易被孤立,下次讀取 `new Txn(env, flags, 舊交易)`;原生端比對舊交易之 txnid 與 `me_last_txnid`,相同則沿用,不同才開新交易(`src/txn.cpp:56-64`).故「每次讀前重設」只有在「cursor 跨讓出點」且「其間有新提交」時才多開交易.
- `getRange` 回傳之 `ExtendedIterable` 有 `Symbol.asyncIterator`(`@harperfast/extended-iterable/index.js:138`),但 lmdb 之 iterate 為同步;`for await` 每筆讓出一次 microtask,併發之 select 因此交錯持有 cursor.改用同步 `for...of` 後 cursor 不跨讓出點,且 select 快約 15%.
- `get` 為同步(`read.js:332-358`),`await client.get()` 只多一個 microtask,不持有交易.
- 迭代器之 `next()` 本身拋錯(如數據無法解碼,解碼於 `read.js:774-780`)時,for-of 與 for await 依語言規定皆不呼叫 `return()`,`finishCursor` 不執行而讀交易之 refCount 不歸還;下次重設即孤立之,占 reader slot 直到 GC.須顯式取 iterator 並於 finally 呼叫 `return()`(已完結者為空操作).
- `childTransaction`(非寫交易中)走 `transactionAsync`,回調延到寫入執行緒開始批次時才執行(`write.js:939-970`);`ifNoExists` 之回調則於呼叫時同步執行(`write.js:821-824`).故 close() 緊接在呼叫之後時,insertBulk 之 put 遇 `_endWrites` 換上之樁而拋 `Database is closed`,insert 則已送出而完成.
- `_endWrites`(`write.js:1059-1084`)依 `lastWritePromise` 等待,該值於首次寫入後不清除,故曾寫入之實例 close() 必非同步、必經 closing;關閉中之 put、remove、ifNoExists、transaction、childTransaction 皆同步拋 `Database is closed`.
- `status` 僅 `'open'`、`'closing'`、`'closed'` 三值;`isOperational()` 不在 `index.d.ts`,判定用 `status !== 'open'`.

## 確定性重現跨程序舊快照: 子程序提交後寫標記檔,父程序同步等待(2026-10-12)

- 以 IPC 回覆觸發之重現為機率性: 父程序等待回覆時事件迴圈可能先跑 timers 而重設讀交易(本機各格 48~96%,mocha 平行時更低).改為子程序於寫入提交後 `fs.writeFileSync(marker)`,父程序送出指令後以 `while (!fs.existsSync(marker))` 同步等待(不讓出事件迴圈,設 10 秒上限並拋錯),先行讀取與其後之操作即落於同一 macrotask,修正前 100% 讀到舊快照、修正後 0;Windows 上 IPC 於父程序同步等待期間仍會送出(最長等待 5~10 ms).
- 同程序他實例之確定性重現: 另以裸 lmdb 對同路徑 open,於先行讀取與操作之間 `putSync`(同步提交).

## 判斷成員勿用 `in`(含 wsemi haskey)(2026-10-12)

- wsemi `haskey` 為 `key in obj`,走原型鏈: `haskey({}, 'constructor')`、`'toString'`、`'__proto__'` 皆為 true.以主鍵等使用者資料作鍵判斷成員時一律用 `Set`/`Map`.delAll 部分命中曾因此誤刪,且回傳計數取自查詢結果而遮蔽之.

## eslint `no-unmodified-loop-condition` 與非同步改寫之旗標(2026-10-12)

- `while (flag) { await ... }` 而 flag 由他處之訊息處理函數改寫,規則判為迴圈內未改寫;改為 `for (;;) { if (!flag) break ... }`,不關閉規則.

## 跨行程舊快照之重現法(2026-10-12)

- 受測行程 A 用 WOrmLmdb;寫入行程 B 用**裸 lmdb**(`open` 參數同 `src/WOrmLmdb.mjs:93-97`,只 `put`/`remove`),B 無讀取路徑,自身之舊快照不會干擾判讀(若 B 也用 WOrmLmdb,其 save 快速路徑與 del 之存在判斷同樣會讀到舊值).
- A 以 `selectByPk('seed')`(便宜)先讀一次令讀交易處於已 renew 狀態,再以 IPC 請 B 寫入,於回覆之回呼內立即操作;判讀終值前先讓出 2 ms 計時器再讀.對照組: A 操作前先讓出 1 ms,應全為 0.
- 異常率: 本次(一律以 `selectByPk` 先讀)77~96%;提案方(select 等情境以 `select()` 先讀)65~82%,其 save 情境以 `selectByPk` 先讀反而 48~59%.差異成因未驗證(推測與機器負載、各情境之先行寫入有關),重現與否以「修改前大於 0、對照組與修改後為 0」判讀,不比較絕對比率.
- 每格用不同 id,避免前一格之資料影響後一格.

## 量 reader slot 占用(2026-10-12)

- 由**另一個行程**呼叫 `db.readerList()`,計第一欄等於受測行程 pid 之行數;受測行程於併發突發期間事件迴圈被 microtask 占滿,自身之計時器取樣不到.
- slot 位於 lock 檔,同一資料庫之所有行程共用,預設上限 126(`src/env.cpp:297`);reset 之交易仍占 slot,abort 才釋放(`lmdb.h:1193-1195`).

## close() 空窗之探測(2026-10-12)

- 以「大批 insert 不 await」使寫入未完成,再呼叫 `close()` 不 await,status 停在 `'closing'` 直到寫入完成;此時呼叫 save、del 可穩定重現.
- 須掛 `process.on('uncaughtException')` 才看得到 lmdb-js 計時器內拋出之 `Attempt to reset an invalid read txn`,否則行程直接崩潰;原生層另會於 stderr 印 `No current read transaction available`(無換行).
- select、selectByPk 於空窗內會在 `waitOpen` 等到 10 秒後才 reject(讀碼定案: `waitOpen` 只於進入時判 `'closed'`,其後等 `'open'` 50×200 ms),探測時避免或給足逾時.

## 不動 src 而以修改版跑全套測試(2026-10-12)

- 把 `src/`、`test/` 複製到 `tmp/<資料夾>/`,換入修改版 `src/WOrmLmdb.mjs`,以 `spawnSync(process.execPath, [<repo>/node_modules/mocha/bin/mocha.js, '--parallel', 'test/*.test.mjs', '--timeout', '180000'], { cwd: <資料夾> })` 執行(Bash 內不用 cd).`tmp/` 位於 repo 內,裸模組名向上解析至 repo 之 `node_modules`.
- 測試以 cwd 相對路徑建 `./_db_*`,子行程以 `path.resolve('./src/WOrmLmdb.mjs')` 載入,故兩者皆落在副本內;跑完刪除副本(內含 `_db_*`).
- 修改版之單檔驗證: 修改版放 `tmp/<資料夾>/WOrmLmdb.mjs` 時須一併複製 `reqMingo.js`(相對 import).

## 檔案改名前之引用盤點須含被忽略之檔案與其他專案(2026-10-12)

- Grep 工具(ripgrep)預設尊重 `.gitignore`,本 repo 之 `tmp/`、`CLAUDE*.md`、`_db*` 皆被忽略,故「Grep 查無引用」不能據以斷定無引用.盤點分三段: `git grep`(受追蹤者)、Bash `grep -rln` 限定於 `tmp/`、`CLAUDE*.md` 並排除 `_db*`(被忽略者)、Grep 工具搜其他專案之根目錄(另以 Bash 補查各專案之 `CLAUDE*.md`).
- 規格檔 `w-orm系列套件統一規格.md`(原名 `資料庫函數回傳定義計算.md`,2026-10-12 改名)被其他專案引用: w-orm-mdb 之 `CLAUDE.md:59` 寫其絕對路徑(該檔於 w-orm-mdb 被 gitignore,git diff 看不到),另有 w-orm-mdb 測試 10 檔、w-orm-reladb `test/api-suite.mjs`、w-serv-orm `test/unit-mapOrm.test.mjs`、w-data-collector 測試 3 檔之註解.2026-10-12 已依使用者指示全數改為新檔名.日後改名或搬移本檔,須同樣更新這些引用.
- 跨專案改檔後以各專案之 `git diff --numstat` 確認只動預期之行;git 之「LF will be replaced by CRLF」提示於 `core.autocrlf=true` 且工作複本為 LF 時本即出現,以 `git ls-files --eol` 與同目錄未改檔比對,確認非本次修改所致.
- 改名時若有派出之審查者正依舊路徑讀檔,於舊路徑暫放同內容副本,審查結束後刪除並回驗.

## wsemi waitFun 之時序(2026-10-12)

- 條件首次即成立時只經 microtask 即 resolve,不經計時器(`node_modules/wsemi/src/waitFun.mjs`),故 `waitOpen` 不會讓出 macrotask,不會順帶觸發 lmdb-js 之重設計時器;條件不成立才走 `setInterval`,逾次數 reject 字串 `exceeded attemptNum[N]`.

## lmdb-js 之孤兒批次: 寫入呼叫同步拋錯後立即 close 使行程崩潰(2026-10-14)

- `writeInstructions` 於本實例自上一個 check 階段起之第一筆寫入時,先建立 event-turn 批次(`write.js:197-220`,setImmediate 排程＋`writeBatchStart` 閉包,尚無 Promise),再寫鍵(`:233-256`);鍵超長或不合法(如 `undefined`)於此拋錯,即留下無 Promise 之批次.`close()` 之 `_endWrites`(`:1059-1086`)只等 `flushPromise || commitPromise || lastWritePromise`,無可等者即同步關閉 env;其後 setImmediate 回呼之 `writeBatchStart()`(`:213`,在該回呼之 try 之外)呼叫 `env.startWriting`(`:496`)拋 `The environment is already closed.`(`src/writer.cpp:594-597`),行程以離開碼 1 結束.
- 值編碼錯誤於建立批次之前拋出(`:151-192`),不形成孤兒;同一事件迴圈內本實例已有其他有效寫入者亦不形成(批次已有 Promise).同路徑另一實例開啟中仍崩潰(寫入狀態屬每次 open).
- 歸因法: 於可疑兩步之間 `await new Promise(r => setImmediate(r))`,崩潰改落在讓出之前者即出自前一步(提案方之二實例序列即以此判定崩潰出自實例1).
- 本套件內會產生孤兒批次之站點: insert 之 `ifNoExists`/`put`(壞鍵居首)、delAll 之 `client.del(v.id)`(值不帶 id).寫交易內之寫入(insertBulk、save)不經 event-turn 批次.

## lmdb 之鍵長邊界與量測(2026-10-14)

- 寫入: 鍵經 ordered-binary 編碼後 >1978 位元組(`client.maxKeySize`)即拋 `Key size is larger than the maximum key size (1978)`;首字元碼 <28 之字串多 1 位元組跳脫,中文每字 3 位元組,故不可只用 `Buffer.byteLength`.
- 讀取 API(`get`、`doesExist`)把鍵寫入 4096 位元組之固定緩衝(`open.js:583-594`): 4092 位元組以內回 undefined/false,4093 起拋 `String does not fit in target buffer`(實測).
- 寫入前檢核用 lmdb 公開匯出之 `keyValueToBuffer`(即 ordered-binary `toBufferKey`,8192 緩衝): 8188 位元組以內回精確長度,8189 起拋錯,故「拋錯即超長」恆成立.
- 值於 `put` 同步拋錯者: Symbol、超出 64 位元之 BigInt、循環參照;過深巢狀與取值拋錯之 getter 於 `cloneDeep` 就拋.陣列、Date、Map、Set 可編碼,但掛在其上之 id 屬性會遺失.

## 測試寫法: 會崩潰之情境放子程序(2026-10-14)

- 同一 mocha 行程內觸發 lmdb 之未捕捉例外(如孤兒批次),mocha 會把整檔判為失敗並以離開碼 7 中止,其餘斷言不跑.崩潰類情境一律以 `spawnSync` 跑子程序(工具放 `test/tools/`,以 cwd 之 `./src/WOrmLmdb.mjs` 載入),斷言離開碼與結束標記;同行程之資料面案例於 reject 後先讓出(setTimeout)再 close.
- 下游 w-web-perm(`test/tools/unitOrm.mjs`)、w-web-sso(`test/tools/unitProc.mjs`)有本套件之測試替身,改變對外語意(如錯誤訊息、整批 reject 之條件)時須告知主控轉交.

## 實作與驗證之流程細節(2026-10-14 寫入前檢核)

- 修前紅修後綠: 以 `git show HEAD:src/WOrmLmdb.mjs`(連同 `reqMingo.js`)取原版至 `tmp/run03-pre/src/`,複製現行 `test/` 進去,以 `node tmp/run01-variants/run-suite.mjs ./tmp/run03-pre [test/單檔]` 為 cwd 跑 mocha(不用 stash/checkout).本次新測試於原版 10 紅 3 綠、修後 13 綠.
- 探測腳本之結果檔以「模組路徑之上兩層資料夾名」命名,對 `./src` 跑會覆蓋先前同名結果;要保留修前證據時,先把現行 src 複製到 `tmp/<名稱>/src/` 再對副本跑(以 `cmp` 確認位元組相同).
- 帳本行號之更新: `tmp/run03-linemap.mjs <舊行號>...` 依 `git diff -U0 HEAD` 之 hunk 對應新行號並核對該行內容(SAME/DIFF);改動處之行號以 Grep 重查.改完以腳本列出帳本中所有裸行號在現行 src 之內容逐一目視.
- 行尾: `src/`、規格、帳本、測試為 LF,`README.md` 為 CRLF;Edit 工具改 README 後實測仍全為 CRLF.Git Bash 之 `grep -c $'\r'` 會誤報每行皆含 CR,判定行尾改用 node 計 `\r\n` 與單獨 `\n` 之數量,或 `od -c`.
- 讀取側之鍵長判定(`keyFits`)須置於 `prepareRead` 之後: 否則已關閉之實例對超長鍵會回未命中,與查無同形(R-CLOSE-01);驗收以「close 後 selectByPk 超長鍵仍 reject」核對.
- 效能量測之雜訊: 2 萬筆 insert 單輪 500~1000 ms 不等,同一路徑兩次各 10 輪交錯量得 +3% 與 +9%(insertBulk +5% 與 +13%);引用時給範圍與輪數,不給單一數字.
