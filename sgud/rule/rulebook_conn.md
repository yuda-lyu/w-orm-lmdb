# 規則帳本:儲存位置、路徑與關閉

本檔為 `rulebook.md` 之分冊(2026-12-30 起,只搬移),總說明與索引見該檔.內文之「本檔」「上節」「下表」等為拆分前之說法,所引之條號與節依索引找到所在之檔.

## R-CLOSE-01 close() 之後(含進行中)之操作一律 reject,不得與查無同形

- 狀態: 已套(2026-10-12).
- 單一擁有者: `isClosed`(`:339`,`client.status !== 'open'`,或 close() 等候備份與分段讀取結束中)、`getClosedMsg`(`:344`)、`procClosed`(`:351`)、`prepareRead`(`:364`).
- 規則:
  1. 七函數入口第一步 `if (isClosed()) return procClosed(...)`,先於輸入檢查.lmdb status 僅 open/closing/closed 三值(`open.js:317`、`read.js:962`、`:999`),`'open'` 於 open() 回傳前已設,每次 open() 各有其 status;曾寫入之實例 close() 未完成前恆為 closing(`write.js:1073`,lastWritePromise 不清除).不使用 `isOperational()`(不在 `index.d.ts`).**入口順序(2026-10-17 補,見 R-FIND-01): closed → find 檢核 → 讀取**——`select`、`delAll` 以壞條件呼叫已關閉之實例,reject 訊息須為 closed 而非 `invalid find`(測試 `test/unit-find-whitelist.test.mjs` order).
  2. 讀取處同步再擋(prepareRead): 關閉中呼叫 lmdb 讀取會使 lmdb-js 於計時器或寫入提交之回呼內拋未捕捉例外(後者使 close 與寫入永不完成).
  3. 入口後才 close: 尚須存取資料庫之步驟為整批性錯誤 → save、del 之逐筆 catch(`:1285`、`:1483`)往外拋統一訊息;delAll(`:1657`)、insertBulk(`:1037`)之 catch 改為統一訊息(insertBulk 之主鍵衝突保留衝突訊息);**delAll 有命中者以其刪除交易為界**(2026-12-24 起): 交易開始前關閉者 reject 且一筆不刪,開始後才關閉者由 close 等其完成,全部刪除並照常回傳,不得出現「已刪一部分而 reject」;已於關閉前完成全部資料庫存取者(select、selectByPk、del 僅無效主鍵、delAll 無命中)照常回傳;insert 之寫入於呼叫內同步送出,不可達故不加.
  4. 重複 close 無妨(lmdb 於關閉中與已關閉時皆正常回傳).
- 盤點指令: Grep `src/WOrmLmdb.mjs` 搜 `isClosed\(\)|client\.status`.
- 站點全集與判準: 七入口(`:665` select、`:737` selectByPk、`:802` insert、`:949` insertBulk、`:1082` save、`:1375` del、`:1576` delAll)與 `backup`(`:1726`)已套;prepareRead 已套;逐筆與整批 catch 如規則 3.
- 測試: `test/unit-closed.test.mjs`(closed 10 案;closing 20 案: 七函數、事件與訊息、close 前送出之寫入、入口後才 close 七函數與不存取資料庫之分支、重複 close、未捕捉例外為零、單筆小寫入未完成 ×3、曾寫入無未完成寫入、無效輸入、error 先於 reject、insertBulk 未寫入、del 整批 reject 時只發整批 error;2026-12-24 增 2 案: delAll 呼叫後立即 close 而重開後一筆未少、200 列之 delAll 於不同時點 close 只能是「resolve 且 0 列」或「reject 且 200 列」).
- 變更紀錄: 2026-10-12 涵蓋 closing、移除 waitOpen;修正前 closing 時 select/selectByPk/delAll 空轉 10.5 秒、save 降逐筆 ok:0、del 回未命中、無效輸入回正常空結果、計時器內未捕捉例外、小寫入時 close 永不完成.

## R-STOREOPT-01 決定儲存位置之設定給了而無效者,建構時拒絕,不改用預設(統一規格 T14)

- 狀態: 已套(2026-12-27,oa1681、oa1681b,排程第 1681 項;晚於 1.0.127).
- 成因: `opt.url`、`opt.db`、`opt.cl` 給了而不是有內容之字串(數字、`URL` 物件、設成空字串之環境變數),或 `opt` 本身不是物件時,原忽略而用預設,資料寫進 `./_db/worm/test` 而沒有任何提示.
- 單一擁有者: `src/chkStoreOpt.mjs` 之 `chkOpt`、`getLoc`,於 w-orm 系列各套件逐位元組相同(統一規格 T15),改其一須各套件同步.建構函數不得另寫三鍵之判定或預設.
- 規則:
  1. **未給**: `opt` 與三鍵為 `undefined`、`null` 者取預設(`./_db`、`worm`、`test`).
  2. **無效**: `opt` 不是物件者拋 `invalid opt: must be an object`;三鍵不是字串或為空字串者拋 `invalid opt.<鍵>: must be a non-empty string`.不可讀者(R-READABLE-01)、含孤立代理者(R-ORMSTR-01)之訊息不變.只有空白之字串照收.
  3. **時機與訊息**: 建構時同步拋 `Error`,先於 `open()` 與建立任何資料夾;固定詞彙,不回顯輸入值.
  4. **物件之判定**: 類別實例、無原型物件、模組命名空間、自訂標籤之物件皆收,繼承之鍵照讀;內建型別(陣列、`Map`、`Date`、包裝物件、`Blob`、`File`、`DOMException` 等)不收.以 `src/hasRows.mjs` 之 `isBuiltin` 判定,不看標籤:標籤為 `Object` 之 `Map` 不收,標籤為 `Array` 之一般物件照收;不用 wsemi 之 `isobj`(只收標籤為 `[object Object]` 者).
  5. **一次建構內每鍵只讀一次**: 檢核之值即使用之值(`getLoc` 收已讀得之值,不自行讀 `opt`).
  6. **不適用**: `useCache`、`autoGenPk`、`logDetail`、`funLog` 等不決定儲存位置之鍵,可讀而型別不符者仍忽略並用預設.
  7. **以點結尾之名稱**(2026-12-27,oa1681b): 三鍵之任一段(以 `/` 與 `\` 分段,開頭之磁碟代號不計)以點結尾者拋 `invalid opt.<鍵>: must not end with a dot`,段落為 `.`、`..` 者照收.Windows 之檔案系統去除段落結尾之一個點,`k` 與 `k.`、`a/b` 與 `a./b` 落到同一資料夾;全平台一律拒絕,結尾有多個點者(`k..`)同,使規則只有一句.結尾為空白者不拒:實測 `k` 與 `k `、只有空白之名稱皆各為不同之位置(探針 17 種名稱對).
- 盤點指令: ① Grep `src/WOrmLmdb.mjs` 搜 `chkOpt\(|getLoc\(`,預期 `chkOpt(` 1 處且先於各鍵之讀取,`getLoc(` 3 處(url、db、cl);② Grep `src/` 搜 `'\./_db'|'worm'|'test'`,預期各 1 處,皆為 `getLoc` 之引數;③ `src/chkStoreOpt.mjs`、`test/tools/storeOptCases.mjs` 之比對見統一規格 T15.1.
- 站點全集與判準: `opt`、`opt.url`、`opt.db`、`opt.cl` 四站,皆已套.`backup` 之 `fpTar` 為必填,無預設,見 R-BACKUP-01 規則 4.
- 軸(測試輸入空間): 站點 4 × 值 {未給 2 種、無效 15 種(三鍵)與 35 種(`opt`)、不可讀、孤立代理、只有空白、正常}、名稱 24 種(拒 10、收 14) × 觀察 {訊息、不建立資料夾、每鍵讀取次數}.
- 測試: `test/unit-storeopt.test.mjs`(176 案;案例表 `test/tools/storeOptCases.mjs`,名稱見其 `locNames`,含須照收之對照);站點計數於 `unit-diagsite`、`unit-readable`.
- 修前紅: 規則 1～6 對改前之 `src` 為 80 案;規則 7 對只有規則 1～6 之 `src` 為 30 案.
- 已知限制: 只有大小寫不同之名稱(`k`、`K`)於 Windows 等不分大小寫之檔案系統為同一資料夾;單看一個名稱無從判定,不檢,README 載明.

## R-PATHIN-01 路徑內外判定用 wsemi `isPathInside`,檔案函數 `{ error }` 之轉拋用 `chkFsResult`(排程第 737 項)

- 狀態: 已套(2026-11-30,lm737、lm737b;2026-12-17,lm1207 規則 3 增 2 站;同日 lm1207b 規則 1 改單次 `includeSelf`).依據: wsemi 帳本 R-FS-INSIDE-01、R-FS-RESULT-THROW-01(`isPathInside`、`chkFsResult`,wsemi ≥ 1.9.86;`fsRenameFileSafe`、`fsDeleteFolderSafe`).
- 規則:
  1. 判斷路徑是否位於某資料夾內一律用 wsemi `isPathInside(fdBase, fp)`(嚴格版,基準夾本身為外);基準夾本身亦算內者寫單次 `isPathInside(fdBase, fp, { includeSelf: true })`(2026-12-17 lm1207b 起;原式為 `path.relative(fdBase, fp) === '' || isPathInside(fdBase, fp)`,雙式於帶 `\\?\` 前綴與不帶之同一路徑不等價,見下).不另寫對 `path.relative` 結果之分段比對或字串前綴比對(`startsWith('..')` 會把名稱以 `..` 起首之子項判為在外).
  2. `isPathInside` 只判路徑字串;實體路徑之解開由呼叫端先做,一律用 wsemi `fsRealPath`,且只經模組層之 `realOf` 一處(取不到時用 `path.resolve` 之結果;`backup` 之內外判定與快取版次之鍵〔R-FILEKEY-01〕共用),不自寫解析迴圈(自寫者以 `fs.existsSync` 逐層上溯,懸空連結被當成一般之尚未建立路徑而判為在外).不改用 `isPathInside` 之 `opt.real`(取不到實際位置時拋錯,與「取不到用原路徑」不同).
  3. 呼叫 wsemi 檔案函數(失敗回 `{ error }`)而須失敗即中止者用 `chkFsResult(r, <固定訊息>)`,不寫 `throw new Error(r.error)`;訊息為固定詞彙,wsemi 回傳之原生錯誤文字(含路徑)不外露.`backup` 之移入 `data.mdb`(`fsRenameFileSafe`)與移除暫存夾(`fsDeleteFolderSafe`)屬之(2026-12-17,lm1207),失敗不吞(不用 `*Safe` 回傳而不檢);`backup` 之失敗清理(catch 內 `fs.rmSync(tmp, …)`、逐層 `fs.rmdirSync(p)`)為盡力清理,錯誤被吞,不屬本規則(其後之步驟已不依賴該檔,且須 reject 之原錯誤不得被清理之錯誤取代).
- 盤點指令: Grep `src/` 搜 `startsWith\(|\.relative\(|isAbsolute\(|\.sep\b` — 預期 0 處(2026-12-17 lm1207b 起,`backup` 內原有之 `path.relative(` 1 處已隨單次 `includeSelf` 移除,實跑 0);Grep `src/` 搜 `isPathInside\(` — 1 處(含 `{ includeSelf: true }`,實跑 1);Grep `src/` 搜 `realpathSync\.?[a-z]*\(` — 0 處(2027-01-02 起,實跑 0);Grep `src/` 搜 `realOf\(` — 3 處(`getVer`、建構當下之 `storageReal`、`backup` 之目標,實跑 3);Grep `src/` 搜 `\bfs[A-Z][A-Za-z0-9_]*\(|new Error\([\w.]*\.error\)` — 3 處(`realOf` 內 `fsRealPath(` 1,回 `null` 而不回 `{ error }`,故不經 `chkFsResult`;`fsRenameFileSafe(`、`fsDeleteFolderSafe(` 各 1,各以 `chkFsResult(` 包住;`new Error(<x>.error)` 0 處);Grep `src/` 搜 `wsemi/src/fs[A-Z]` — 3 處(三個 import).
- 站點全集與判準(2026-11-30,2026-12-17 更新): 內外判定 1 站 `backup`(目標不得為資料表資料夾自身或其內,基準夾本身亦為內)已套;`backup` 失敗清理之逐層向上迴圈(以 `p.length >= top.length` 為界,移除本次所建之空資料夾)非內外判定,不適用(兩側之寫法一致見 R-BACKUP-01 規則 3);`toolg/`、`test/tools/` 無內外判定;`{ error }` 轉拋 2 站(`backup`: `fsRenameFileSafe` 移入、`fsDeleteFolderSafe` 移除暫存夾,皆已套 `chkFsResult`);盡力清理 2 站(`backup` catch 內)維持吞錯,不遷移.
- **規則 1 之單呼叫形式(`isPathInside(a, b, { includeSelf: true })`)已採用**(排程第 1207 項 LM15: 2026-12-17 lm1207 評估後依停止條件未改,同日 lm1207b 依主控裁示採用;評估如下): 以窮舉比對 `path.relative(a, b) === '' || isPathInside(a, b)` 與 `isPathInside(a, b, { includeSelf: true })`(win32 語意 16,853 對、posix 2,100 對: 同一路徑、子項、上層、大小寫、尾隨分隔字元、`..foo`、`...`、UNC 皆含),**posix 之有效路徑 0 處不同(另空字串與含 NUL 者,於兩側相同時舊式為內、新式因 `chkFsPath` 拒收而為外,實測;`backup` 之輸入不觸及,見下),win32 252 處不同**,且全為「一側帶 `\\?\`／`//?/` 長路徑前綴、另一側不帶」之對(舊式為否、新式為是;舊式為是而新式為否者 0 對),lm1207 依任務之停止條件**未改**;主控裁示採用(理由: 新式於 win32 對帶前綴之 252 對改判為內,只會使 backup 多拒絕而不多放行,較嚴謹),lm1207b 已改.lm1207b 以代表對(`probe-prefix`,13 組)再確認差異只在**同一路徑**(舊式為否、新式為是: 來源不帶而目標帶 `\\?\`、來源帶而目標不帶、目標帶 `\\?\UNC\`),子項與 `..foo` 子項兩式皆為是,同層與上層兩式皆為否.`backup` 之 `realOf` 兩側皆為 `fs.realpathSync.native` 之結果(不帶前綴),僅解開失敗之後備路徑可能帶前綴,故實際差異不易觸及(以注入解開失敗重現);新式較嚴謹(視 `\\?\C:\x` 與 `C:\x` 為同一處).**空字串與含 NUL 之輸入不觸及 `isPathInside` 對此二者之拒收**: `fpTar` 於入口經 `chkOrmStr` 先擋(空字串、NUL、孤立代理,`realOf` 尚未呼叫),儲存位址含 NUL 者建構時 `open()` 即拋 `ERR_INVALID_ARG_VALUE`,url、db、cl 為空字串者取預設值(`./_db`、`worm`、`test`),故兩側皆為非空且無 NUL 之路徑;以測試釘住(見〈測試〉).
- 軸(測試輸入空間): 目標相對於基準夾 {自身、自身尾隨 `/.`、子項、深層子項、經 `..` 繞回之子項、`..foo`、`..foo/day1`、`...`、`sub/..foo`、絕對寫法之 `..foo`、已存在之空 `..old`、上層 `..`、`../x`、`../..x`、`../../x`、同名前綴 `tx`、`t..x`、絕對路徑在外} × 寫法 {原樣、大小寫不同(Windows)、實體路徑解開失敗(注入)而大小寫不同、另一磁碟機(Windows,不存在之代號,不寫入)、連接點別名指向 `..foo`、資料夾內 `..jn` 連接點指向外部};別名寫法(Windows){8.3 短名、指向磁碟區路徑之連接點、`\\?\` 前綴} × 指向 {資料表資料夾內、外};失敗清理 {本機回送 UNC、`\\?\UNC\`、`\\?\`} × 原有空資料夾須保留;單次 `includeSelf`(lm1207b){實體路徑解開失敗(注入)而目標帶 `\\?\` 前綴、來源不帶} × {基準夾本身(兩式不等價: 舊式為外、新式為內)、子項、`..foo` 之下層(兩式皆為內)、上層(兩式皆為外)};入口{`fpTar` 為空字串、含 NUL、儲存位址含 NUL}不觸及判定.別名案於呼叫 `backup` 前以檔案識別(ino)核對別名所指即夾具.
- 測試: `test/unit-backup.test.mjs` 之 `目標在來源資料表資料夾內外之判定`(34 案,Windows 專屬案於他平台 skip;lm1207b 增 3 案: 目標帶 `\\?\` 前綴之基準夾本身判為內〔注入解開失敗;修前紅〕、其子項與 `..foo` 下層判為內、其上層判為外〔後二者兩式皆同,邊界對照〕)、`字串良構` 之 2 案(lm1207b: `fpTar` 為空字串或含 NUL 時未呼叫 `fs.realpathSync.native`,即於內外判定之前被擋;儲存位址含 NUL 時建構拋 `ERR_INVALID_ARG_VALUE`)與 `目標別名寫法之失敗清理(Windows)`(4 案),另 `目標路徑之安全` 之自身/其內與連接點別名兩案;規則 3(2026-12-17)之 `chkFsResult` 轉拋由 `失敗與崩潰之殘餘` 之 4 案釘住(注入 `fs.renameSync` 失敗、他處建立 `data.mdb`、暫存夾內 `data.mdb` 被移走、暫存夾被換成一般檔案;皆驗 reject 為固定詞彙、不含系統訊息、error 事件恰一次、他人之檔與目標之清理);取不到短名、磁碟區路徑或管理分享之機器上該案 skip;`subst` 因佔用系統磁碟機代號不入測試;單檔指令 `npx mocha --no-parallel test/unit-backup.test.mjs --timeout 180000`.
- 別名之解析實測(2026-11-30 Windows;`fs.realpathSync`／`fs.realpathSync.native`): 一般連接點 解開／解開;8.3 短名、`subst` 磁碟、指向磁碟區路徑之連接點、`\\?\` 前綴 解不開／解開;本機回送 UNC 解不開／解不開.
- 修前紅: ① 第 737 項(修前 = 其開工時之 `src`): 50 案紅 7(`..` 起首之 7 案,皆 `Missing expected rejection`);② lm737b(修前 = 其開工時之 `src` 搭 60 案): 紅 6(8.3 短名、磁碟區路徑之連接點、`\\?\` 之內案,與 UNC、`\\?\UNC\`、`\\?\` 短名之清理案;末者原刪掉原有之空資料夾);③ lm1207(修前 = 其開工時之 `src` 搭新增 3 案與改釘之固定詞彙斷言,`失敗與崩潰之殘餘` 7 案): 紅 4 綠 3——注入失敗案(修前訊息為系統原文)、他處建立 `data.mdb` 案(修前被靜默覆寫而備份成功)、暫存夾內 `data.mdb` 被移走案(修前 reject 為系統原文 `ENOENT…rename '…'`)、暫存夾被換成一般檔案案(修前被靜默刪除而備份成功);④ lm1207b(修前 = 其開工時〔lm1207 定稿〕之 `src` 搭新增 5 案): 紅 1 綠 4——目標帶 `\\?\` 前綴之基準夾本身案(修前判為外,而因目標非空被另一道檢查拒收,訊息為 `can not backup by target folder which is not empty` 而非 `…inside the source table folder`);其子項與下層、上層、空字串與含 NUL、儲存位址含 NUL 四案修前後皆綠(邊界對照與前提證明).
- 懸空連接點(2026-12-24,排程第 1215 項): 目標為指向資料表資料夾內尚不存在位置之連接點,其本身與其下一層皆以 `can not backup by target inside the source table folder` 拒絕(2 案,修前判為外而後於建立資料夾時失敗,訊息為 `can not backup, ENOENT: …` 附完整路徑,未寫入任何檔案);指向資料表資料夾外者不受此判定影響(1 案,邊界對照).
- 變異(lm1207b,`mutcheck`,見 R-ERRMSG-01 之變異行): 單次 `isPathInside(…, { includeSelf: true })` 之機械變異 5 項(整個條件取反、三個引數各換成 `undefined`、刪除 `includeSelf` 屬性)與自訂 2 項(`includeSelf: false`、改回雙式 `path.relative(…) === '' || isPathInside(…)`)**7/7 轉紅**;`includeSelf: false` 由 `unit-backup` 之「目標為來源資料表自身之資料夾或其內」案殺死,改回雙式由「目標帶 `\\?\` 前綴之基準夾本身」案殺死(Windows 專屬;他平台該案 skip,故該變異於他平台不被殺,屬雙式與單式於 posix 等價之必然).原記錄(對照組全綠;只跑名稱含「目標」或「失敗」之案): 判定側——拿掉 `isPathInside`、拿掉同一路徑判定、改回 `startsWith('..')` 前綴判定、拿掉整個檢查、改用未解開之字面路徑、比對前去掉磁碟機代號、改為區分大小寫之字串前綴比對;別名與清理側——改回 `fs.realpathSync`、拿掉 `\\?\UNC\` 轉換、拿掉 `\\?\` 磁碟機前綴之去除、`dir` 側不還原、清理改回舊寫法——12/12 轉紅.改用 `.native` 後解析結果之大小寫即磁碟上之寫法,「區分大小寫之字串前綴比對」只由「解開失敗」之注入案抓到,該案不可刪.
- 已知限制: ① 指回本機之 UNC 寫法(`\\localhost\<磁碟>$\…`)兩種解析皆不換回本機路徑,經此寫法指向資料表資料夾內之目標判為外,備份寫入資料表資料夾內(實測;README 與 `backup` JSDoc 列為使用限制;主控裁定不做 dev/ino 上溯);② `\\?\` 前綴之資料表外目標其後由 lmdb 之複製失敗而 reject(lmdb 層),本次建立之資料夾清除;③ `fs.realpathSync.native` 拋錯之環境(本機未觀察到)以原路徑比對,該環境下連結與別名不解開(未實測);④ 懸空之符號連結與 POSIX 之懸空連結未實測(本機無建立符號連結之權限),Windows 之懸空連接點已測.
