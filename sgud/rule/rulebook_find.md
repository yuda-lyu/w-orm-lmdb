# 規則帳本:條件(find)與 `delAll`

本檔為 `rulebook.md` 之分冊(2026-12-30 起,只搬移),總說明與索引見該檔.內文之「本檔」「上節」「下表」等為拆分前之說法,所引之條號與節依索引找到所在之檔.

## R-PKFIND-01 條件以字串限定主鍵者,只讀取該些主鍵之列

- 狀態: 已套(2026-12-27,晚於 1.0.125).
- 單一擁有者: `getFindPks`(由條件取主鍵清單)、`readByPks`(以主鍵取列).
- 規則:
  1. **條件形狀**(`cvOrmFind` 所回傳之複本): 最上層,或最上層 `$and` 之任一項(只看一層),其 `id` 為下列之一者即以主鍵取列;多項皆合者取先出現者(先最上層後 `$and`,同一欄先 `$eq` 後 `$in`).

     | 條件之 `id` | 讀取 | 理由 |
     |---|---|---|
     | 字串;`{ $eq: 字串 }`;`{ $in: [全為字串] }`(含空陣列);上列另帶 `$ne`、`$nin`、`$gt` 等 | 該些主鍵 | 與其餘條件皆為 AND,命中之列必在清單內 |
     | 同上,而任一字串含 U+FFFD | 整表 | 舊版以含孤立代理字元之主鍵寫入之列,`id` 讀回為 U+FFFD 而與鍵不同;README 所載之清除法 `delAll({ id: row.id })` 須找得到(R-ORMSTR-01) |
     | `null`、數字、布林、`Date`;`$in` 混有非字串;只有 `$ne`、`$nin`、`$gt`、`$gte`、`$lt`、`$lte` | 整表 | 不能由主鍵限定 |
     | 只在 `$or` 內;在 `$and` 之項之下層 `$and` 內;未限定 `id`;無條件 | 整表 | 同上(下層 `$and` 屬可限定而不套,以維持判斷簡短) |

  2. **不改寫條件**: 清單只限定讀取範圍,取得之列一律再以原條件之 `mkMatch(fc)` 判定(`delAll` 於交易內再判一次,R-DELALL-01 規則 3).
  3. **次序同整表讀取**: 依 `keyValueToBuffer(key)` 之位元組序,不可用字串序(UTF-16 序,補充平面字元與 U+E000 以上者相反);重複之主鍵只取一次,重複與否以編碼後之位元組為準(相異之主鍵可編碼為同一鍵,已知限制 ②).
  4. **讀前重設與同步**: `prepareRead` 之後於同一次同步執行內取完全部主鍵,不可 `await`(R-READ-01 規則 1、R-CLOSE-01 規則 2),令各列出自同一快照;空清單亦經 `prepareRead`.
  5. **鍵長**: 經 `keyFits`,超過者視為不存在(R-READ-03).
  6. **`useCache`**: `select` 於 `useCache` 為 true 時一律整表,以主鍵取得之結果不得成為快取;`delAll` 不經快取,一律套用.
- 與整表讀取之差異(2026-12-27 以改前副本逐格對拍所得,皆載於 README〈破壞性變更〉該版之節):
  - 他列無法解碼者: `select`、`delAll` 由整批 reject 改為照常完成;所指定之列自身無法解碼者仍 reject,訊息與事件相同.較合理之處: 該列與條件無關,且 `selectByPk`、`del` 原即如此.
  - 鍵與列內 `id` 不同之列(下列已知限制 ①): 不能以列內之 `id` 找到.較合理之處: `selectByPk`、`save`、`del` 原即以鍵查找.
  - 長 64 以上且含 U+0001～U+0004 之主鍵: `delAll({ id })` 由回 `n: 0` 而列仍在,改為刪除(下列已知限制 ②).
  - 走訪途中之環境層錯誤(讀碼所得,未實測): lmdb-js 之 `getRange` 只建立錯誤而不拋(`node_modules/lmdb/read.js:788`),`get` 會拋(`read.js:139`),故以主鍵取列者較嚴;開始讀取時之錯誤(MDB_READERS_FULL)兩者皆 reject.
- 已知限制:
  - ① **鍵與列內 `id` 不同之列**之來源: 他方直接寫入;1.0.126 以前之版本存入 `toJSON` 所回傳而其 `id` 不同者(其後由 R-ROWKEY-01 於寫入時拒絕).此種列於 `useCache` 為 true 之 `select` 仍以列內 `id` 查得到(讀整表)而 `delAll` 刪不到,為系列最低要求①(兩者命中相同)之例外.
  - ② 長 64 以上且含 U+0001～U+0004 之主鍵,lmdb-js 3.5.12 之 `getRange` 還原之鍵有誤: 整表讀取之 `delAll`(他欄條件、無條件)刪不到該列而回 `n: 0`(2026-12-27 實測,本規則之前即如此).此種主鍵另可與較短之主鍵編碼為同一鍵(`ordered-binary` 於長 64 以上者不跳脫 U+0001～U+0004):兩者共用一列,`save` 其一即取代另一;例 62 個 `a` 接 U+0001,與 62 個 `a` 接 U+0004、U+0001.本規則以編碼後之位元組去除重複,故兩者皆列於 `$in` 時只回傳一列.此種主鍵已不得寫入(R-ROWKEY-01),餘下者為舊版所寫入之列.
  - ③ `$in` 達數千項者,耗時多在 mingo 逐項比對: 5,000 列 × 10,000 項為 1,106 ms(改前 3,590 ms),100 列 × 10,000 項為 62 ms(改前 45 ms).
- 盤點指令: Grep `src/WOrmLmdb.mjs` 搜 `getFindPks\(|readByPks\(|readAll\(|readTable\(`,預期 5 處(註解 1 列不計): `getData` 之 `getFindPks`、`readByPks`、`readTable` 各 1(`select` 所用),`delAll` 之 `getFindPks` 1 處、`readByPks` 與 `readAll` 同一行 1 處.
- 站點全集與判準: `select`(經 `getData`)、`delAll` 已套;其餘讀取(`selectByPk`、`save`、`del`)收主鍵而非條件,不適用.
- 變異(2026-12-27): 改動行之機械變異 60 項殺 58,存活 2 項為等價(`delAll` 傳給讀取函數之操作別只用於已關閉之訊息,而其 catch 一律改寫之);自訂變異(字串序、逐筆讓出、不重設讀交易、以主鍵取得者成為快取、`$or` 視同 `$and`、U+FFFD 亦以主鍵查找)6 項全殺.`readByPks` 內略過 `undefined` 之判斷拿掉後結果相同(條件必含 `id`,`undefined` 不會命中),保留以維持其回傳只含存在之列.
- 測試: `test/unit-find-bypk.test.mjs`(82 案,修前紅 49、對照 33;案名標〔修前紅〕或〔對照〕;不讀整表以 `test/tools/spyReads.mjs` 計 `getRange`、`get` 之次數,不以耗時驗;1200 組隨機條件以 `useCache` 之實例〔一律整表〕為對照)、`test/unit-crossprocess.test.mjs` 1～3、28～32(他程序提交後立即讀取)、`test/unit-wellformed.test.mjs` 之清除路徑(U+FFFD).

## R-DELALL-01 delAll 之刪除對象只依資料庫當下之數據與正確之命中判定

- 狀態: 已套(2026-10-12;規則 3~5 為 2026-12-24,排程第 1534 項).
- 規則:
  1. delAll 一律直讀資料庫,不經 useCache 之快取(比照規格 w-orm-level 段第 761 行): 條件以字串限定主鍵者經 `readByPks('delAll', pks)` 只讀該些主鍵之列(R-PKFIND-01,2026-12-27 起),其餘經 `readAll('delAll')`,於呼叫當下同步讀完而不分段(R-READ-01 規則 4): 刪除當下雖再判條件(規則 3)而不致誤刪,分段仍會拉長候選之讀取至刪除之間隔,使其間他人才改為符合者(已知限制 ①)更常漏刪.
  2. 刪除對象以規則 1 之讀取取得各筆 `{key, value}`;有條件者逐筆以 `new mingo.Query(fc).test(value)` 判定命中(`fc` 為 R-FIND-01 入口檢核所回傳之複本, 2026-10-17 起; 此前直接用呼叫端之 `find`),並**依資料庫之實際鍵刪除**(2026-10-14 起,主控裁示 D4).不得以一般物件加 `in`(含 wsemi `haskey`)判定: 主鍵為 constructor、toString、__proto__ 等會因原型鏈被誤判;亦不得以值之 `id` 欄刪除: 值不帶有效 id 者(他方寫入)使 `client.del(undefined)` 拋錯,整表無從以 delAll 清空、其前已刪者不回滾,且該錯誤若為該事件迴圈第一筆寫入,其後立即之 close 使行程崩潰(R-WRITE-02).
  3. **刪除當下再判條件**: 規則 2 所得之鍵只是候選;於同一個 `client.childTransaction`(`:1621`)之同步回調內逐鍵重讀再判,仍命中才 `client.remove`,`nDeleted` 為實際刪除數.有條件者以 `client.get` 重讀,**回 `undefined`(已不存在)者須先排除**——mingo 對 `undefined` 判 `{ st: { $ne: 'new' } }`、`{ x: null }` 為命中(實測);無條件者以 `client.doesExist` 判,不解碼,故預讀後才變成無法解碼之列仍可刪除.
  4. **全有全無**: 任一列重讀拋錯(無法解碼)或提交失敗者整個交易回滾,整批 reject 而一筆不刪.須用 `childTransaction`;非同步 `client.transaction` 之回調拋錯時已刪者不回滾(實測,同 R-WRITE-01 規則 3).
  5. **無候選鍵者不開寫交易**: 直接回 `{ n: 0, nDeleted: 0, ok: 1 }`,因此於關閉前已完成全部資料庫存取而照常回傳(R-CLOSE-01 規則 3).不改採「整張表於寫交易內掃描」: 寫鎖持有時間隨全表增長,且無命中而遇關閉時會改為 reject.
- 已知限制: ① 呼叫後他人才新增符合之列、或把某列改為符合者,不保證刪除(規則 2 之候選鍵取自呼叫當下;README 載明,須連同刪除者於他人寫入完成後再呼叫一次);② 多個程序同時寫入者不保證(同 R-WRITE-01);③ 他方寫入而值為 `undefined` 之列: 有條件時預讀可能命中,而規則 3 視為不存在,故不刪亦不計(2026-12-24 實測,修正前會刪除);無條件者照刪.本套件之寫入函數不接受此種列.
- 盤點指令: Grep `src/WOrmLmdb.mjs` 搜 `client\.(remove|del)\(`,預期 `remove(` 1 處(delAll 交易內 `:1635`)、`del(` 1 處(del `:1453`,帶 `IF_EXISTS`).
- 測試: `test/unit-delall.test.mjs` 7、8(原型同名主鍵);`test/unit-multiinstance.test.mjs` 7、8(useCache);`test/unit-writeerror.test.mjs` 之無 id 紀錄(無條件、帶條件)與子程序情境 delAllIdless.規則 3~5(2026-12-24): `unit-multiinstance` 之 `delAll judged when deleting`(5 案: 預讀於呼叫當下同步完成,緊接之裸寫入必落在預讀與刪除之間,不靠時序)、`unit-delall` 之 `delAll concurrency`(3 案)與 `delAll matching none`(1 案,守規則 5: 以 `test/tools/withWriteLock.mjs` 由他程序持有寫入鎖,無命中者於釋放前即回傳,有命中者須等其釋放;「呼叫後立即 close 仍照常回傳」一案於無候選亦開交易時照樣通過,分不出兩者)、`unit-readerror` 之 `readerror during delAll`(2 案)、`unit-closed` 2 案、`unit-writeerror` 之數字鍵 1 案.
- 變更紀錄: 2026-10-12;修正前快取誤刪/漏刪、原型同名主鍵被誤刪且回傳計數遮蔽之.2026-10-14 改依實際鍵刪除;修正前值不帶 id 之紀錄使 delAll reject(其前已刪者不回滾),reject 後立即 close 崩潰(3/3).2026-12-24 增規則 3~5;修正前(Windows 11、lmdb-js 3.5.12)與併發之 save 並行 20 次,該列 20 次皆於改為不符條件後仍被刪;兩個相同條件之 delAll 刪同 5 列,`nDeleted` 之和為 10;200 列刪除中 close,已刪 1~3 列而回傳 reject.刪 5000 列之耗時由約 8 秒降為 0.05 秒以內(原每列各提交一次).

## R-FIND-01 條件(find)之入口檢核

- 狀態: 已套(2026-10-17,第 33 項批 1;外審處置見主控任務 20261017093849 之 `agent-out/run02-實作報告.md`).
- 單一擁有者: `select`(`:339`)與 `delAll`(`:1131`)入口對 wsemi `cvOrmFind` 之呼叫(`:350`、`:1143`),及其後 select、delAll 共用之逐筆判定 `mkMatch`(`:158`,含 `hasProtoName` `:140`).共用規則與契約案例表之單一擁有者為 wsemi(`src/cvOrmFind.mjs`、`src/_cvOrmFindCases.mjs`,wsemi ≥ 1.9.19,其帳本 R-FIND-01);本套件**不得**自行放寬運算子或欄名,亦不得把後端專屬限制搬入共用函數,不傳 `opt`(`$in` 上限即共用預設 10000,本套件無更低之後端限制).
- 規則:
  1. 入口順序: closed(R-CLOSE-01)→ find 檢核 → 讀取(`getData`/`readAll`).檢核自成一個 `try`(置於主 `try` 之前),失敗即走 `emitError`(於 reject 之前恰一次)後 `Promise.reject`,訊息原樣(`invalid find: <原因> at [<路徑>]`),不發 `change`,不讀取、不刪除、不重設快取;**不進入主 try 之 catch**: delAll 之 catch 於實例已關閉時會把任何錯誤改寫為 closed 訊息,不得套用於檢核之錯誤(外審發現: 檢核途中被關閉時 select 與 delAll 訊息不對稱).
  2. 檢核所回傳之全新 null 原型複本 `fc` 為其後**唯一**使用之條件: `mkMatch(fc)`、錯誤訊息皆用 `fc`,不再讀呼叫端之 `find`;複本無自有鍵(`Reflect.ownKeys(fc).length === 0`,即未給、`undefined`、`{}`)走「全部」分支.已移除 `iseobj(find)` 之分支判斷.
  3. `select` 與 `delAll` 經同一檢核、同一規則、同一逐筆判定 `mkMatch(fc)`(`select` 以 `ltdt.filter(mkMatch(fc))`,與原 `q.find(ltdt).all()` 等價: mingo 之 `find` 即以 `test` 過濾; 系列最低要求①: select 命中之數據即 delAll 刪除之數據).
  4. `useCache` 已填入快取時,壞條件仍 reject(檢核先於 `getData`),合法條件亦只用複本.
  5. 本套件屬 MongoDB 式族(`$ne: x`、`$nin` 含 null 與缺欄之列,`$ne: null` 排除之),命中集合取案例表 `ids.mongo`;lmdb 原生保存 Date,Date 條件不需轉換.
  6. **欄名同於 `Object.prototype` 成員**(`constructor`、`toString`、`hasOwnProperty`、`valueOf` 等,白名單內合法): mingo 7.2.4 以屬性存取取值,其原型成員過濾因 `new Set(….find(...))` 之筆誤(應為 `filter`)失效,數據無此自有欄位時取到繼承之函數而非缺欄,使 `{constructor:null}` 無命中、`{constructor:{$ne:null}}` 命中全部而 delAll 刪光(修前即如此,外審 sol F2/opus F2 發現).`hasProtoName(fc)` 判定複本之欄名(含 `$and/$or` 內子條件)是否屬 `Object.prototype` 成員,是者 `mkMatch` 改以 null 原型淺複本(`Object.assign(Object.create(null), v)`,只含自有可列舉欄位)判定,命中者仍回傳原數據;否者維持直接 `q.test(v)`(不增加成本).
- 盤點指令: Grep `src/WOrmLmdb.mjs` 搜 `cvOrmFind\(|mkMatch\(|new mingo\.Query\(|iseobj\(find\)|hasProtoName\(`.預期: `cvOrmFind(` 2 處(select、delAll)、`mkMatch(` 定義 1 + 呼叫 2、`new mingo.Query(` 1 處(在 mkMatch 內,傳 `fc`)、`iseobj(find)` 0 處.再 Grep 搜 `\bfind\b`,逐一確認除入口外無其他讀取 `find` 處.
- 站點全集與判準: `select` `:350`(檢核)、`:370`(判定)已套;`delAll` `:1143`(檢核)、`:1164`(判定)已套;`selectByPk`、`insert`、`insertBulk`、`save`、`del` 不接受 find(不適用).
- 軸(測試輸入空間): 案例表 241 案(T 頂層、E 純量、C 比較、I in/nin、L 邏輯、N null、F 欄名、X 白名單外、V 值形狀、H 異常結構與規模)× {select, delAll} ×(REJ 案: 訊息**逐字等於** `cvOrmFind` 直接給出者、error 事件恰一次且先於 reject、不發 change、資料不變; OK/ALL 案: 命中集合、刪除集合等於 select 命中集合、`n`/`nDeleted`)+ 複本(翻轉讀值之 Proxy ×{頂層, `$or` 內, 運算子物件內}×{select, delAll}; 熱快取×{select, delAll}; `ownKeys` 第 1 次回 `['g']` 其後回 `[]` 之 Proxy(空條件分支須依複本);呼叫端物件不被改動)+ 時序(已關閉先於檢核;關閉進行中先於檢核;檢核途中被關閉仍為 invalid find;檢核先於讀取,以無法解碼之紀錄驗證;`useCache`;`delAll` 壞條件 reject 後立即 `close()` 不崩潰)+ 原型成員欄名(14 種條件 × {select, delAll} + 對照組)+ Date(原生,各運算子與邏輯位置,含完整 `{n,nDeleted,ok}`).
- 測試: `test/unit-find-whitelist.test.mjs`(286 案)、`test/tools/closeAfterReject.mjs` 之情境 `delAllBadFind`.單檔指令: `npx mocha --no-parallel test/unit-find-whitelist.test.mjs --timeout 180000`.
- 修前紅(對 HEAD 副本,方法見累積經驗「不動 src 而以修改版跑全套測試」,腳本 `tmp/runvariant.mjs`、`tmp/classify.mjs`、`tmp/reconcile.mjs`): 案例表 239 案(H19、H20 未對修前版執行,預期使修前版長時間占用)中,**判定紅(該拒收而接受,或命中集合不符,不看訊息格式)121 案** = 審計矩陣 lmdb 95 − 重判 3(F04、F05、F20 由應拒收改為應接受)+ 重判 1(H09 由應接受改為應拒收)+ 新增案 28(此數只看案例表,不含外審後增加之原型成員欄名等測試);**最終測試對 HEAD 之 mocha 層紅 186 案(共 284 案,未含 H19、H20)**,其餘為修前版雖 reject 但訊息非 `invalid find:`、事件不符,或原型成員欄名、複本、時序等新增測試.修後 286 全綠,全套 492(基準 206 + 286)全綠.
- 變異(`tmp/mutate.mjs`,25 項 + 基準 M00,皆於副本;跳過 H19、H20 以免變異版掛住; 含 select「改寫訊息但保留 `invalid find:` 前綴」,此項在僅驗前綴之原測試必存活,現由逐字比對抓到): select/delAll 各自「不檢核」「mingo 改用原物件」「檢核移到讀取之後」「檢核移到已關閉之前」「reject 時不發 error 事件」「空條件邊界改為 >1」「空條件改為無命中」「熱快取時改用原物件」「空條件判斷改讀原物件之 ownKeys」,select「改寫訊息」,delAll「判定反向」「檢核移回主 try 內」,及「原型成員欄名: 不啟用 null 原型檢視 / hasProtoName 恆假 / 不遞迴 `$and/$or`」,全數轉紅(最少僅 1 案抓到者: 檢核移到讀取之後、熱快取改用原物件、空條件判斷改讀 ownKeys、檢核移回主 try 內).
- 已知限制: ① 檢核與規則在 wsemi,wsemi 日後調整規則時本套件之案例表測試即為偵測器,不得為遷就而改測試;② H19(共享參照指數展開)、H20(`length` 為 4294967295 之 Proxy 陣列)兩案未對修前版執行;③ **shared 缺口(歸 wsemi,外審實測)**: `cvOrmFind` 對「原型被改為 null/`Object.prototype` 且帶自有可列舉鍵之內建物件」與「被 Proxy 包住者」仍接受(後者被當空條件而 delAll 刪光全表),錯誤路徑於存取器/描述子 trap 出錯時缺該欄名——本套件無從在接線層補救(接線層只能依 `cvOrmFind` 回傳之複本),已回報主控; ④ **值非物件之紀錄(他方以裸 lmdb 寫入之純量)**: mingo 之 `resolve` 對純量文件回傳純量本身,故任何欄名之等值條件(如 `{status:'x'}`)皆命中值為 `'x'` 之純量紀錄,select 回傳之、delAll 刪除之(select 與 delAll 一致; 修前即如此,屬 R-READ-03 已知限制「值非物件之紀錄」範疇,未統一);⑤ delAll 於檢核失敗時不重設快取(與 level、lowdb 一致;資料未變,快取仍有效).此為外審後之調整: 檢核原置於主 try 內,失敗後仍執行其後之 `_cache = null`.
- 變更紀錄: 2026-10-17 新增;修正前 `iseobj(find)` 為假者(非條件物件、僅 Symbol 鍵、條件在原型上)一律走全部分支,`select` 回全表、`delAll` 刪光全表;見〈破壞性變更紀錄〉.同日外審後修正: 原型成員欄名(規則 6)、檢核移出主 try(規則 1)、README 破壞性變更節之三處不實敘述(類別實例、`$in:[undefined]`、Date)與 `$ne:null`、陣列欄位、字串限制、`useCache` 預覽之說明.

## 〔條件(find)之支援範圍〕(主控 2026-10-16 依使用者交辦寫入;2026-10-17 白名單實作後更新)

- 系列盤點與處置原則:dspec `w-orm系列條件語法支援盤點.md`.
- 轉譯路徑(2026-10-17 起):入口先經 wsemi `cvOrmFind` 檢核(R-FIND-01),select 以 mingo 7.2.4 之 `new mingo.Query(fc).find(...)`、delAll 以同一複本 `fc` 之 `q.test(dt)` 逐筆判定(同一引擎、同一條件複本).
- 支援範圍(2026-10-17 起):**系列條件白名單**(〈系列條件白名單〉;細節與上限見 wsemi `cvOrmFind` 與規格 T11)——頂層未給/`undefined`/`{}` 為全部、欄位等值(純量)、`$eq $ne $gt $gte $lt $lte`、`$in $nin`、文件層 `$and $or`;mingo 運算子全集(`$not $nor $regex $options $exists $type $mod $elemMatch $size $all $expr $where` 等)自此**不再支援**(原支援範圍見〈破壞性變更紀錄〉).
- 不支援之處置:白名單外者由 `cvOrmFind` 於入口整批 reject(`invalid find: <原因> at [<路徑>]`),不再仰賴 mingo 之 `unknown query operator`.
- 語意:NULL 為 MongoDB 式(`{f:null}` 含缺欄;`$ne`、`$nin` 亦含 null 與缺欄之列;`$ne:null` 排除缺欄與 null);可攜寫法見 README.原 README 註解「mingo 不支援 regex」與 mingo 7.2.4 不符之文件錯誤已於 2026-10-17 更正為「系列條件白名單不支援 `$regex`」(`README.md`、`g-basic.mjs`).
- 已查證之限制:`$where`、`$function` 只接受 Function 物件(mingo 無 `new Function`/`eval`),經 JSON 傳入之條件不能執行程式碼——非缺陷.
- ~~待辦/系列議題:非物件之 find 視為無條件~~ 已於 2026-10-17 依〈delAll 與 find 之頂層語意〉B 裁示修正(傳了值卻不是條件物件者 reject).
- **非缺陷聲明**:本套件之支援範圍(運算子集合、NULL、`$regex`、大小寫之語意)屬設計.**不得**僅因「MongoDB 或其他 w-orm 套件支援」而視為缺陷、撰寫建議書或自行擴充;擴充或改變語意須主控同意(有更好之解法,並有全盤矩陣與第三方審佐證時才同意).
- **系列最低要求(違反者才屬缺陷)**:①同一 find 於 select 命中之數據即 delAll 刪除之數據;②不支援之運算子與無法轉譯之值必須 reject,不得靜默忽略、改變語意或擴大刪除範圍;③不得因條件清單恰為空或值為 `undefined` 而刪全表.

## 〔delAll 與 find 之頂層語意〕(主控 2026-10-16 依使用者裁示寫入;全系列規格)

- **`delAll()` 不給條件就是全刪;給條件才是部分刪除.**「不給條件」指:未傳 find、傳 `undefined`、或傳空物件 `{}`——三者皆為全部(select 亦同).
- **傳了值但不是條件物件者一律 reject**(使用者裁示 B):`null`、陣列、字串、數值、布林、函數、Date、RegExp、Map、Set、類別實例等,以整批性錯誤 reject,不得視同 `{}` 而全刪.適用於所有接受 find 之函數.
- 規格出處:dspec `w-orm系列條件語法支援盤點.md` 〈一之一〉.本條已於 2026-10-17 實作(R-FIND-01).

## 〔系列條件白名單〕(使用者 2026-10-17 裁示;主控寫入)

- 全文與定案細節在 dspec `w-orm系列條件語法支援盤點.md`〈一之三〉;本節為摘要,兩者不一致時以 dspec 為準.
- **只支援白名單,其他一律不支援(reject,整批性錯誤,不得靜默忽略)**:
  1. 頂層:未給、`undefined`、`{}` 為全部;其餘須為條件物件,否則 reject(〈delAll 與 find 之頂層語意〉).
  2. 欄位直接等值 `{欄: 純量}`,多欄隱含 AND.
  3. 欄位運算子 `$eq $ne $gt $gte $lt $lte`(純量)、`$in $nin`(純量陣列).
  4. 文件層 `$and`、`$or`(條件物件之陣列).
  5. 其餘(`$not $nor $regex $options $exists $where $expr $function $like $ilike $custom`、子查詢、欄位層 `$and/$or`、sequelize `Op` Symbol、函數值等)一律 reject.
- 純量型別、NULL 語意、空 `$in/$nin`、欄名文法、上限等細節由排程第 33 項審計提案、主控複審後定案,回寫 dspec 與本節.
- **delAll 之 JSDoc 須載明使用須知**(使用者 2026-10-17):不給條件(未給、`undefined`、`{}`)即刪除全部;傳非條件物件會 reject;白名單外運算子會 reject;delAll 須審慎使用、非必要不用.經 w-serv-webdata 資料通道呼叫者語意與本套件一致,不另加限制.
- 狀態:**已套(2026-10-17,第 33 項批 1;見 R-FIND-01)**.
