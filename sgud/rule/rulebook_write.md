# 規則帳本:寫入

本檔為 `rulebook.md` 之分冊(2026-12-30 起,只搬移),總說明與索引見該檔.內文之「本檔」「上節」「下表」等為拆分前之說法,所引之條號與節依索引找到所在之檔.

## R-ROWKEY-01 存入之列,其鍵與列內之 `id` 恆為一對一

- 狀態: 已套(2026-12-27,晚於 1.0.126;排程第 1684 項).
- 單一擁有者: `chkPkNew`(待寫入之主鍵)、`chkRowId`(待寫入之列)、`getValue`(以鍵讀取).
- 規則:
  1. **長 64 以上且含 U+0001～U+0004 之主鍵不得寫入**: 原因字串為 `string of 64 or more characters contains U+0001 to U+0004`,通道同其他無效主鍵(`insert`、`insertBulk` 整批 reject,`save` 該筆 `ok: 0`),先於任何寫入.依據: `ordered-binary` 於長 64(`0x40`)以上者不跳脫該些字元,可與較短之主鍵編碼為同一鍵;例 62 個 `a` 接 U+0001,與 62 個 `a` 接 U+0004、U+0001.單一主鍵是否真的相撞無從於寫入時得知,故整類拒絕.
  2. **讀取與刪除不套規則 1**: `selectByPk`、`del` 用 `chkPk`,令舊版所寫入者仍可讀取與刪除;惟 `getValue` 對含該些字元之主鍵另核對列內之 `id`,為他列者視為未命中,不得回傳或刪除他列.
  3. **實際存入之列須有自有之 `id` 且等於其鍵**: 不符者只來自 `toJSON` 之回傳值(`insert`、`insertBulk` 之類別實例,與三個寫入函數之自有 `toJSON` 函數且自有 `constructor` 欄之物件).訊息 `can not <入口> by data[k] whose toJSON does not keep the id`;`insert`、`insertBulk` 整批 reject 且不寫入任何一筆,`save` 該筆 `ok: 0` 而原列不變.
  4. **檢查者即寫入者**: `toJSON` 每列只呼叫一次以取得待寫入之列,`chkRowId` 檢查之物件即交給 `client.put` 者;不得另行呼叫 `toStored` 再檢查(兩次之回傳值可不同). 是否為一列以 `isRow` 判定(統一規格 T15),`toJSON` 回傳帶自訂標籤之物件而有自有之 `id` 者照收. `save` 之 `procBlob` 於寫入前另呼叫一次,只為判定有無 `Blob`(R-VIEWBYTES-01 規則 6),其結果不寫入(2026-12-31 前為一至二次);其後於寫交易內取一次(`row`),與現值之比對(`isSameStored` 之第三引數)與寫入皆用它.列自有 `toJSON` 函數者不走快速路徑(預讀後即比對),免得多呼叫一次(2027-01-01,排程第 2107 項;改前連同比對共三至五次,輸出每次不同者,比對與寫入非同一份).欄位值為帶 `toJSON` 之類別實例者,快速路徑照走,交易內同樣只取一次.
- 已知限制: 舊版已寫入之長主鍵之列,與其編碼相同之較短主鍵 `save` 或 `insert` 時仍視為已存在;清除該列後即無此情形.他方直接寫入之列不在本規則.
- 盤點指令: Grep `src/WOrmLmdb.mjs` 搜 `chkPkNew\(|chkRowId\(|hasCtl\(`,預期 `chkPkNew(` 呼叫 1(`getWellFormedMsg`)、`chkRowId(` 呼叫 3(`procWritable`、`save` 之更新與插入)、`hasCtl(` 呼叫 2(`chkPkNew`、`getValue`);`client\.put\(` 4 處皆寫入經 `chkRowId` 者.
- 測試: `test/unit-find-bypk.test.mjs`(`toJSON` 之回傳值 9 種 × 三個寫入函數 × 兩種物件;長主鍵 12 種 × 三個寫入函數;較短者與含他種控制字元者照常之對照;同鍵之 `selectByPk`、`del`;舊列之讀取與清除).改前 8 案為紅.`toJSON` 之執行次數與每次輸出不同之 8 案(2027-01-01),改前 5 案為紅.

## R-EVENT-01 事件不得改變回傳結果,整批 reject 者不發逐筆事件

- 狀態: 已套(2026-10-12).
- 單一擁有者: `emitChange`(`:220`)、`emitError`.2026-12-28 起兩者皆經 wsemi `evEmit` 派發(R-EVSEND-01).
- 規則:
  1. emitChange 於有 change 訂閱者時傳入 `cloneDeep(res)`(T10.1 第 4 條);無訂閱者不 emit.
  2. save、del 之逐筆事件(save 之 insert change、逐筆 error)緩存於 `evs`(`:906`、`:915`、`:1065`),整批定案後於整批 change 之前依序發出(`:935`、`:1085`),整批 reject 者不發出(T10.1 第 1 條、T10.2).既有順序(逐筆先於整批)不變.
  3. 寫交易失敗之筆不發 insert 事件: 逐筆 catch 內 `inserted = false`(`:885`).
  4. 每處 emit 皆 try/catch(既有).
- 測試: `test/unit-event.test.mjs` 15~18(訂閱者改寫 res);`test/unit-closed.test.mjs` closing 20(整批 reject 不發逐筆 error).規則 3 無永久測試(讀碼保證;`client` 為閉包變數,注入 commit 失敗須模組替換;sol 之故障注入證據原見 `tmp/review/sol/advanced-plan.jsonl:10-11`(暫存); **2026-10-17 該 `tmp/review/sol/` 已被本輪外審審查包建置程序(`fs.rmSync` 重建同名夾)覆寫而遺失**,規則 3 之結論保留,證據如需引用須重做).
- 變更紀錄: 2026-10-12.

## R-WRITE-01 單一程序內之寫入原子性

- 單一擁有者: insert(`ifNoExists`)、insertBulk(`childTransaction`)、save(`transaction`)、del(`client.del(id, IF_EXISTS)`)、delAll(`childTransaction`,見 R-DELALL-01).
- 規則:
  1. 「檢查是否存在」與「寫入」於同一寫交易內完成.
  2. 回調須為同步函數,`client.put`/`client.get` 須直接在回調內,不得置於 await 之後.
  3. insertBulk 須用 `childTransaction`(非同步 transaction 中止時不回滾);存在判定用 `client.doesExist`(`:1005`,鍵層不解碼,與 insert 一致;2026-10-12 前以 get 判定而會解碼).
  4. save 之快速路徑只用於判斷是否略過寫入;其正確性以 R-READ-01 為前提.
  5. **insert 一次呼叫之全部條件寫入須於同一事件迴圈送出**(`Promise.all(map(…))`,`:900`),不得逐筆 `await`: lmdb-js 把同一事件迴圈送出者併為一個交易,故整批全部寫入或全部不寫,讀取者不會見到部分;改為逐筆 `await` 即逐筆提交.
  6. **del 以 `client.del(id, IF_EXISTS)` 刪除,依其回傳決定 `nDeleted`**(2026-12-24): 預讀命中只代表讀取當下存在.不帶第二引數之 `client.del(id)` 不論有無刪到恆解為 `true`,不可用以回報;同時刪同一筆者恰一方 `nDeleted: 1`,其餘 `{ n: 0, nDeleted: 0, ok: 1 }`.
- 已知限制: 跨程序「同時」寫入不保證(README:24-40);使用端須自行序列化寫入.
- 測試: `test/unit-insert.test.mjs`、`test/unit-save.test.mjs`、`test/unit-insertbulk.test.mjs`、`test/unit-readerror.test.mjs` 9、10;規則 5 為 `unit-insert` 之「一次 5000 筆,期間由另一實例反覆讀取只見 0 或 5000」(改為逐筆 `await` 之變異轉紅);規則 6 為 `unit-del` 之 `del concurrency` 4 案(拿掉 `IF_EXISTS` 之變異轉紅).
- 變更紀錄: 2026-10-12 insertBulk 改 doesExist;2026-12-24 增規則 5(原即如此,補規則與測試)、6(修正前兩個同時之 del 刪同一筆 30/30 皆回 `nDeleted: 1`,同一實例與兩個實例皆然).

## R-WRITE-02 寫入之整批性錯誤於任何寫入之前檢出

- 狀態: 已套(2026-10-14,主控裁示 D1(b)、D2、D3).
- 單一擁有者: `procPk`(`:534`,各列須為物件)、`procWritable`(`:623`,鍵長與可編碼性)、`keyFits`(`:606`,鍵長判定,與 R-READ-03 共用).
- 規則:
  1. insert、insertBulk、save 之各列須為物件(wsemi `isobj`,即 `[object Object]`,類別實例亦屬之),否則整批 reject `can not <fn> by data[k] which is not an object`;於 procPk 內、補值之前檢查.陣列、Date、Map、Set 可被編碼,但掛於其上之 id 屬性會遺失,寫成無 id 之紀錄後 selectByPk、del 無從命中、delAll 拋錯.
  2. insert、insertBulk 於任何寫入呼叫之前以 `procWritable` 逐列檢查: 主鍵經 `keyFits`(以 lmdb 公開匯出之 `keyValueToBuffer` 量編碼後位元組數,不超過 `client.maxKeySize`;量測拋錯即視為超長);值先經 `toStored`(去除值為 `undefined` 之欄,R-UNDEF-01;型別陣列與 `DataView` 換為位元組,R-VIEWBYTES-01),再以 `client.encoder.encode` 試編碼,其後之寫入用同一份(`procWritable` 之回傳).任一列不可寫即整批 reject,訊息為 `can not <fn> by data[k], <原訊息>`: 鍵超長者原訊息同 lmdb 之 `Key size is larger than the maximum key size (1978)`,值不可編碼者為編碼器之原訊息.
  3. 理由: insert 於同一同步迴圈排入各列之條件寫入,寫入呼叫內同步拋錯時,其前已排入者仍於其後提交(部分寫入,且 reject 當下與下一個 check 階段皆不可見);壞鍵為本實例自上一個 check 階段起之第一筆寫入時,另留下 lmdb-js 之孤兒批次,reject 後立即 close 使行程崩潰(累積經驗「lmdb-js 之孤兒批次」).insertBulk 雖由 childTransaction 回滾而全無寫入,仍經 procWritable 以統一訊息.
  4. save 之單列鍵超長、值不可編碼維持該筆 ok:0(規格 T4 第 65 行「錯誤只影響該筆資料者為前者」,前者即該筆失敗);其讀取判定依 R-READ-03.
  5. insert、insertBulk、save、del 之資料複製(`cloneRows(data)`,逐列 `cloneDeep`;2026-11-20 起集中於 `cloneIn`,於主 try 之前): 無法複製之輸入(過深巢狀、取值拋錯之 getter)屬整批性錯誤,error 事件先於 reject(規格 T10.3);其通道與訊息見 R-READABLE-01 規則 7(固定詞彙 `invalid data: must be a readable value`、`data` 為 `null`).
  6. 交易外之 lmdb 寫入呼叫,其鍵不得於寫入呼叫內才被發現不合法: insert 經 procWritable;del 只刪 getValue 已查得之鍵;delAll 依資料庫實際鍵(R-DELALL-01 規則 2).
- 盤點指令: Grep `src/WOrmLmdb.mjs` 搜 `client\.(put|del|remove|ifNoExists|ifVersion|transaction|childTransaction|transactionSync|putSync|removeSync|batch|drop|clear\w*)\(` 與 `cloneRows\(data\)|procPk\(|procWritable\(`.
- 站點全集與判準(2026-10-14;2026-12-24 依盤點指令重取,寫入呼叫共 10 處): insert 之 `ifNoExists`(`:902`)、`put`(`:903`): 交易外,已套(procWritable,`:892`);insertBulk 之 `childTransaction`(`:1039`)、`put`(`:1045`): 交易內,已套(procWritable,`:1030`,訊息一致);save 之 `transaction`(`:1236`)、`put`×2(`:1273`、`:1283`): 交易內,刻意不套 procWritable(逐筆語義,規則 4);del 之 `client.del`(`:1493`,本套件僅此 1 處): 鍵由 getValue 查得,不適用;delAll 之 `childTransaction`(`:1661`)、`client.remove`(`:1675`): 交易內,鍵取自 getRange(`:1640`),不適用;`cloneRows(data)` 1 處(`cloneIn` 內 `:506`,由四個寫入函數呼叫): 已套(於主 try 之前,見規則 5).
- 測試: `test/unit-writeerror.test.mjs`(insert、insertBulk 之 7 類壞列×位置、元素非物件、save 逐筆、鍵長邊界、訊息格式、cloneDeep 事件順序、子程序之 reject 後立即 close);子程序工具 `test/tools/closeAfterReject.mjs`.
- 變更紀錄: 2026-10-14;修正前實測(探測腳本 `tmp/run01-probe/`,暫存): insert 壞列居中/末者其前之列於 reject 後提交(40 案中 20 案);壞鍵居首而 reject 後立即 close 之行程崩潰(insert 7 情境、delAll 1 情境,各 3/3);陣列、Date、Map、Set 元素寫成無 id 紀錄(12 案);cloneDeep 失敗不發 error 事件(5 案).

## R-SAVE-01 save 之 `option.merge`:整筆覆寫於同一寫交易內完成,不經刪除

- 狀態: 已套(2026-10-18,來源: 主控 `建議w-orm-lmdb修正.md`,w-data-pipeline 之 `openCollection.replace` 以「先刪再插」整筆取代而非原子).
- 單一擁有者: `save`(`:1115`)內 `merge` 之判定 `isOverwrite`(宣告 `:1135`,取值於入口階段經 `getOptBol`,見 R-READABLE-01 規則 6)、只含自有可列舉欄位之淺複本 `vo`(`:1196`,規則 10)、快速路徑之比對(`:1218`)、`client.transaction` 回調內之寫入內容 `vm`(與快速路徑共用 `getNew`:覆寫為 `vo`,否則為 `{ ...現值, ...vIn }`,即有給之欄整個取代、未給之欄保留,R-MERGETYPE-01)與其後共用之 `isSameStored(vm, vv)`/ `client.put(v.id, toStored(vm))`.不新增函數.
- 規則:
  1. **介面**: `save(data, option)` 之 `option.merge`(布林,預設 `true` = 有給之欄整個取代、未給之欄保留,R-MERGETYPE-01).**僅嚴格等於 `false` 者啟用整筆覆寫**,未給、`undefined`、`true` 及其他值(`null`、`0`、`'false'` 等)一律同預設.`autoInsert` 之判定方式相同(2026-12-24 起,全族一致): 僅嚴格等於 `false` 者不插入,其餘(含 `null`、`0`、`''`、`NaN`)一律用預設 `true`.兩者之值本身不可讀者(已撤銷之 Proxy 等)整批拒絕 `invalid option.<鍵>: must be a readable value`,`error` 事件恰一次(2026-12-27 起,`getOptBol`,同 w-orm-mongodb).**取值於主 `try` 內**(2026-10-18 外審 sol R3): 選項取值拋錯(getter、Proxy)屬整批性錯誤,依 T10.3 先 `emitError` 恰一次再 reject、不寫入、不發 `change`;`autoInsert` 之取值仍在 `try` 外(既有行為,拋錯時 reject 而無 error 事件;範圍外,未改).
  2. **語意(merge:false)**: 各筆於**同一 LMDB 寫交易**(`client.transaction`,與合併路徑同一個回調)內以新記錄整筆 `client.put(v.id, vm)`(`vm` 即 `vo`)覆寫;存入者恰為該筆輸入(經 `procPk` 之複本與補值,與外部脫勾)之內容,舊記錄不在新記錄之鍵一律不保留,陣列欄位整筆替換,巢狀物件不遞迴合併.**不經 `client.remove`/`client.del`**,無「刪後插前」之空窗;回調須為同步函數,`client.get`/`client.put` 直接在回調內(R-WRITE-01 規則 2).
  3. **「內容相同」之判定基準隨 `merge` 而異**(規格 save 一節「合併後比對」之對應): 預設 = 以有給之欄取代後之列與現值相同;覆寫 = **待寫入物件與現值相同**(`isEqual(現值, 待寫入物件)`).相同者不寫入,`{ n:1, nInserted:0, nModified:0, ok:1 }`;不同(含僅少了鍵)者寫入,`nModified:1`.快速路徑(交易外預讀)同依此基準: 覆寫時 `isSameStored(vo, vp)` 才略過(2026-12-26 起,`isEqual` 之兩側皆先經 `toStored`,R-UNDEF-01、R-VIEWBYTES-01);不得沿用保留未給之欄之比對,否則輸入為現值之子集(刪鍵)時被誤判為無須寫入而刪不了鍵.
  4. **與 `autoInsert` 之組合**: 原無數據(查無、值非物件、主鍵超過鍵長上限,依 R-READ-03)時,覆寫與合併相同: `autoInsert` 為 `true`(預設)則 `put` 插入,`{ n:1, nInserted:1, nModified:0, ok:1 }` 且發 `insert` 事件;為 `false` 則不寫入,`{ n:0, nInserted:0, nModified:0, ok:1 }`.`autoInsert` 對「已存在」之筆無影響.
  5. **逐筆結果與事件同現行 save**: 回傳與輸入等長保序,各筆 `{ n, nInserted, nModified, ok }`(失敗者另附 `err`);單筆失敗(值無法序列化等)該筆 `ok:0` + `err`、`n:1`,不 reject,另發逐筆 `error` 事件;整批性錯誤(元素非物件、`autoGenPk:false` 缺 id、已關閉、過程中被 close、cloneDeep 失敗)之時序與合併路徑相同(逐筆事件緩存於 `evs`,整批 reject 者不發出,R-EVENT-01);`change('save', data, res)` 整批一次;覆寫既有筆不發 `insert` 事件(同合併路徑之更新);寫入後 `_cache = null`.
  6. **失敗不丟舊記錄**: 值無法編碼等使 `client.put` 於回調內拋錯時,寫交易整個中止,原記錄原樣保留(因無獨立之刪除步驟);`merge:false` 不得為此另行引入 `procWritable` 預檢(R-WRITE-02 規則 4: save 單列失敗維持該筆 `ok:0`).
  7. 同批內同 id 多筆: 依輸入順序逐筆套用(`pmSeries`),`merge:false` 下最後一筆之內容即終值;`merge:true` 與 `merge:false` 可混用於不同呼叫,不可混用於同一呼叫(`option` 為整批設定).
  8. **「存入者恰為輸入」之範圍**: 指輸入經 LMDB 編碼器(msgpack)往返後之結果,型別與欄名之保真範圍同 `insert` 與預設 `save`(`Set` 讀回為陣列、RegExp 讀回字串陣列、自有欄名 `__proto__` 與 `__proto_` 併為一鍵、負零讀回正零、稀疏陣列之空位為 `null`、型別陣列與 `DataView` 讀回為位元組相同之 `Buffer`〔2026-12-26 起,R-VIEWBYTES-01〕),且值為 `undefined` 之欄不存入(2026-12-26 起,R-UNDEF-01);不另行保證任意 JavaScript 輸入無損.與外部脫勾由 `cloneDeep` 達成,其不複製 `Map` 之物件鍵(共用外部參照).
  9. **相同判定以存入後讀回之內容比對**(2026-12-27,原用 lodash `isEqual`): 兩路徑共用 `isSameStored`,見 `rulebook_row.md` R-SAMESTORED-01.
  10. **比對、合併、寫入一律只用自有可列舉欄位**(2026-12-24,排程第 1518 項): 逐筆於良構檢核通過後取 `vo = { ...v }`,其後不再以 `v` 參與比對、合併或寫入(`v.id` 除外).直接用 `v` 之後果: `isEqual` 對建構函數不同者恆判不同,使相同內容之類別實例重寫;編碼器對帶 `toJSON`(含原型上者)之物件改存其回傳值,使插入與更新所存不同.只處理最外層,巢狀之類別實例本即不併入其原型欄位.入口檢核仍讀原型欄位並拒絕其不良構之值.
- 盤點指令: Grep `src/WOrmLmdb.mjs` 搜 `isOverwrite|getNew\(|merge\(|client\.put\(|client\.(remove|del)\(`.預期(2026-12-26 實測,去除註解): `isOverwrite` 宣告 1、取值 1(入口階段)、使用 2(`getNew` 內與交易內之再檢核);`getNew(` 2(快速路徑、交易內);`merge(` 0;save 內 `client.put(` 2 處(更新,兩種 `merge` 共用 `vm`;插入,寫 `vo`);save 內 `client.remove`/`client.del` 0 處(`client.del` 僅在 del,`client.remove` 僅在 delAll).
- 站點全集與判準: 快速路徑比對(已套,經 `getNew`)、交易內存在分支之寫入內容(已套,經 `getNew`)與其後之相同判定(兩種 `merge` 共用,以 `vm` 比對)、交易內不存在分支之插入(`autoInsert`,兩種 `merge` 共用,已套);結果 `rest` 組裝、事件緩存、`_cache` 重設兩種 `merge` 共用,不分支.
- 軸(測試輸入空間): `merge`(未給/true/false/非布林值)× 現值(不存在/存在,且存在時與輸入之關係: 輸入缺舊鍵、輸入多新鍵、陣列欄位縮短/改變/置空、巢狀物件縮減、完全相同、僅 id)× `autoInsert`(未給/true/false)× 批次形狀(單物件/陣列/同批同 id/存在與不存在混合/保序)× 失敗(值不可編碼居首/居中/居末、鍵超長)× 整批性錯誤(元素非物件、autoGenPk:false 缺 id、已關閉)× 事件(有/無訂閱者、insert/save/error 次序、逐筆事件於整批定案後才發出)× `option` 本身(null/字串/數字/布林/陣列、取值拋錯或回 false 之 getter)× 輸入隔離(呼叫後 await 前修改輸入、無 id 輸入不被補 id)× `useCache` × 併發(同 id 多個整筆覆寫、相同覆寫、覆寫期間讀取者始終見到完整記錄).
- 測試: `test/unit-save-merge.test.mjs`(65 案: merge:false 覆寫 10、內容相同判定 3+鎖定 14[含 option 本身 5]、autoInsert 組合 8、失敗保留原記錄 5、整批性錯誤 ×2 種 option 各 4、事件 4、事件時機與選項取值 3、輸入隔離 3、useCache 1、原子性/併發 5、內容相同者不開寫交易 1[以 `test/tools/withWriteLock.mjs` 由他程序持有寫入鎖,一般物件與類別實例 × `merge` 2 皆於釋放前回傳]).單檔指令: `npx mocha --no-parallel test/unit-save-merge.test.mjs --timeout 180000`.預設路徑(未給 `merge`)之既有行為由 `test/unit-save.test.mjs` 等既有測試與本檔之 `[lock]` 案鎖定(修前即綠).
- 修前紅(對 HEAD 之 src 副本,腳本 `tmp/run04-mutate.mjs head`,同時跑本檔與 `unit-save.test.mjs` 共 78 案,2026-10-18 最終版測試): 紅 23、綠 55;紅者為 merge:false 之新行為案(含「`option.merge` 為 getter 回 false 時須覆寫」),綠者為鎖定案(預設合併、非布林值與非物件 option 視同合併、整批性錯誤、失敗保留原記錄[修前 merge 被忽略,Symbol 值同樣使 put 失敗而原記錄在]、事件形狀與時機、輸入隔離等).
- 變異(`FULL=1 node tmp/run04-mutate.mjs mutants`,皆於副本,對**全套 555 案**,2026-10-18 最終版): M01 `merge:false` 仍合併(紅 22)、M02 忽略 merge 選項(紅 23)、M03 先刪後插[交易外 `client.remove` 再交易](紅 23,含「失敗保留原記錄」兩案與「並行讀者不見缺漏」案)、M04 覆寫時忽略 autoInsert(紅 4)、M05 快速路徑沿用合併基準(紅 4)、M06 覆寫恆寫入不比對(紅 1,需「5 個併發相同覆寫僅一筆 nModified:1」案才抓到——快速路徑會先擋下串行之相同輸入)、M07 merge 改真假值判定(紅 4)、M08 覆寫改淺合併(紅 19)、M10 save 不 `cloneDeep`(紅 4,外審 sol 實跑存活後補「輸入隔離」案)、M11 逐筆事件提前發出(紅 1,既有全套原即抓不到,外審 sol 發現,補「事件時機」案)、M12 option 為 null 時 throw(紅 1,原「option is null」案名實不符,補真正傳 null 之案)、M13 `merge` 取值移出 try(紅 1)、M14 取值於 try 內但不發 error 事件(紅 1)全數轉紅;M09 對照組(不變更)全綠 555.
- 已知限制: 跨程序「同時」寫入不保證(同 R-WRITE-01);`merge:false` 僅 w-orm-lmdb 提供,其他後端未要求(規格 save 一節已載明);原列 `isEqual` 之兩項限制(`Map` 之鍵值互換與陣列次序、自有鍵 `__wrapped__`)已由 R-SAMESTORED-01 解決;**原型上帶 `toJSON` 之類別實例**: `save` 存自有欄位(規則 10),`insert`、`insertBulk` 仍存 `toJSON` 之回傳值,兩者不同(2026-12-24 實測;修正前 `save` 之插入同 `insert`、更新則存自有欄位,同一函數兩種結果).原列「類別實例於 `merge:false` 下相同內容仍寫入且 `nModified:1`」已由規則 10 解決.
- 變更紀錄: 2026-10-18 新增;修正前呼叫端(w-data-pipeline `openCollection.replace`)須以 `del` 再 `insert` 兩次獨立寫入整筆取代,刪後插前失敗則原記錄消失、刪後插前他方插入同 id 則本次寫入無聲遺失.2026-12-24 增規則 10、`autoInsert` 改僅嚴格 `false` 關閉;測試為 `unit-pk-own` 6 案(更新既有列 4、`toJSON` 2)、`unit-save-merge` 2 案(5 個併發之類別實例相同覆寫、內容相同者不開寫交易)、`unit-readable` 48 案(`autoInsert` 12 種值 × `merge` 2 × 主鍵存在與否).
