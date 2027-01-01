# 規則帳本:事件之派發、列之形狀、輸入之複製、快取之版次

本檔為規則帳本之分冊,索引見 `sgud/rule/rulebook.md`.各條於 2026-12-28 建立(ka1773;晚於 1.0.129).R-EVSEND-01、R-ROWSHAPE-01、R-OWNDATA-01 依 w-orm 系列統一規格 T3、T10,於 w-orm-lowdb、w-orm-level、w-orm-lmdb 一致;本檔之條目:R-EVSEND-01、R-ROWSHAPE-01、R-OWNDATA-01、R-FILEKEY-01.

盤點指令以 Grep 對 `src/WOrmLmdb.mjs` 執行,命中數為 2026-12-28 實跑.

## 共用之檔

`src/hasRows.mjs`、`src/copyBytes.mjs`、`src/hideAccessors.mjs`、`src/chkStoreOpt.mjs` 與其測試(`unit-hasrows`、`unit-copybytes`、`unit-hideaccessors`、`unit-chkstoreopt`、`test/tools/storeOptCases.mjs`)於 w-orm 系列各套件須逐位元組相同,清單與比對指令見統一規格 T15.1,行為見 T15.2～T15.5;檔內只引用統一規格之條號.

`src/copyRows.mjs`、`src/cloneRows.mjs`、`src/dropUndefined.mjs`,及測試 `unit-eventsend`、`unit-rowshape`、`unit-copyrows`、`unit-rowfuncs`、`unit-interfere`、`test/tools/eventSendScenario.mjs`、`test/tools/randOps.mjs` 於三套件逐字相同,改其一須同步另二者並以 `sha1sum` 核對;`test/tools/mkStore.mjs` 為各套件之建構接線,內容不同.

| 函數 | 行為 |
|---|---|
| `isRow(v)` | 是否為一列:一般物件、類別實例、無原型物件;是否為陣列只看 `Array.isArray`;內建型別(見 `isBuiltin`)不論有無欄位皆不是列;有自有可列舉字串鍵者不讀其標籤,沒有者須標籤為 `[object Object]` |
| `isBuiltin(v)` | 是否為內建型別之物件或其子類別之實例:先看內部槽(`Date`、`Map`、`Set`、`RegExp`、`Error`、包裝物件、位元組值、`Promise`、`arguments` 等),再看原型鏈上有無內建類別之原型(`Blob`、`File`、`URL` 等,不逐一列名);`EventTarget` 不計 |
| `hasRows(data)` | 是否有列(R-EMPTYROW-01);不可讀者回 `false`,由其後之可讀性檢核分辨 |
| `copyRows(data)` | 逐列各自複製(`cloneRows`)後遮蔽(`hideAccessors`),一律回傳陣列;不是一列之元素不複製、不讀取其成員,原樣留在批次內,惟位元組值照常複製 |
| `hideAccessors(rows, opt)` | 就地遮蔽複本各層繼承之存取器;原型鏈上有 `Proxy` 者與他領域之內建值改為本領域同類之原型(R-OWNDATA-01) |
| `copyBytes(v)`、`isUnreadable(v)` | 位元組值複製為獨立之一份,內容不能讀取者拋錯;是否不能讀取(R-OWNDATA-01 規則 7) |
| `chkRows(rows)` | 各元素皆為一列者回 `null`,否則回索引最小者之訊息 |
| `cloneRows(data, origins)` | 深層複製(R-ROWUNIT-01),位元組值經 `copyBytes`(R-VIEWBYTES-01);給予 `origins` 者記入所走訪之原物件 |

## R-EVSEND-01 `change`、`error` 經 wsemi `evEmit` 派發

**規則句**

1. 兩事件一律以 `evEmit(ee, <事件>, <引數陣列>, { funError })` 派發,不得直接呼叫 `ee.emit`.
2. 每個訂閱函數皆被呼叫;同步拋錯者與回傳之 Promise 被拒者各經 `funError` 輸出一次診斷,不影響操作之結果,不成為未處理之拒絕.
3. 診斷之標籤為 `change handler threw`、`error handler threw`,內容為 `mode`、`errType`(有代碼者另列 `errCode`),去向同 R-DIAG-01;原文只於 `logDetail` 或 `funLog` 交出.
4. `change` 之 `res` 為複本(R-EVENTRES-01);沒有訂閱函數者不複製、不輸出.`change` 於操作整批成功後發出,含 0 筆異動者,實際筆數看 `res`.
5. 訂閱函數不可為非 Promise 之 thenable 而期待其拒絕被處理:只處理原生 Promise.

**盤點指令**:`evEmit\(` 2(`emitChange`、`emitError` 各一);`ee\.emit\(` 0;`emitChange\(`、`emitError\(` 以外不得派發.

**測試**:`test/unit-eventsend.test.mjs`,於子行程執行 `test/tools/eventSendScenario.mjs` 並計數 `unhandledRejection` 為 0;涵蓋兩事件 × {同步拋錯、`async` 拒絕} × {單一、第一個拋錯而第二個照收、`once`} 與對照.

## R-ROWSHAPE-01 批次之元素須為物件

**規則句**

1. `insert`、`insertBulk`、`save` 之陣列內有元素不是一列(`isRow` 為假:`null`、`undefined`、數字、字串、布林、函數、陣列、內建型別及其子類別之實例)者,先於任何寫入整批拒絕,訊息為 `invalid data[<k>]: must be an object`,`k` 為索引最小者;`error` 事件恰一次,與 `autoGenPk` 無關.
2. 無數據之形態不變(R-EMPTYROW-01):`[]`、`[null]`、`[undefined]`、`['']`、`[NaN]`、`[[]]`(空陣列不看其標籤)、不在陣列內之 `{}` 與不是一列之值(含帶欄位之內建型別).
3. `del` 不整批拒絕:不是一列之元素不讀取其主鍵,該筆 `ok: 0`、`invalid id: not a string at [data[<k>].id]`,同批合法之列照刪;其上另掛之 `id` 不採用,讀取即拋錯者亦不使整批失敗.
4. 判定不得以 `Symbol.toStringTag` 分辨陣列:偽造標籤之物件為一列;帶自訂標籤之陣列仍為陣列,其元素讀取即拋錯者整批拒絕而不視為無數據(可讀性之檢核亦只看 `Array.isArray`).
5. 檢核之先後:複製 → 元素之形狀(`assertRows`)→ 主鍵與字串良構.

**盤點指令**:`assertRows\(data\)` 3(`insert`、`insertBulk`、`save` 之 Core 各一);`iseobj\(data|isearr\(data|isarr\(data` 0;`del` 之主鍵以 `isRow(v) ? get(v, 'id') : undefined` 讀取.

**測試**:`test/unit-rowshape.test.mjs`(接線)、`test/unit-hasrows.test.mjs`(`isRow`、`isBuiltin`、`hasRows` 之行為).

## R-OWNDATA-01 檢核與寫入皆不執行呼叫端之程式

**規則句**

1. 寫入入口之資料只於複製時讀取一次;複製後之檢核、主鍵判定、比對、序列化與事件皆只讀複本,且不經原型鏈執行存取器.
2. 作法為 `copyRows` 於複本之各層物件遮蔽繼承之存取器:以自有不可列舉之資料屬性蓋過,值為略過存取器後原型鏈上之第一個資料屬性(如 `Date` 之 `toJSON`),沒有者為 `undefined`;不改變自有可列舉之欄位與原型.遮蔽之鍵為可列舉之存取器,與 `id`、`constructor`、`toJSON`、`toISOString`、`valueOf`、`toString`、`Symbol.toPrimitive`、`Symbol.toStringTag`.原型鏈上有 `Proxy` 者無從遮蔽,原型改為本領域同類之原型(陣列、`Map`、`Set`、`Date`、位元組值),其餘為 `Object.prototype`.共用實作為 `src/hideAccessors.mjs`,本套件之鍵由 `src/copyRows.mjs` 之 `keys` 給予.
3. 重建物件者(`dropUndefined`、`viewsToBytes`)以 `newLike` 建立,帶上遮蔽用之屬性.
4. 不複製而仍為原物件者(不是一列之元素、`Error`、以存取器或唯讀屬性自訂標籤之物件)不得改動;以物件身分判定(`cloneRows` 之 `origins`),不得再讀取其標籤.
5. 他領域(vm、jest)之 `Date`、`Map`、`Set`、`ArrayBuffer`、`SharedArrayBuffer`、型別陣列、`DataView`,複本之原型改為本領域之同類,令其結果與本領域者相同.編碼器以 `instanceof` 與建構函數辨認型別,他領域之 `Date`、`Map`、`Set`、`ArrayBuffer`、`SharedArrayBuffer` 未換原型者存為空物件或字串.
6. 自有之存取器於複製時讀取一次,轉為資料屬性;原型上之資料屬性不存入,其字串仍受良構檢核(R-ORMSTR-01);原型上之方法 `toJSON` 照用.
7. 內容不能讀取之位元組值(緩衝區已分離,或縮小至容不下該檢視)整批拒絕,`invalid data: must be a readable value`;長度為 0 而可讀者照常複製.

**盤點指令**:`copyRows\(` 1;`cloneRows\(` 0(只由 `copyRows` 呼叫);`hideAccessors\(` 於 `src/copyRows.mjs` 1;`node test/tools/cmpShared.mjs <套件根> …`(w-orm-lmdb)離開碼 0;`chkOrmData\(` 1,其引數為複本.

**測試**:`test/unit-copyrows.test.mjs`(接線)、`test/unit-hideaccessors.test.mjs`、`test/unit-copybytes.test.mjs`(共用檔之行為);呼叫後改動輸入與訂閱函數隨機失敗之交錯見 `test/unit-interfere.test.mjs`.

**已知限制**

1. 規則 4 所列之物件與 `Map` 之鍵仍為呼叫端之物件:序列化時會讀取其成員,呼叫後之改動亦可能影響寫入之內容.
2. 複製時以賦值建立欄位:原型上有同名之 setter 者由其處理,只有 getter 者拋錯而整批拒絕(`invalid data: must be a readable value`);原型為 `Proxy` 者,其 `get` 陷阱於複製時會被以欄名呼叫.
3. 他領域之 `RegExp`、`Error` 不在規則 5 之內.

## R-FILEKEY-01 `useCache` 之快取以行程層之版次判定

**規則句**

1. 同一行程內對同一環境、同一資料表之任何寫入,不論由哪個實例(含 `path` 之不同寫法)進行,皆使各實例之快取失效:版次存於行程層,以資料表資料夾之真實路徑為鍵(模組層之 `realOf`,即 wsemi `fsRealPath`,與 `backup` 之目標判定共用;由系統解析:目錄連結之後接 `..` 者與實際開啟之資料夾一致),Windows 統一為小寫,每次寫入操作結束時加一;快取記有讀取前之版次,與現行版次不同者無效.
2. 他資料表之寫入不影響.
3. 他行程之寫入不在範圍,開啟 `useCache` 者可能讀得舊內容(README 已載).
4. 沒有依路徑之佇列:寫入之原子性由 LMDB 之寫交易保證(R-WRITE-01).

**盤點指令**:`dropCache\(\)` 6(五個寫入操作各一,另 `save` 逐筆插入後一);`getVer\(` 1(開啟環境之後);`realpathSync` 0(真實路徑只由 `realOf` 取得).

**測試**:`test/unit-filekey.test.mjs`.
