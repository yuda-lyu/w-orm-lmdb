# 規則帳本:輸入之列(列之單位、未給之欄、空列、空批、同批同主鍵、合併、二進位值)

本檔為規則帳本之分冊,索引見 `sgud/rule/rulebook.md`.七條規則皆於 2026-12-26 建立(晚於 1.0.123),前五條依 w-orm 系列統一規格之「2026-12-26 增訂」,w-orm 各套件一致;R-MERGETYPE-01 於 w-orm-lowdb、w-orm-level、w-orm-lmdb 一致;R-VIEWBYTES-01 為本套件之編碼器(msgpack)所需.

各節之盤點指令以 Grep 對 `src/WOrmLmdb.mjs` 執行,命中數為 2026-12-26 實跑.

## 入口對照(站點全集)

| 入口 | R-ROWUNIT-01 | R-UNDEF-01 | R-EMPTYROW-01 | R-EMPTYOPT-01 | R-SAMEPK-01 |
|---|---|---|---|---|---|
| `insert` | 套 | 套(`procWritable` 內去除) | 套 | 套(`option.returnList`;修改前已符) | 不套,只略過後者 |
| `insertBulk` | 套 | 套(`procWritable` 內去除) | 套 | 沒有選項 | 不套,整批 `reject` |
| `save` | 套 | 套(寫入前去除;內容相同之比對,`isSameStored`) | 套 | 套(`option.autoInsert`、`option.merge`) | 套(逐筆依序;修改前已符) |
| `del` | 不補主鍵,無此問題 | 不寫入 | 套 | 沒有選項 | 不寫入 |

R-MERGETYPE-01 只涉及 `save`,已套(預讀與寫交易內兩處);R-VIEWBYTES-01 於 `insert`、`insertBulk`、`save` 皆已套.`select`、`selectByPk`、`delAll`、`backup` 不收列,不在此表.

## 列處理函數

`src/cloneRows.mjs`、`src/hasRows.mjs`、`src/dropUndefined.mjs`、`src/mergeRow.mjs` 於 w-orm-lowdb、w-orm-level、w-orm-lmdb 檔名與內容相同,改其一須各套件同步;`src/viewsToBytes.mjs` 只有本套件需要.wsemi 尚無等價之函數.

| 函數 | 行為 |
|---|---|
| `cloneRows(data)` | 陣列逐元素各自深拷貝,其餘整個深拷貝;`cloneDeep` 沿用原參照之 `BigInt64Array`、`BigUint64Array`、`Float16Array` 另行複製;讀取拋錯者不攔截 |
| `hasRows(data)` | 有效物件、有效陣列、或唯一元素為物件之陣列為 `true`;讀取拋錯者為 `false` |
| `dropUndefined(value)` | 物件去除值為 `undefined` 之鍵、陣列之 `undefined` 與空位改 `null`、`Map` 去除該項、`Set` 之元素改 `null`,不論深度;不改寫輸入,無異動者回原參照 |
| `mergeRow(vv, vIn)` | 將輸入之列併入庫內之列而回傳新物件:兩值皆為一般物件或皆為陣列者往內合併,其餘取新值,新值為 `undefined` 者保留庫內之值;不改寫輸入 |
| `viewsToBytes(value)` | 型別陣列、`DataView`、`ArrayBuffer` 換為同一段記憶體之 `Buffer`,不論深度(物件、陣列、`Map` 之鍵與值、`Set`、`Error` 之 `cause`、`toJSON` 之回傳值),走訪之分派與編碼器一致;`Buffer`、`Uint8Array` 原樣;不改寫輸入,無異動者回原參照 |

## R-ROWUNIT-01 列以陣列之元素為單位

**規則句**

1. 同一物件於一批內出現多次而未帶主鍵者(`[row, row]`),各自補主鍵,為多列.帶主鍵者即同批同主鍵,依各函數既有之處置.
2. 同一物件既為某列、又為他列之欄值者,欄值不得被補上 `id`.
3. 作法為逐元素各自深拷貝(`cloneRows`):`cloneDeep` 對整個陣列只呼叫一次時,重複出現之物件於複本內仍為同一物件,`procPk` 寫入其一即改到其他.
4. 各元素置於陣列內複製(`cloneDeepWith([v], …)[0]`),不以 `v` 為頂層:後者對頂層之函數與 `Error` 回傳空物件,會被當成沒有主鍵之列而寫入.

**盤點指令**:`cloneRows\(data\)` 1(`cloneIn` 內);`let dc = cloneIn\(` 4;`cloneDeep\(` 3,皆為讀取側與事件(快取、回傳與事件之複本).新增會寫入呼叫端之列之入口,須經 `cloneRows`.

## R-UNDEF-01 寫入之值為 `undefined` 之欄視為未給

**規則句**

1. `insert`、`insertBulk`、`save` 不存入該鍵,不論深度;陣列內之 `undefined` 與空位保留位置而存為 `null`.編碼器(msgpack)會存入該鍵而讀回值為 `undefined` 之欄,故寫入前一律以 `toStored`(先 `dropUndefined`,再 `viewsToBytes`)處理:`insert`、`insertBulk` 於 `procWritable` 內(試編碼與寫入用同一份),`save` 於兩處 `client.put`.
2. `save` 既有之列保留庫內之值,且不計為變更.`merge` 對值為 `undefined` 之來源鍵(含陣列元素)保留目標既有之值,惟目標沒有該鍵時會留下值為 `undefined` 之鍵,使「內容相同」恆判為不同;故以 `isSameStored` 比對,兩側皆先經 `toStored`.
3. `option.merge` 為 `false` 者整筆覆寫:該鍵不留,庫內之值亦不保留(同其他未給之欄).
4. 不得於合併之前去除或改寫輸入:陣列之 `undefined` 先改為 `null` 再合併,會蓋掉庫內既有之元素.
5. 舊版已存入值為 `undefined` 之鍵之列不遷移:其餘內容相同者 `nModified: 0` 而不改寫,下一次實際寫入時去除.
6. `change` 事件之 `data` 為輸入之複本,值為 `undefined` 之鍵仍在其內.
7. 須清空欄位者由呼叫端給 `null`.

**盤點指令**:`dropUndefined\(` 1(`toStored` 內);`toStored\(` 4 列(`procWritable` 1、`isSameStored` 1、`save` 之 `client.put` 2);`isSameStored\(` 2(`save` 之預讀與寫交易內);`client\.put\(` 4,皆寫入經 `toStored` 者;`isEqual\(` 2 列,皆於 `isSameStored` 內.

## R-EMPTYROW-01 `[{}]` 為一列沒有主鍵之資料

**規則句**

1. 陣列之唯一元素為沒有自有可列舉欄位之物件者,處置與較長陣列內之同一元素相同,不視為無數據:
   - `insert`、`insertBulk`、`save`:`autoGenPk` 為 `true` 補主鍵後寫入,為 `false` 整批 `reject`(`can not <入口> by data[0] without valid id when autoGenPk is false`).
   - `del`:該筆 `ok: 0`,`invalid id: not a string at [data[0].id]`.
2. 其餘「無數據」之形態不變:不在陣列內之 `{}`、`[]`、`[null]`、`[undefined]`、`['']`、`[NaN]`、`[[]]`、只有一個空位之陣列、不是物件亦不是陣列者.
3. 判定集中於 `hasRows`,不得於四個入口各自判定.
4. `hasRows` 讀取時拋錯者回 `false`,由其後之可讀性檢核分辨不可讀與無數據.

**盤點指令**:`hasRows\(` 4,四入口各一;`iseobj\(data\)|isearr\(data\)` 0.

## R-EMPTYOPT-01 無數據時仍檢核選項

**規則句**

1. `insert`、`save` 之 `option` 讀取即拋錯者,不論有無數據一律整批 `reject`,訊息與事件同有數據時.
2. `save` 之讀取順序為先判定 `data`、再讀 `option`、再複製 `data`,`insert` 為先讀 `option`;兩者皆不可讀時各報先讀者.本規則不改此順序.
3. `save` 之作法:以 `bRows` 記下有無數據,無數據者略過複製,讀取 `option` 之後才回傳空陣列.

**盤點指令**:`if \(!bRows\)` 1(讀取 `option` 之後回傳);`!bRows &&` 1(無數據者之可讀性檢核).新增有選項之入口,無數據之回傳須在選項檢核之後.

## R-SAMEPK-01 `save` 同批同主鍵者以最後一筆為準

**規則句**:依輸入次序逐筆套用(`pmSeries`),最終內容以最後一筆為準,較後者未給之欄保留較前者所寫之值;逐筆結果各自回報,較後者與較前者寫入後之內容相同時 `nModified` 為 0.不得改為並行,亦不得先合併或去除重複.

## R-MERGETYPE-01 `save` 只在兩值同類時往內合併

**規則句**

1. `save` 更新既有之列時逐欄合併,不論深度:庫內值與新值皆為一般物件(原型為 `Object.prototype` 或 `null`)者依鍵、皆為陣列者依索引往內合併;其餘一律以新值整個取代,結果同該值單獨存入一列.
2. 新值為 `undefined` 者保留庫內之值(R-UNDEF-01).
3. 庫內之類別以讀回之形態為準:`Set`、`RegExp`、`Error` 讀回為陣列,新值為陣列時往內合併;`Date`、`Buffer`、`Map` 讀回為原類別,一律取代.
4. 判定集中於 `mergeRow`,不得以 `merge` 併入庫內之列:庫內為陣列而新值為一般物件時,`merge` 把鍵加在陣列上,該等鍵不會存入;庫內為陣列而新值為二進位值時,`merge` 逐元素混入舊陣列.

**盤點指令**:`mergeRow\(` 2(`save` 之預讀比對與寫交易內之合併);`merge\(` 3 列,皆於 `save` 取自有欄位與 `vIn` 處(其二為註解),不涉庫內之列.

**全表**:`test/unit-savetype.test.mjs` 之庫內 20 種 × 新值 20 種,各於頂層之欄、巢狀物件內、陣列內.

## R-VIEWBYTES-01 型別陣列與 `DataView` 以位元組存入

**規則句**

1. 型別陣列(`Buffer`、`Uint8Array` 以外)、`DataView`、`ArrayBuffer` 於編碼前換為同一段記憶體之位元組(`Buffer.from(v.buffer, v.byteOffset, v.byteLength)`),讀回為 `Buffer`,位元組數與內容與原值相同;不論深度.
2. `insert`、`insertBulk`、`save`(合併與 `merge: false`)寫入者與「內容相同」之比對皆用轉換後之值(`toStored`),同值再存 `nModified` 為 0.
3. 轉換後之 `Buffer` 與複本共用記憶體而不再複製,故複製輸入時各型別陣列皆須真正複製(`cloneRows`),呼叫後改動原值不影響存入者.
4. 主鍵取自轉換前之列:列之 `toJSON` 所回者可不含主鍵.
5. 轉換之走訪須與編碼器之分派一致;編碼器改版或開啟 `moreTypes`、`structuredClone` 等選項時須重新核對.
6. `SharedArrayBuffer`、`Blob` 由編碼器存為 `{}`,未轉換;逐型別之結果見 README〈Binary values〉.

**盤點指令**:`viewsToBytes\(` 1(`toStored` 內);`client\.put\(` 4,皆寫入經 `toStored` 者.

## 對應測試

| 檔 | 內容 |
|---|---|
| `test/unit-rowinput.test.mjs` | 133 案(對修改前 `src` 為 104 紅、29 綠):五條規則 × 各入口、`option.merge` 為 `false`、`Map` 與 `Set`、舊版所存含值為 `undefined` 之鍵之列、同時兩次 `save`、儲存內容另以 `lmdb` 直讀資料庫、事件、呼叫端物件不被改寫、無數據之其餘形態 |
| `test/unit-rowfuncs.test.mjs` | `cloneRows`、`hasRows`、`dropUndefined` 之行為 15 案;與另二套件之同名檔相同 |
| `test/unit-savetype.test.mjs` | 115 案(對修改前 `src` 為 91 紅、24 綠):R-MERGETYPE-01 全表與同批兩列、R-VIEWBYTES-01 之逐型別 × 入口 × 深度與直讀資料庫、`mergeRow` 與 `viewsToBytes` 之行為 |

**變異**:於副本對上列二檔與 `unit-save-merge` 逐點改回或改壞 39 項(四入口之判定與複製、寫入前之去除、`save` 之回傳時點與兩處比對、三個函數之各分支),全數轉紅.另對 R-MERGETYPE-01、R-VIEWBYTES-01 逐點改回或改壞 40 項,39 項轉紅;存活 1 項為等價(現值讀自資料庫,本已為位元組,比對時不再轉換亦同).

## 已知限制

1. 編碼器自行改變之值不在本規則:值為函數之欄存成值為 `undefined` 之鍵;帶 `toJSON` 之類別實例存其回傳值,回傳值內之 `undefined` 仍存入;`Set`、`RegExp`、`Error` 讀回為陣列.值為函數、`Set`、`RegExp`、`Error`、沒有 `toJSON` 之類別實例之欄,`save` 每次回 `nModified: 1`.既有行為.
2. `option` 可讀而 `option.autoInsert`、`option.merge` 之值本身不可讀(如已撤銷之 `Proxy`)者,不論有無數據皆視為非 `false` 而不拒絕(R-READABLE-01).既有行為;w-orm-lowdb、w-orm-level 亦不拒絕,w-orm-mongodb 拒絕.
3. `data` 為 `Array` 之子類別實例者,事件所收之 `data` 為一般陣列(修改前 `autoGenPk` 為 `false` 時為該子類別);結果與儲存內容不變.
4. 巢狀物件之處置隨後端而異:本套件預設為深層合併(限同類,R-MERGETYPE-01),庫內同名之巢狀鍵保留;w-orm-mongodb 以頂層之欄為單位整個取代,不保留.
