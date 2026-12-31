# 規則帳本:輸入之列(列之單位、未給之欄、空列、空批、同批同主鍵、合併、二進位值)

本檔為規則帳本之分冊,索引見 `sgud/rule/rulebook.md`.前七條規則皆於 2026-12-26 建立(晚於 1.0.123);R-MERGETYPE-01 改寫、R-VIEWBYTES-01 增訂 `SharedArrayBuffer` 與 `Blob` 於同日(晚於 1.0.124).前五條依 w-orm 系列統一規格之「2026-12-26 增訂」,w-orm 各套件一致;R-MERGETYPE-01 依同規格〈save〉節之「給了之欄整個取代」,w-orm 各套件一致;R-VIEWBYTES-01 為本套件之編碼器(msgpack)所需.R-SAMESTORED-01 於 2026-12-27 建立(晚於 1.0.124).

各節之盤點指令以 Grep 對 `src/WOrmLmdb.mjs` 執行,命中數為 2026-12-26 實跑.

## 入口對照(站點全集)

| 入口 | R-ROWUNIT-01 | R-UNDEF-01 | R-EMPTYROW-01 | R-EMPTYOPT-01 | R-SAMEPK-01 |
|---|---|---|---|---|---|
| `insert` | 套 | 套(`procWritable` 內去除) | 套 | 套(`option.returnList`;修改前已符) | 不套,只略過後者 |
| `insertBulk` | 套 | 套(`procWritable` 內去除) | 套 | 沒有選項 | 不套,整批 `reject` |
| `save` | 套 | 套(寫入前去除;內容相同之比對,`isSameStored`) | 套 | 套(`option.autoInsert`、`option.merge`) | 套(逐筆依序;修改前已符) |
| `del` | 不補主鍵,無此問題 | 不寫入 | 套 | 沒有選項 | 不寫入 |

R-MERGETYPE-01 只涉及 `save`,已套(預讀與寫交易內共用 `getNew`);R-VIEWBYTES-01 於 `insert`、`insertBulk`、`save` 皆已套.`select`、`selectByPk`、`delAll`、`backup` 不收列,不在此表.

## 列處理函數

`src/hasRows.mjs`、`src/copyBytes.mjs`(另 `src/hideAccessors.mjs`、`src/chkStoreOpt.mjs`)於 w-orm 系列各套件逐位元組相同(統一規格 T15);`src/cloneRows.mjs`、`src/dropUndefined.mjs` 於 w-orm-lowdb、w-orm-level、w-orm-lmdb 檔名與內容相同,改其一須各套件同步;`src/viewsToBytes.mjs` 只有本套件需要.位元組值之複製在 `src/copyBytes.mjs`,以 wsemi 之 `cloneData` 為之.

| 函數 | 行為 |
|---|---|
| `cloneRows(data, origins)` | 給予 `origins` 者記入所走訪之原物件;寫入入口經 `copyRows` 呼叫(R-OWNDATA-01);陣列逐元素各自深拷貝,其餘整個深拷貝;位元組值經 `copyBytes` 複製(只含所指之一段),內容不能讀取者拋錯而整批拒絕;讀取拋錯者不攔截 |
| `hasRows(data)`、`isRow(v)` | 是否有列、是否為一列(R-ROWSHAPE-01);`hasRows` 讀取拋錯者為 `false` |
| `dropUndefined(value)` | 物件去除值為 `undefined` 之鍵、陣列之 `undefined` 與空位改 `null`、`Map` 去除該項、`Set` 之元素改 `null`,不論深度;不改寫輸入,無異動者回原參照 |
| `viewsToBytes(value)` | 型別陣列、`DataView`、`ArrayBuffer`、`SharedArrayBuffer` 換為同一段記憶體之 `Buffer`,遇 `Blob` 拋出 `errBlob`(同檔匯出之固定物件,以全等辨認),不論深度(物件、陣列、`Map` 之鍵與值、`Set`、`Error` 之 `cause`、`toJSON` 之回傳值),走訪之分派與編碼器一致;`Buffer`、`Uint8Array` 原樣;不改寫輸入,無異動者回原參照 |

## R-ROWUNIT-01 列以陣列之元素為單位

**規則句**

1. 同一物件於一批內出現多次而未帶主鍵者(`[row, row]`),各自補主鍵,為多列.帶主鍵者即同批同主鍵,依各函數既有之處置.
2. 同一物件既為某列、又為他列之欄值者,欄值不得被補上 `id`.
3. 作法為逐元素各自深拷貝(`cloneRows`):`cloneDeep` 對整個陣列只呼叫一次時,重複出現之物件於複本內仍為同一物件,`procPk` 寫入其一即改到其他.
4. 各元素置於陣列內複製(`cloneDeepWith([v], …)[0]`),不以 `v` 為頂層:後者對頂層之函數與 `Error` 回傳空物件,會被當成沒有主鍵之列而寫入.

**盤點指令**:`copyRows\(data\)` 1(`cloneIn` 內,其內呼叫 `cloneRows`);`let dc = cloneIn\(` 4;`cloneDeep\(` 1,為事件之複本;`cloneData\(` 2,為快取交出時之複本(`getData`).新增會寫入呼叫端之列之入口,須經 `copyRows`.

## R-UNDEF-01 寫入之值為 `undefined` 之欄視為未給

**規則句**

1. `insert`、`insertBulk`、`save` 不存入該鍵,不論深度;陣列內之 `undefined` 與空位保留位置而存為 `null`.編碼器(msgpack)會存入該鍵而讀回值為 `undefined` 之欄,故寫入前一律以 `toStored`(先 `dropUndefined`,再 `viewsToBytes`)處理:`insert`、`insertBulk` 於 `procWritable` 內(試編碼與寫入用同一份),`save` 於兩處 `client.put`.
2. `save` 既有之列,最外層之欄值為 `undefined` 者保留庫內之值,且不計為變更(`vIn` 先去除該等鍵).給了之欄其值內之 `undefined` 依規則 1 處置,庫內同名之巢狀鍵或陣列元素不保留(R-MERGETYPE-01).
3. `option.merge` 為 `false` 者整筆覆寫:該鍵不留,庫內之值亦不保留(同其他未給之欄).
4. 「內容相同」以 `isSameStored` 比對(R-SAMESTORED-01),兩側皆經 `toStored`:新值內可含值為 `undefined` 之鍵,不去除則恆判為不同.
5. 舊版已存入值為 `undefined` 之鍵之列不遷移:其餘內容相同者 `nModified: 0` 而不改寫,下一次實際寫入時去除.
6. `change` 事件之 `data` 為輸入之複本,值為 `undefined` 之鍵仍在其內.
7. 須清空欄位者由呼叫端給 `null`.

**盤點指令**:`dropUndefined\(` 1(`toStored` 內);`toStored\(` 5 列(`procBlob` 1、`procWritable` 1、`isSameStored` 1、`save` 之 `client.put` 2);`isSameStored\(` 2(`save` 之預讀與寫交易內);`client\.put\(` 4,皆寫入經 `toStored` 者;`isDeepStrictEqual\(` 1 列(2 次),於 `isSameStored` 內.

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

## R-MERGETYPE-01 `save` 以給了之欄整個取代庫內之值

**規則句**

1. `save` 更新既有之列時,欄之值視為整體:有給之欄(輸入最外層之自有可列舉鍵,值不為 `undefined`)以新值整個取代庫內之值,不分純量、陣列、物件、空陣列、空物件、`null`、二進位值、類別實例,不往內合併;結果同該值單獨存入一列.未給之欄(含值為 `undefined` 者)保留庫內之值.
2. 新值內之 `undefined` 依單獨存入之規則處置(物件內之鍵不存,陣列元素存為 `null`),庫內同名之巢狀鍵不保留.
3. 原型上之欄位不屬該列,不存入亦不計為變更,與插入路徑一致.自有鍵 `__proto__`、`constructor` 為一般欄名,結果同插入後讀回,且不改動任何原型.
4. 作法為 `{ ...cur, ...vIn }`,`vIn` 為去除值為 `undefined` 者之自有欄位.不得以 `merge` 往內合併,亦不得逐鍵賦值(自有鍵 `__proto__` 會改到原型).預讀之比對與寫交易內之寫入共用 `getNew`,兩處規則須相同;寫入內容一律取自寫交易內讀到之現值.
5. 陣列縮短、置空,或物件少給鍵,皆為變更(`nModified: 1`);取代後與庫內存入之內容相同者不寫入.
6. 只改物件欄之部分鍵者,由呼叫端先讀出再整欄寫回.
7. `option.merge` 為 `false` 者整筆覆寫,不在本規則(R-SAVE-01).

**盤點指令**:`\.\.\.cur, \.\.\.vIn` 1(`getNew` 內);`getNew\(` 2(`save` 之預讀比對與寫交易內);`merge\(|mergeRow` 0.

**全表**:`test/unit-savetype.test.mjs` 之庫內 24 種 × 新值 24 種(含彼此前段相同之陣列、鍵互為子集之物件),各於頂層之欄、巢狀物件內、陣列內,期望值取自該新值單獨存入一列之結果.

**耗時**(1 萬列,每列含一個 1 KB 之物件欄,`save` 100 列,改前與改後交替各 9 輪取中位數):

| 情形 | 改前 | 改後 |
|---|---|---|
| 內容相同 | 11.4 ms | 8.3 ms |
| 改純量欄 | 284 ms | 246 ms |
| 改物件欄之內容 | 376 ms | 277 ms |

## R-SAMESTORED-01 `save` 以存入後讀回之內容判定是否相同

**規則句**

1. 比對之兩側為寫入後之列(`getNew`)與庫內之列.先以 `isDeepStrictEqual` 比對,相同即止;不同者以前者實際寫入之列(`toStored` 之結果;其後即寫入者由呼叫端給同一份,R-ROWKEY-01 規則 4)編碼再解碼之內容(`toRead`)比對,兩側再經 `toStored` 去除值為 `undefined` 之欄.預設與 `merge: false` 共用.
2. 編碼器會改變之值(`Set`、`RegExp`、`Error`、類別實例、負零、陣列空位、函數、型別陣列)同值再存不寫入,`nModified` 為 0.
3. 陣列與 `Set` 之次序、`Map` 之鍵與值皆為內容;物件之鍵序與 `Map` 之項序不是.
4. 不能編碼或讀取拋錯者判為不同,由其後之寫入以既有通道回報(該筆 `ok: 0`).
5. 不得用 lodash 之 `isEqual`:其以無序方式比對 `Map` 且該旗標遞迴到內層,鍵值互換與內層陣列之次序看不出;遇自有鍵 `__wrapped__` 則呼叫其 `value()` 而拋錯.
6. `encode` 回傳者為編碼器重複使用之緩衝區,解碼前先複製.

**盤點指令**:`isEqual` 0(`isDeepStrictEqual` 不計);`toRead\(` 1(`isSameStored` 內).

## R-VIEWBYTES-01 二進位值以位元組存入,`Blob` 整批拒絕

**規則句**

1. 型別陣列(`Buffer`、`Uint8Array` 以外)、`DataView`、`ArrayBuffer`、`SharedArrayBuffer` 於編碼前換為同一段記憶體之位元組(`Buffer.from(v.buffer, v.byteOffset, v.byteLength)`,後二者為 `Buffer.from(v)`),讀回為 `Buffer`,位元組數與內容與原值相同;不論深度.
2. `insert`、`insertBulk`、`save`(預設與 `merge: false`)寫入者與「內容相同」之比對皆用轉換後之值(`toStored`),同值再存 `nModified` 為 0.
3. 轉換後之 `Buffer` 與複本共用記憶體而不再複製,故複製輸入時各種位元組值皆須真正複製(`cloneRows`、`cloneData`),呼叫後改動原值不影響存入者;`useCache` 之快取交出時亦同,改動查詢所得之列不影響其後之查詢.不得以 `slice` 複製:`Buffer` 者與原值共用記憶體,長度為 0 之 `SharedArrayBuffer` 者拋錯.**不得只靠 `cloneDeep`**:其不複製 `BigInt64Array`、`BigUint64Array`、`Float16Array`、`SharedArrayBuffer`;打包後之 `dist` 內另以 `buffer.slice()` 複製 `Buffer`(lodash 依有無 `exports` 與 `module` 判定),直接使用 `src` 時則不然,故測試須含打包後之條件(`test/unit-bufcopy.test.mjs`).位元組值一律以 wsemi 之 `cloneData` 複製,不自行分派;惟其將已分離之緩衝區複製為長度 0,會存成空值而沒有提示,故 `cloneRows` 於複製前先試讀(`copyBytes`),拋錯者整批 `reject`(`Buffer` 亦同,2026-12-28 起).**已知限制**:`Map` 之鍵為物件者(含位元組值)不複製(lodash 與 `cloneData` 皆然),呼叫後、完成前改寫會影響存入之內容;已分離者於編碼時拒絕(`save` 為該筆 `ok: 0`),`del` 不檢查.來自他領域(`vm`、jest)之 `Date`、`Map`、`Set`、`ArrayBuffer`、`SharedArrayBuffer` 於複製時改為本領域之原型(R-OWNDATA-01 規則 5,2026-12-28 起),編碼器始能辨認.
4. 主鍵取自轉換前之列;列之 `toJSON` 所回者須含同一主鍵(R-ROWKEY-01).
5. 轉換之走訪須與編碼器之分派一致;編碼器改版或開啟 `moreTypes`、`structuredClone` 等選項時須重新核對.
6. `Blob`(含 `File`)之內容只能非同步取得,編碼器會存為 `{}` 而不報錯,故 `insert`、`insertBulk`、`save`(預設與 `merge: false`)任一筆含之者,不論深度,整批 `reject` 且不寫入任何一筆,訊息為 `can not <入口> by data[k] which contains a Blob`,`error` 事件恰一次.`save` 於任何寫入之前檢查全部之列(`procBlob`),不得降為該筆 `ok: 0`;合併寫入而列有自有之 `toJSON` 函數者,自有欄位與其輸出皆檢:既有之列有自有之 `constructor` 欄者存入該輸出,而檢查時尚未讀取既有之列.是否為 `Blob` 以 `viewsToBytes` 之走訪判定,不讀取列之 `constructor`;其他無法編碼者仍依 R-WRITE-02 只影響該筆.
7. 帶 `toJSON` 之 `Blob` 子類別存其回傳值,不拒絕;原型上之欄位不存入,亦不檢查.
8. 辨認 `errBlob` 以全等,不得對接到之值用 `instanceof`:`toJSON` 可拋出已撤銷之 `Proxy`,對其用 `instanceof` 即拋錯.
9. 逐型別之結果見 README〈Binary values〉.

**盤點指令**:`viewsToBytes\(` 1(`toStored` 內);`client\.put\(` 4,皆寫入經 `toStored` 者;`err === errBlob` 2(`procBlob`、`procWritable`);`procBlob\(data` 1(`save`,於 `procPk` 之後、讀寫之前,第三引數為 `isOverwrite`).

## 對應測試

| 檔 | 內容 |
|---|---|
| `test/unit-rowinput.test.mjs` | 133 案(對 1.0.124 之 `src` 為 2 紅、131 綠):五條規則 × 各入口、`option.merge` 為 `false`、`Map` 與 `Set`、舊版所存含值為 `undefined` 之鍵之列、同時兩次 `save`、儲存內容另以 `lmdb` 直讀資料庫、事件、呼叫端物件不被改寫、無數據之其餘形態 |
| `test/unit-rowfuncs.test.mjs` | `cloneRows`、`hasRows`、`dropUndefined` 之行為 16 案;與另二套件之同名檔相同 |
| `test/unit-savetype.test.mjs` | 162 案(R-SAMESTORED-01 建立前之 144 案對 1.0.124 之 `src` 為 109 紅;162 案對改用 `isDeepStrictEqual` 前之 `src` 為 35 紅):R-SAMESTORED-01 之 16 種值 × 預設與 `merge: false`,R-MERGETYPE-01 全表與同批兩列、陣列縮短與置空、巢狀 `undefined`、原型上之欄位、自有鍵 `__proto__` 與 `constructor`、輸入與讀回者不共用參照,R-VIEWBYTES-01 之逐型別 × 入口 × 深度與直讀資料庫、`Blob` 之 7 種寫入 × 各位置整批拒絕,`viewsToBytes` 之行為 |

**變異**:建立時於副本對 R-ROWUNIT-01 至 R-SAMEPK-01 逐點改回或改壞 39 項(四入口之判定與複製、寫入前之去除、`save` 之回傳時點與兩處比對、各函數之分支),全數轉紅.R-MERGETYPE-01、R-VIEWBYTES-01 現行作法逐點改回或改壞 27 項(往內合併之三個位置、未給之欄不保留、比對之三種改法、寫入內容取自預讀、`merge: false` 之二種改法、保留原型之列、逐鍵賦值、再檢核、`Blob` 之八種改法、`SharedArrayBuffer` 之轉換與複製),26 項轉紅;存活 1 項為較嚴之作法而非缺陷(`merge: false` 時亦再檢核,現行只檢核預設之路徑,見 R-ORMSTR-01 規則 4).

## 已知限制

1. 編碼器自行改變之值不在本規則:值為函數之欄存成值為 `undefined` 之鍵;帶 `toJSON` 之類別實例存其回傳值,回傳值內之 `undefined` 仍存入;`Set`、`RegExp`、`Error` 讀回為陣列.同值再存不計為變更(R-SAMESTORED-01).
2. (已解,2026-12-27)`option.autoInsert`、`option.merge` 之值本身不可讀(如已撤銷之 `Proxy`)者,不論有無數據皆整批拒絕(R-READABLE-01 規則 1);w-orm-lowdb、w-orm-level、w-orm-mongodb 同.
3. `data` 為 `Array` 之子類別實例者,事件所收之 `data` 為一般陣列(修改前 `autoGenPk` 為 `false` 時為該子類別);結果與儲存內容不變.
4. 物件欄之鍵序不計為內容:只有鍵序不同者不寫入,庫內保留原鍵序.
