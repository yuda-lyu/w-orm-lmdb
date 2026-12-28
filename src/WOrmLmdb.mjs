import fs from 'fs'
import path from 'path'
import { isDeepStrictEqual } from 'util'
import { open, ABORT, IF_EXISTS, keyValueToBuffer } from 'lmdb'
// import mingo from 'mingo' //mingo內未更新import寫法, 會導致ERR_UNSUPPORTED_DIR_IMPORT, 故須改用require引入使用
import mingo from './reqMingo.js'
import size from 'lodash-es/size.js'
import get from 'lodash-es/get.js'
import each from 'lodash-es/each.js'
import map from 'lodash-es/map.js'
import cloneDeep from 'lodash-es/cloneDeep.js'
import isestr from 'wsemi/src/isestr.mjs'
import isarr from 'wsemi/src/isarr.mjs'
import iseobj from 'wsemi/src/iseobj.mjs'
import isobj from 'wsemi/src/isobj.mjs'
import isbol from 'wsemi/src/isbol.mjs'
import chkReadable from 'wsemi/src/chkReadable.mjs'
import evem from 'wsemi/src/evem.mjs'
import genIDSeq from 'wsemi/src/genIDSeq.mjs'
import pmSeries from 'wsemi/src/pmSeries.mjs'
import cvOrmFind from 'wsemi/src/cvOrmFind.mjs'
import chkOrmStr from 'wsemi/src/chkOrmStr.mjs'
import chkOrmData from 'wsemi/src/chkOrmData.mjs'
import getDiag from 'wsemi/src/getDiag.mjs'
import getDiagSecrets from 'wsemi/src/getDiagSecrets.mjs'
import isPathInside from 'wsemi/src/isPathInside.mjs'
import getErrorMessage from 'wsemi/src/getErrorMessage.mjs'
import chkFsResult from 'wsemi/src/chkFsResult.mjs'
import fsRealPath from 'wsemi/src/fsRealPath.mjs'
import fsRenameFileSafe from 'wsemi/src/fsRenameFileSafe.mjs'
import fsDeleteFolderSafe from 'wsemi/src/fsDeleteFolderSafe.mjs'
import cloneRows, { cloneData } from './cloneRows.mjs'
import hasRows from './hasRows.mjs'
import dropUndefined from './dropUndefined.mjs'
import viewsToBytes, { errBlob } from './viewsToBytes.mjs'
import { chkOpt, getLoc } from './chkStoreOpt.mjs'
import { takeSeg, waitSeg, giveSeg, nextTurn } from './segGate.mjs'


//nSegRow與msSeg, 讀取整表時每段之列數與毫秒數(擇先到者), 供select於各段之間讓出主執行緒(帳本R-READ-01規則3)
let nSegRow = 200
let msSeg = 4


/**
 * 操作資料庫(LMDB)
 *
 * 回傳物件為EventEmitter，除各操作函數外另發出change與error兩事件，供呼叫端於單一處集中觀察資料異動與失敗。
 * 事件僅為附加通知，其所送出之資訊皆另有正規管道(操作結果經resolve、整批性錯誤經reject、逐筆失敗經該筆之err欄位)，
 * 故不監聽亦能取得完整資訊，且監聽與否不改變任何操作之回傳值。
 *
 * change事件，參數為(mode, data, res)，於資料實際異動成功後發出：
 * mode為操作別字串，可為'insert'、'insertBulk'、'save'、'del'、'delAll'；save內若逐筆走自動插入則該筆另發出mode為'insert'之事件，於整批定案後、整批事件之前發出。
 * data為本次操作之輸入數據，delAll固定為null。
 * res為本次操作之回傳結果之複本，改寫之不影響回傳結果。
 * 逐筆函數以整批為單位發出一次而不逐筆發出，select與selectByPk不發出本事件。
 *
 * error事件，參數為(mode, data, err)，於操作發生錯誤時發出：
 * mode為操作別字串，可為'select'、'selectByPk'、'insert'、'insertBulk'、'save'、'del'、'delAll'、'backup'。
 * data為本次操作之輸入數據，無輸入數據者為null。
 * err為錯誤訊息字串，內容與正規管道所送出者一致。
 * 整批性錯誤於reject之前發出；逐筆失敗於整批定案後依序發出，每筆一次，整批因整批性錯誤而reject者不發出。
 * 註: 逐筆失敗時整批仍resolve，故收到本事件不表示該次呼叫失敗；正常結果(如查無數據、主鍵未命中、全數已存在)不發出本事件。
 *
 * 讀取(select、selectByPk，以及save、del、delAll內之讀取)可見本次呼叫前已提交之資料，含同一程序之其他實例與其他程序之提交；惟select於useCache開啟且快取命中時回傳快取。
 * select與delAll之條件於最上層(或最上層$and之任一項)以字串限定id者(等值、$eq、$in)，只讀取該些主鍵之列；其餘條件讀取整表，耗時隨列數與列之大小增加：select分段讀取而於各段之間讓出主執行緒，delAll則一次讀完，期間佔用主執行緒，詳見select。
 *
 * 主鍵(id)經LMDB鍵編碼後不可超過1978位元組(UTF-8；首字元碼小於28者另計1位元組跳脫)：insert與insertBulk遇之整批reject而不寫入任何一筆，save該筆ok為0；
 * 讀取側(selectByPk、del與save內之讀取)對超過者一律視為未命中。
 * 註: 值非物件之紀錄(他方寫入)於insert與insertBulk視為已存在(以鍵判定)，於selectByPk、save與del視為不存在。
 *
 * 字串良構(w-orm系列規則，wsemi之chkOrmStr與chkOrmData): LMDB之值編碼會把孤立代理字元(String.prototype.isWellFormed()為false)改寫為三個U+FFFD，
 * 使寫入值與讀回值不同、文件內相異鍵名撞鍵而靜默覆蓋、讀回之id無法再定址該列，故於任何讀取與寫入之前拒收：
 * 1. 主鍵(id)不得含孤立代理字元與NUL，不隨autoGenPk改變；
 * 2. 寫入資料(insert、insertBulk、save)之字串值與鍵名(含巢狀物件、陣列元素、Map與Set之項目、Error與RegExp之文字)不得含孤立代理字元，值與鍵名之NUL不拒；
 * 3. opt.url、opt.db、opt.cl含孤立代理字元者於建構時throw，訊息為invalid opt.<名>: string contains lone surrogate。
 * 處置與無效主鍵同形：insert與insertBulk整批reject而不寫入任何一筆(error事件先於reject)，save與del該筆ok為0並附err(同批其他筆照常)，selectByPk回null；
 * 訊息為固定詞彙而不回顯值：invalid id: 原因 at [data[k].id]、invalid data: 原因 at [data[k].路徑](k為批次索引，單一物件為0；不合格之鍵名以<invalid key>標示)，
 * 原因為string contains lone surrogate、string contains NUL(僅主鍵)、not a string或string is empty(del之id未給、非字串或空字串)。
 * U+FFFD本身與成對代理(emoji等)為良構，照常接受。既有資料不遷移，檢出與清除法見README。
 *
 * 決定儲存位置之設定(w-orm系列規則): opt.url、opt.db、opt.cl給了而不是有內容之字串(數字、布林、物件、空字串等)者，建構時同步throw，訊息為invalid opt.<名>: must be a non-empty string；
 * opt本身給了而不是物件(字串、數字、函數、陣列、Map等)者為invalid opt: must be an object。皆先於建立任何檔案與資料夾，訊息不含輸入值，不改用預設(否則資料寫進沒有人指定之位置而沒有提示)。
 * undefined與null為未給，取預設；只有空白之字串照收；類別實例、無原型物件等照收，繼承而來之鍵亦讀取。
 * 三者之任一段(以/與\分段)以點結尾者(如'k.'、'a./b')為invalid opt.<名>: must not end with a dot，段落為.或..者照收：Windows去除結尾之點，'k'與'k.'落到同一資料夾而兩個資料表寫在一起，全平台一律拒絕。
 *
 * 主鍵(id)之未帶與給了(w-orm系列規則，R-PKGIVEN-01): 只有id為undefined、null、空字串(含鍵不存在)視為未帶，autoGenPk為true時自動產生，為false時整批reject(can not <入口> by data[k] without valid id when autoGenPk is false)；
 * 長64以上且含U+0001～U+0004者不可寫入(可與另一較短之主鍵編碼為同一鍵)，訊息為invalid id: string of 64 or more characters contains U+0001 to U+0004 at [data[k].id]，讀取與刪除不受限；
 * 實際存入之列(insert、insertBulk之類別實例存其toJSON之回傳值)須保有同一id，否則拒絕，訊息為can not <入口> by data[k] whose toJSON does not keep the id；
 * 給了而非字串(數字、布林、物件、陣列、String包裝物件、Symbol、BigInt、函數、Date等)者一律拒絕，訊息為固定詞彙invalid id: not a string at [data[k].id](不回顯值)，不得靜默替換為新主鍵，且不隨autoGenPk改變：
 * insert與insertBulk整批reject(error事件恰一次，不寫入任何一筆)、save與del該筆ok為0並附err、selectByPk回null(不reject、不發事件)。
 *
 * 主鍵只認自有可列舉之資料屬性(w-orm系列規則，R-PKOWN-01): 資料列之id為繼承(原型鏈上，如Object.create({ id })或類別原型上之getter、資料屬性，不論繼承值為字串、數字或物件)或自有不可列舉者，視為未帶：
 * autoGenPk為true時補新主鍵(自有可列舉之資料屬性，遮蔽原型上之值)，為false時依未帶整批reject(can not <入口> by data[k] without valid id when autoGenPk is false)；
 * 繼承值不得被當成主鍵——不跳過、不撞鍵、不覆寫、不刪除庫內與繼承值同值之既有列，亦不寫入缺id欄之列。del對繼承之id視為未給(該筆ok為0並附invalid id: not a string at [data[k].id]，不刪除同值之既有列)。
 * 判定先以既有路徑取值，值為未帶即短路，只有值為給了才查是否自有可列舉(不呼叫getter、不多讀有效輸入)；selectByPk收純量，不適用。非主鍵欄之繼承欄位之處置不變。
 *
 * 讀取即拋錯之輸入(w-orm系列規則，R-READABLE-01，wsemi之chkReadable): 呼叫端給的資料容器(data)、選項(opt與option及其成員returnList、autoInsert、merge、compact)與主鍵參數(selectByPk之pk)，其判斷函數判為無效之分支內，
 * 以chkReadable分辨「不可讀」(已撤銷之Proxy、Symbol.toStringTag拋錯者、ownKeys陷阱拋錯者、長度為1而[0]為存取器且拋錯之陣列)與「可讀而型別不符」：
 * 不可讀者依各入口原失敗通道拒絕，訊息為固定詞彙invalid <名稱>: must be a readable value(名稱為opt、opt.<名>、data、option、option.<名>、pk；不含原例外文字與值)——
 * 建構為同步throw，insert、insertBulk、save、del、selectByPk與backup為error事件恰一次後reject(入口階段拒絕之error事件，其data為null，不把不可讀之值交給訂閱函數)，不寫入、不重設快取；
 * 可讀而型別不符者行為不變(輸入無效之通道：insert與insertBulk回{n:0,nInserted:0,ok:1}、returnList為true時insert回[]、save與del回[]、selectByPk回null、opt.useCache與opt.autoGenPk及非布林之option成員依預設；opt本身與opt.url、opt.db、opt.cl則拒絕，見上述決定儲存位置之設定)。
 * 存取器拋錯(容器可讀而其成員為拋錯之getter，chkReadable不呼叫存取器，於讀取處捕捉)同樣轉固定詞彙(invalid opt.<名>、invalid option.<鍵>: must be a readable value)而走原通道，不轉出存取器拋出之文字；資料列(類別實例)之原型上之id存取器拋錯者(本套件讀取主鍵時才拋)同轉invalid data: must be a readable value，整批reject(含del)、error事件之data為null；
 * 資料複製階段(cloneDeep)拋錯之巢狀不可讀值(資料內之id、列之成員、陣列元素、二進位欄位等為已撤銷之Proxy或拋錯之存取器)同樣轉invalid data: must be a readable value，走與頂層不可讀相同之通道(error事件恰一次且data為null後reject，不寫入、不重設快取)，不分辨頂層與巢狀；
 * 複製處之拋錯不分辨原因：可讀而無法複製者與過深之巢狀(引擎之堆疊溢位)亦同轉invalid data: must be a readable value，走同一通道，不轉出引擎之錯誤文字。已關閉之實例收到資料容器不可讀之呼叫，error事件之data亦為null(可讀者仍為輸入數據)。
 *
 * 輸入之列與未給之欄(w-orm系列規則):
 * 1. 陣列之每個元素各為一列：同一物件於一批內出現多次而未帶id者([row, row])各自補id而為多列，呼叫端之物件不被改寫；
 * 2. insert、insertBulk、save之值為undefined之欄視為未給：不存入該鍵(含巢狀物件內之鍵)，陣列內之undefined元素存為null；save既有之列保留庫內之值且不計為變更，須清空者給null；
 * 3. [{}]為一列沒有主鍵之資料：insert、insertBulk、save補id後寫入(autoGenPk為false者整批reject)，del該筆ok為0；[]、{}、[null]等無數據者回空結果，惟insert與save之option不可讀者仍整批reject；
 * 4. save同批內id相同者依輸入次序套用，以最後一筆為準；
 * 5. save更新既有之列時，有給之欄以新值整個取代，不分純量、陣列、物件，不往內合併；只要改物件欄之部分鍵者，先讀出再整欄寫回；存入後之內容與庫內相同者不寫入，nModified為0；option.merge為false者整筆覆寫；
 * 6. 型別陣列、DataView、ArrayBuffer與SharedArrayBuffer以位元組存入，讀回為Buffer(不論深度)；含Blob(含File)者，insert、insertBulk、save皆整批reject而不寫入任何一筆(can not <入口> by data[k] which contains a Blob)。
 *
 * 一致性備份(w-orm-lmdb專屬擴充，系列其他後端無對應函數): backup(fpTar, { compact })以LMDB環境複製產生某一提交點之完整快照，服務運行中(本程序或另一程序寫入)亦一致，詳見backup之說明與README。
 *
 * 診斷輸出(w-orm系列規則，遮罩與輸出出口為wsemi之getDiag、getDiagSecrets共用模組，選項語意以其說明為準): 本套件僅於change或error事件之訂閱函數拋錯時輸出診斷(該錯誤已被攔下，不影響操作結果)，輸出至console.log。
 * 預設只輸出固定標籤('change handler threw'、'error handler threw')與不含個資之摘要({ mode, errType, errCode })，不輸出資料值、id、使用者識別與錯誤原文；errCode僅取明列於wsemi代碼集合內者(系統與Node之機器代碼、MDB_xxx)。
 * opt.logDetail為true時輸出標籤加遮罩後之細節(console.log(標籤, 該訂閱函數所拋之值之遮罩拷貝)，含錯誤原文與堆疊，惟Error子類別只留類別名稱，Map、Set之內容照拷貝，二進位以長度標記，逾深度與節點上限者以標記字串代替)；
 * opt.funLog給函數(label, safe, detail)時診斷輸出改只交給它而不寫console，detail為完整細節之遮罩拷貝(不改動原物件)。
 * 診斷輸出之儲存位置(opt.url、opt.db、opt.cl組成之路徑與其正規化、絕對路徑形式)與憑證(scheme://帳密@、Bearer、token=等鍵值對)於任何輸出管道(預設、logDetail、funLog)皆以***遮罩；對外之錯誤值(reject、建構時throw、error事件之訊息、逐筆結果之err)只遮憑證，不遮儲存路徑。
 * 外來值(lmdb、檔案系統與使用端回呼拋出者)交出前經wsemi之diag.err(逐筆err與事件訊息經diag.mask)；本套件自身以固定詞彙組成之錯誤(含回顯呼叫端自給之id者)原樣交出，不經遮罩；外來值取不到任何訊息(空訊息)而補上之固定詞彙unknown error亦屬本套件自身之詞彙，不經遮罩。
 * 選項於建構時取快照，型別不符者(logDetail非true、funLog非函數)忽略並用預設，與其他選項一致；兩選項只影響診斷輸出，各操作之resolve與reject內容、事件參數與時機皆不變。
 * 不在此範圍: 底層lmdb-js自身之輸出(其JS層console.error/warn，與原生層直寫stderr者；後者於紀錄無法解壓時會傾印該筆紀錄之位元組)，不經本套件之出口，無從攔截或遮罩，部署面應視該程序之stderr為敏感。
 *
 * @class
 * @param {Object} [opt={}] 輸入設定物件，預設{}；給了而不是物件者建構時throw
 * @param {String} [opt.url='_db'] 輸入資料庫用資料夾字串，預設'_db'；給了而不是有內容之字串，含孤立代理字元，或任一段以點結尾者，建構時throw，不改用預設
 * @param {String} [opt.db='worm'] 輸入使用資料庫名稱字串，預設'worm'；給了而不是有內容之字串，含孤立代理字元，或任一段以點結尾者，建構時throw
 * @param {String} [opt.cl='test'] 輸入使用資料表名稱字串，預設'test'；給了而不是有內容之字串，含孤立代理字元，或任一段以點結尾者，建構時throw
 * @param {Boolean} [opt.useCache=false] 輸入是否使用select快取，快取只反映本實例之寫入，不反映同一程序之其他實例或其他程序之寫入，故僅適用於同一資料表只由本實例存取之情形；delAll一律直讀資料庫而不經快取，預設false
 * @param {Boolean} [opt.autoGenPk=true] 輸入insert與save於數據未帶主鍵(本套件為id欄位，僅undefined、null、空字串視為未帶)時是否自動產生主鍵值，預設true；給false代表主鍵改由呼叫端自備，套件不產生亦不檢查其唯一性，未帶主鍵者將reject；給了而非字串者不隨此選項改變，一律拒絕(見主鍵之未帶與給了)；id為繼承或自有不可列舉者視為未帶(見主鍵只認自有可列舉之資料屬性)。選項值不可讀(已撤銷之Proxy、拋錯之存取器等)者建構時throw(invalid opt.autoGenPk: must be a readable value)，非布林之可讀值依預設
 * @param {Boolean} [opt.logDetail=false] 輸入是否還原診斷輸出為含錯誤原文之完整細節(儲存位置仍遮罩)，僅true生效，預設false
 * @param {Function} [opt.funLog] 輸入診斷輸出用函數(label, safe, detail)，給予時診斷輸出只交給它而不寫console，safe為不含個資之摘要，detail為完整細節之遮罩拷貝，僅函數生效，預設無；其拋錯與回傳之reject皆被吞下，不影響操作
 * @returns {Object} 回傳操作資料庫物件，各事件功能詳見說明
 */
function WOrmLmdb(opt = {}) {

    //_cache, select之快取(全表數據); nDrop為重設次數, 供讀取整表期間得知是否曾重設
    let _cache = null
    let nDrop = 0
    let dropCache = () => {
        _cache = null
        nDrop++
    }

    //getOptVal, 取opt之成員值(R-READABLE-01, 全族口徑A1與A2): 讀取拋錯一律為建構時同步throw之固定詞彙, 不轉出使用端物件(存取器、Proxy陷阱)拋出之文字:
    //opt本身不可讀(經chkReadable判定: 已撤銷之Proxy、get陷阱與Symbol.toStringTag拋錯者)為invalid opt; 容器可讀而該成員為拋錯之存取器(chkReadable不呼叫存取器)為invalid opt.<名>
    let getOptVal = (name) => {
        try {
            return get(opt, name)
        }
        catch (err) {
            throw new Error(chkReadable(opt) !== '' ? 'invalid opt: must be a readable value' : `invalid opt.${name}: must be a readable value`)
        }
    }

    //chkOptReadable, opt.useCache與opt.autoGenPk之值為呼叫端給的值: 判斷函數(isbol)回false後以chkReadable分辨「不可讀」與「型別不符」(R-READABLE-01);
    //不可讀者(已撤銷之Proxy、Symbol.toStringTag拋錯者等)走原失敗通道(建構時同步throw), 訊息為固定詞彙, 不被忽略而改用預設; 可讀而型別不符者仍忽略並用預設(本套件慣例)
    let chkOptReadable = (name, v) => {
        if (chkReadable(v) !== '') {
            throw new Error(`invalid opt.${name}: must be a readable value`)
        }
    }

    //chkOpt, 先於讀取任何鍵(R-STOREOPT-01)
    chkOpt(opt)

    //url
    let url = getLoc('url', getOptVal('url'), './_db')

    //db
    let db = getLoc('db', getOptVal('db'), 'worm')

    //cl
    let cl = getLoc('cl', getOptVal('cl'), 'test')

    //useCache
    let useCache = getOptVal('useCache')
    if (!isbol(useCache)) {
        chkOptReadable('useCache', useCache)
        useCache = false
    }

    //autoGenPk, 主鍵由誰產生為整個資料表之政策, 故為建構層設定, 不可於insert與save之option逐次覆寫,
    //否則同一資料表將混入兩種來源之主鍵而難以追溯
    let autoGenPk = getOptVal('autoGenPk')
    if (!isbol(autoGenPk)) {
        chkOptReadable('autoGenPk', autoGenPk)
        autoGenPk = true
    }

    //storage
    let storage = `${url}/${db}/${cl}`
    // console.log('storage',storage)

    //diag, 診斷輸出之單一出口(R-DIAG-01, wsemi之getDiag), 選項logDetail與funLog於建構時取快照; 本套件只宣告秘密來源、代碼集合、樣式與safe鍵, 遮罩與輸出一律經它
    //paths: 儲存位置(url、url/db、url/db/cl三層), 各取原樣、去尾斜線、正規化(去前導./與重複斜線)與絕對路徑形式; 路徑只於診斷輸出遮罩, 對外錯誤值只遮憑證(dspec Q3)
    //patterns: fsPathTail與receivedTail為Node檔案系統訊息之路徑尾段與參數錯誤之Received尾段(只作用於診斷輸出之訊息段)
    //codes: lmdb之MDB_xxx; safeKeys: safe僅用到mode(errType與errCode恆含)
    let paths = [url, `${url}/${db}`, storage].flatMap((v) => [v, v.replace(/[\\/]+$/, ''), path.normalize(v), path.resolve(v)])
    let diag = getDiag(opt, {
        secrets: getDiagSecrets({ paths }),
        patterns: ['fsPathTail', 'receivedTail'],
        codes: ['lmdb'],
        safeKeys: ['mode'],
    })

    //ownErrs, 本套件自身以固定詞彙組成之錯誤(mkErr建立): 不經diag.err; 固定字串經遮罩若恰含秘密子字串即被挖空而可反推, 其中回顯之呼叫端自給之id亦屬回傳契約
    let ownErrs = new WeakSet()
    let mkErr = (msg) => {
        let err = new Error(msg)
        ownErrs.add(err)
        return err
    }

    //inErrs, 入口階段之拒絕(呼叫端給的值不可讀)而於整批之主try內才檢出者(mkInErr建立): 其error事件之data為null, 不把不可讀之值交給訂閱函數(全族口徑A4)
    let inErrs = new WeakSet()
    let mkInErr = (msg) => {
        let err = mkErr(msg)
        inErrs.add(err)
        return err
    }

    //outErr, catch站點交出之錯誤值: 本套件自身之錯誤原樣, 其餘(lmdb、檔案系統與使用端回呼拋出者)經diag.err(含憑證才改為副本)
    let outErr = (err) => {
        return ownErrs.has(err) ? err : diag.err(err)
    }

    //msgUnknown, 錯誤值取不到任何訊息(空訊息: new Error('')、null、undefined、空字串、無訊息之物件)時之固定詞彙(R-ERRMSG-01), 與同系列套件同詞彙;
    //本套件自身之詞彙, 不經diag.mask(固定字串經遮罩若恰含秘密子字串即被挖空而可反推, 如密碼恰為error時變成unknown ***; dspec診斷輸出與遮罩D3)
    let msgUnknown = 'unknown error'

    //outMsg, 逐筆結果之err欄位與error事件之訊息字串: 本套件自身之錯誤原樣, 其餘取訊息後經diag.mask;
    //取不到任何訊息而補上之固定詞彙msgUnknown屬本套件自身之詞彙, 不經diag.mask(先於遮罩判定, 故非空訊息之外來值仍照常遮罩)
    let outMsg = (err) => {
        let msg = getErrorMessage(err)
        if (msg === '') {
            return msgUnknown
        }
        return ownErrs.has(err) ? msg : diag.mask(msg)
    }

    // client, open失敗之錯誤訊息會回顯儲存路徑(含opt.url), 外來值經diag.err後再拋出(只遮憑證, 不遮儲存路徑)
    let client = null
    try {
        client = open({
            path: storage,
            compression: true,
            useVersions: true,
        })
    }
    catch (err) {
        throw diag.err(err)
    }

    //ee
    let ee = evem()

    //openScan, 開始讀取整表, 每讀得一列即呼叫take(列{key,value}, rows), 由take決定是否收入rows; 呼叫前須已重設讀交易, 用畢須於finally呼叫endScan
    let openScan = (take) => {
        return { it: client.getRange()[Symbol.iterator](), txn: null, take, rows: [] }
    }

    //stepScan, 同步讀取一段(nSegRow列或msSeg毫秒, 擇先到者), 回傳是否已讀完整表
    //時間自讀得第一列後起算: 首次讀取之初始化耗時不計入, 列數少之表不致因此分段
    let stepScan = (s) => {
        let t0 = null
        for (let k = 0; k < nSegRow; k++) {
            let r = s.it.next()
            if (r.done) {
                return true
            }
            s.take(r.value, s.rows)
            let t = performance.now()
            t0 = t0 ?? t
            if (t - t0 >= msSeg) {
                break
            }
        }
        return false
    }

    //endScan, 歸還cursor與讀交易, 可重複呼叫; 歸還之錯誤不可掩蓋讀取之結果或原錯誤
    //next()內拋錯(如數據無法解碼)時亦須呼叫, 否則讀交易將持續占用reader slot直到GC, 反覆失敗即耗盡全環境(含其他程序)之reader slot
    let endScan = (s) => {
        try {
            s.it.return()
        }
        catch (err) {
            //見上
        }
        try {
            s.txn?.done()
        }
        catch (err) {
            //見上
        }
        s.txn = null
    }

    //readAll, 由資料庫同步讀取全部數據而不經快取, 回傳{key,value}陣列, 供delAll使用: 其候選之列須於呼叫當下取得, 不分段(帳本R-DELALL-01), mode為呼叫之操作別, 供已關閉時之錯誤訊息使用
    let readAll = (mode) => {
        prepareRead(mode)
        let s = openScan((kv, rows) => rows.push(kv))
        try {
            while (!stepScan(s)) {
                //同步讀完全部
            }
        }
        finally {
            endScan(s)
        }
        return s.rows
    }

    //readTable, 由資料庫讀取全部數據而不經快取, 供select使用, 只收match判為命中之列(match為null者全收):
    //第一段即讀完者回傳陣列, 呼叫端不需等待; 其餘回傳Promise, 每讀一段即讓出主執行緒
    //讓出期間須持有明確之讀交易, 結果方為同一時點; 每個讀交易占一個reader slot(預設126, 跨程序共用), 故須先取得名額(takeSeg), 無名額者歸還後排隊
    let readTable = (mode, match) => {

        //take, 值為undefined之紀錄(他方寫入)亦照收
        let take = ({ value }, rows) => {
            if (match === null || match(value)) {
                rows.push(value)
            }
        }

        //prepareRead, 須與其後之讀取同步執行
        prepareRead(mode)

        let s = openScan(take)
        let held = false
        try {
            if (stepScan(s)) {
                return s.rows
            }
            s.txn = client.useReadTransaction() //尚未讓出, 故與迭代器所用者為同一個
            held = takeSeg()
        }
        finally {
            if (!held) {
                endScan(s)
            }
        }

        return holdEnv(readRest(s, held))
    }

    //readRest, 續讀readTable之其餘各段; 未取得名額者排隊後重新讀取, 其時點為開始讀取時, 故仍可見呼叫前已提交之資料
    //不檢查是否已關閉: close()會等候本函數結束(holdEnv), 等候期間isClosed()為true而已呼叫者須照常完成
    let readRest = async (s, held) => {
        try {
            if (!held) {
                await waitSeg()
            }
            await nextTurn()
            if (!held) {

                //排隊期間他次select已建立快取者直接使用
                if (useCache && isarr(_cache)) {
                    return _cache
                }

                client.resetReadTxn()
                s = openScan(s.take)
                s.txn = client.useReadTransaction()
            }
            while (!stepScan(s)) {
                await nextTurn()
            }
            return s.rows
        }
        finally {
            endScan(s)
            giveSeg()
        }
    }

    //getFindPks, 由檢核後複本取得條件所限定之主鍵清單(R-PKFIND-01), 供只取該些主鍵之列而不讀整表; 條件不能由主鍵限定者回傳null
    //最上層或最上層$and之任一項, 對id為字串等值、$eq字串、或$in全為字串者即可: 與其餘條件皆為AND, 命中之列必在清單內;
    //清單只用於限定讀取範圍, 取得之列仍須以原條件判定(mkMatch)
    //含U+FFFD者不可用: 舊版以含孤立代理字元之主鍵寫入之列, 其id讀回時該字元已成為U+FFFD而與鍵不同, 須讀整表方能以id找到
    let getFindPks = (fc) => {
        let lists = [fc, ...(fc.$and ?? [])].flatMap(({ id }) => {
            return id !== null && typeof id === 'object' ? [[id.$eq], id.$in ?? [undefined]] : [[id]]
        })
        return lists.find((ks) => ks.every((k) => typeof k === 'string' && !k.includes('\uFFFD'))) ?? null
    }

    //readByPks, 只讀取給定主鍵之列而不經快取, 回傳{key,value}陣列, 次序同readAll(鍵編碼後之位元組序, 非字串序), 重複之主鍵只取一次
    //相異之主鍵可編碼為同一鍵(長64以上且含U+0001至U+0004者與較短者, R-PKFIND-01已知限制②), 庫內只有一列, 故重複與否以編碼後之位元組為準
    //各列須於同一次同步執行內取完而不可await, 令其出自同一個讀交易之快照
    let readByPks = (mode, pks) => {

        //prepareRead, 須與其後之讀取同步執行
        prepareRead(mode)

        //ks, 鍵超過lmdb之鍵長上限者必不存在(同getValue)
        let ks = map([...new Set(pks)].filter(keyFits), (key) => ({ key, bytes: keyValueToBuffer(key) }))
        ks.sort((a, b) => Buffer.compare(a.bytes, b.bytes))
        ks = ks.filter(({ bytes }, i) => i === 0 || !bytes.equals(ks[i - 1].bytes))

        let ltkv = []
        for (let { key } of ks) {
            let value = client.get(key)
            if (value !== undefined) {
                ltkv.push({ key, value })
            }
        }

        return ltkv
    }

    //hasProtoName, 檢核後複本之欄名是否同於Object.prototype之成員(constructor、toString、valueOf、hasOwnProperty等):
    //此類欄名屬白名單內之合法欄名, 但mingo以屬性存取取值, 數據無此自有欄位時會取到繼承之成員(函數)而非缺欄,
    //使{constructor:null}無命中、{constructor:{$ne:null}}命中全部(delAll因而刪光); 欄名只會出現於複本之鍵(含$and/$or內之子條件)
    let hasProtoName = (fc) => {
        for (let k of Object.keys(fc)) {
            if (k === '$and' || k === '$or') {
                for (let sub of fc[k]) {
                    if (hasProtoName(sub)) {
                        return true
                    }
                }
            }
            else if (k in Object.prototype) {
                return true
            }
        }
        return false
    }

    //mkMatch, 依檢核後複本建立逐筆命中判定, select與delAll共用同一判定(系列最低要求①: select命中之數據即delAll刪除之數據);
    //欄名同於Object.prototype成員者, 改以null原型之淺複本(只含自有可列舉欄位)判定, 令其與一般不存在之欄位同為缺欄語意, 命中者仍回傳原數據
    let mkMatch = (fc) => {
        let q = new mingo.Query(fc)
        if (!hasProtoName(fc)) {
            return (v) => q.test(v)
        }
        return (v) => q.test(isobj(v) ? Object.assign(Object.create(null), v) : v)
    }

    //getData, 供select使用, 依useCache使用快取, mode為呼叫之操作別, fc為檢核後之條件, 回傳命中之列
    let getData = async(mode, fc) => {

        //match, 與delAll共用同一逐筆判定; 複本無自有鍵(未給、undefined、{})為全部而無須判定, 為null
        let match = Reflect.ownKeys(fc).length > 0 ? mkMatch(fc) : null
        let pick = (vs) => match === null ? vs : vs.filter(match)

        //check
        if (useCache && isarr(_cache)) {
            return pick(cloneData(_cache)) //與外部使用數據脫勾, 含位元組值
        }

        //pks, 快取須為全表數據, 故開啟useCache者不以主鍵取列
        let pks = useCache ? null : getFindPks(fc)
        if (pks !== null) {
            return pick(map(readByPks(mode, pks), 'value'))
        }

        //ltdt, 快取須為全表數據, 故開啟useCache者讀取後才判定; 只於分段者等待, 其餘不增加微任務
        let n = nDrop
        let ltdt = readTable(mode, useCache ? null : match)
        if (!isarr(ltdt)) {
            ltdt = await ltdt
        }

        if (useCache) {
            //讀取期間本實例有寫入者, 所得可能為寫入前之資料, 不可成為快取
            if (n === nDrop) {
                _cache = ltdt
            }
            return pick(cloneData(ltdt)) //與外部使用數據脫勾, 含位元組值
        }
        return ltdt
    }

    //pmHolds, close()須等候其結束者(備份與分段讀取, 各元素為恆不reject之Promise): 其進行中關閉環境者, 備份將使行程段錯誤(實測lmdb-js 3.5.6於Windows, 離開碼139), 分段讀取則失敗
    let pmHolds = new Set()

    //holdEnv, 登記pm為close()須等候者並原樣回傳, 須於呼叫之同步階段登記, close()於呼叫後立即執行亦能見到
    let holdEnv = (pm) => {
        let pmSettled = pm.then(() => {}, () => {})
        pmHolds.add(pmSettled)
        pmSettled.then(() => {
            pmHolds.delete(pmSettled)
        })
        return pm
    }

    //closing, close()須先等候pmHolds時為true(此時client尚未呼叫close, status仍為'open'), 令實例於等候期間即視為已關閉而拒絕新操作;
    //無須等候時close()同步呼叫client.close(), status即時轉'closing', 此旗標恆為false
    let closing = false

    //isClosed, close()後lmdb之status由'open'轉'closing', 待未完成之寫入結束後再轉'closed', 二者皆為終態,
    //一律視為已關閉; status僅此三值, 且'open'於open()回傳前即已設定, 故無開啟中而須等待之狀態
    let isClosed = () => {
        return closing || client.status !== 'open'
    }

    //getClosedMsg, 已關閉之錯誤訊息
    let getClosedMsg = (mode) => {
        return `can not ${mode} by closed client, instance can not be used after close()`
    }

    //procClosed, 各函數入口之終態守門: close()後(含關閉進行中)再操作屬整批性錯誤, 立即reject令誤用當場可見
    //不可靜默回正常空值(如null或未命中), 否則[已關閉]與[查無資料]同形,
    //去重類呼叫端將把每筆判為未存在而fail-open, 整批重送下游昂貴動作
    let procClosed = (mode, data) => {
        let msg = getClosedMsg(mode)
        //error事件之data為輸入數據; 資料容器本身不可讀者(已撤銷之Proxy等)傳null, 不把不可讀之值交給訂閱函數(全族口徑A4)
        emitError(mode, isUnreadableData(data) ? null : data, msg)
        return Promise.reject(new Error(msg))
    }

    //prepareRead, 寫交易外之讀取前呼叫, 須與其後之讀取同步執行(中間不可await), 令close()無從插入:
    //1.已關閉則拋錯: 關閉進行中呼叫lmdb之讀取, lmdb-js會於計時器內拋出未捕捉例外而使程序崩潰,
    //  入口守門擋不住入口通過後才close()者(save、del之逐筆讀取於其後之microtask才執行), 故須於讀取處再擋
    //2.重設讀交易: lmdb-js之讀交易屬於每次open所得之實例, 延至下一個timers階段才重設; 本實例之寫入於提交時即重設,
    //  其他程序與同一程序之其他實例(另一次open)之提交則否, 於此前不可見; 讀前重設令讀取可見本次呼叫前已提交之資料,
    //  寫交易內之讀取已取最新資料, 不需重設
    let prepareRead = (mode) => {
        if (isClosed()) {
            throw mkErr(getClosedMsg(mode))
        }
        client.resetReadTxn()
    }

    //emitChange, 資料實際異動成功後發出, 事件僅為附加通知不承擔回傳義務
    //一律包try/catch, 令訂閱函數自身拋錯不影響本次操作之結果
    //有訂閱者時傳入res之複本: res即回傳予呼叫端之物件, 訂閱者若改寫之將改變回傳結果(T10.1第4條)
    let emitChange = (mode, data, res) => {
        try {
            if (ee.listenerCount('change') > 0) {
                ee.emit('change', mode, data, cloneDeep(res))
            }
        }
        catch (err) {
            diag('change handler threw', { mode, ...diag.brief(err) }, () => err, 'log')
        }
    }

    //emitError, 操作發生錯誤時發出, 錯誤訊息一律轉為字串
    //此try/catch除攔訂閱函數之例外外另有必要: Node之EventEmitter於'error'無監聽者時會將錯誤直接拋出,
    //若不攔則同一次操作會因呼叫端有無註冊監聽而走向不同結果
    let emitError = (mode, data, err) => {
        try {
            ee.emit('error', mode, data, getErrMsg(err))
        }
        catch (errEmit) {
            diag('error handler threw', { mode, ...diag.brief(errEmit) }, () => errEmit, 'log')
        }
    }

    //getErrMsg, 取錯誤訊息字串, 供逐筆結果之err欄位與error事件使用; 永不拋錯(R-ERRMSG-01):
    //外來拋出之值可為任意值(無原型物件、message為非字串、message存取器拋錯者), 修改前以get(err, 'message')與String(err)取值會拋錯,
    //於emitError內被攔下而error事件不發出(僅記'error handler threw'), 於逐筆與編碼失敗站點則以該TypeError取代原錯誤;
    //改以wsemi getErrorMessage取值(任何輸入皆不拋錯, 回傳字串, 取不到訊息者回空字串), 保留本函數為薄包裝: 空字串者(new Error('')、null、undefined、空字串、無訊息之物件)一律為固定詞彙msgUnknown
    //(unknown error, 與同系列套件一致, 不再沿用String(err)之'Error'、'null'、'undefined'), 故回傳值恆為非空字串; 本函數只供error事件之訊息(emitError)用,
    //其值為已遮罩之錯誤值之訊息或本套件自身之固定詞彙, 不再經diag.mask; 逐筆err與編碼失敗之訊息後綴經outMsg(同規則, 非空訊息之外來值另經diag.mask)
    let getErrMsg = (err) => {
        let msg = getErrorMessage(err)
        return msg !== '' ? msg : msgUnknown
    }

    //getUnreadableMsg, 呼叫端給的值不可讀(經chkReadable判定或讀取拋錯)之固定詞彙(R-READABLE-01), 不含原例外文字與值; name為該輸入之名稱(data、option、option.<鍵>、pk等)
    let getUnreadableMsg = (name) => {
        return `invalid ${name}: must be a readable value`
    }

    //rejectIn, 入口階段(option與data之讀取)之整批性錯誤: 依原失敗通道, error事件恰一次後reject, 不寫入、不重設快取;
    //error事件之data為null(不把不可讀之值交給訂閱函數); 本套件自身之錯誤(固定詞彙)原樣, 其餘(如option成員為存取器而拋錯)經outErr
    let rejectIn = (mode, err) => {
        let res = outErr(err)
        emitError(mode, null, res)
        return Promise.reject(res)
    }

    //getOpt, 取呼叫端給的option之成員值(R-READABLE-01, 全族口徑A1與A2): 讀取拋錯一律拋固定詞彙之本套件錯誤, 不轉出使用端物件(存取器、Proxy陷阱)拋出之文字:
    //option本身不可讀(經chkReadable判定: 已撤銷之Proxy、get陷阱與Symbol.toStringTag拋錯者)為invalid option; 容器可讀而該成員為拋錯之存取器(chkReadable不呼叫存取器)為invalid option.<鍵>
    let getOpt = (option, key) => {
        try {
            return get(option, key)
        }
        catch (err) {
            throw mkErr(getUnreadableMsg(chkReadable(option) !== '' ? 'option' : `option.${key}`))
        }
    }

    //getOptBol, 取option之布林成員: 非布林(含未給)依def; 判斷函數(isbol)回false後以chkReadable分辨, 值不可讀者拋固定詞彙之本套件錯誤,
    //不被判為型別不符而改用預設; 可讀而型別不符者依def(行為不變)
    let getOptBol = (option, key, def) => {
        let v = getOpt(option, key)
        if (isbol(v)) {
            return v
        }
        if (chkReadable(v) !== '') {
            throw mkErr(getUnreadableMsg(`option.${key}`))
        }
        return def
    }

    //isUnreadableData, data(insert、insertBulk、save、del之資料容器)經判斷函數(iseobj、isearr)判為無效後之可讀性探針(R-READABLE-01), 回傳true為不可讀:
    //已撤銷之Proxy、ownKeys等陷阱拋錯者、Symbol.toStringTag拋錯者、陣列之長度或[0]讀取拋錯者; 探針只置於判斷為無效之後(有效輸入不多讀);
    //chkReadable不呼叫存取器, isearr所讀之[0]為存取器而拋錯者於此自讀(僅陣列長度為1時)
    //整個探針包於try: 其後之讀取(標籤、長度、[0])拋錯者(如有狀態之存取器, 通過chkReadable之首次讀取後才拋錯)亦為不可讀, 不得讓拋出之文字逸出(全族口徑A2)
    let isUnreadableData = (data) => {
        try {

            //標籤、陣列之長度與[0](isearr之讀取)
            if (chkReadable(data, { elements: 'first' }) !== '') {
                return true
            }

            //自有鍵與原型鏈(iseobj之for...in讀取)只於標籤為[object Object]時讀取: 型別陣列、Buffer等非物件者iseobj不列舉其鍵, 此處亦不可列舉其全部索引(誤傳大型二進位資料時之無謂耗用)
            if (Object.prototype.toString.call(data) === '[object Object]' && chkReadable(data, { ownKeys: true }) !== '') {
                return true
            }

            if (Array.isArray(data) && data.length === 1) {
                data[0] // eslint-disable-line no-unused-expressions
            }
            return false
        }
        catch (err) {
            return true
        }
    }

    //getIdIn, 讀取資料列(複製後之複本)之id: cloneDeep只複製自有鍵, 類別實例之原型上之存取器(getter)留在複本上而於此才被讀取,
    //其拋錯者為呼叫端給的值不可讀, 轉固定詞彙invalid data: must be a readable value(全族口徑A2與A3, 不轉出存取器拋出之文字), 屬入口階段之拒絕(mkInErr: error事件之data為null)
    let getIdIn = (v) => {
        try {
            return get(v, 'id')
        }
        catch (err) {
            throw mkInErr(getUnreadableMsg('data'))
        }
    }

    //procUnreadableData, data不可讀之整批性錯誤(R-READABLE-01)
    let procUnreadableData = (mode) => {
        return rejectIn(mode, mkErr(getUnreadableMsg('data')))
    }

    //cloneIn, 資料複製階段(insert、insertBulk、save、del於data通過判斷函數後之逐列各自cloneDeep, 見cloneRows, R-ROWUNIT-01; R-READABLE-01, 全族口徑A3): 回傳{ ok: true, data: 複本 }, 或{ ok: false, res: reject之Promise };
    //複製處(cloneDeep)拋錯者(巢狀不可讀值: 資料內之id、列之成員、陣列元素、二進位欄位等為已撤銷之Proxy或拋錯之存取器、陷阱拋錯之Proxy; 可讀而無法複製者; 過深之巢狀之引擎堆疊溢位)
    //一律走與頂層不可讀相同之入口階段失敗通道(procUnreadableData: error事件恰一次且data為null後reject, 不寫入、不重設快取), 固定詞彙invalid data: must be a readable value,
    //複製處之catch不分辨原因、不轉出拋出者之文字
    let cloneIn = (mode, data) => {
        try {
            return { ok: true, data: cloneRows(data) }
        }
        catch (err) {
            return { ok: false, res: procUnreadableData(mode) }
        }
    }

    //isNoPk, 未帶主鍵: 僅undefined、null與空字串(含鍵不存在), 以===比對而不呼叫被檢測值之任何方法或陷阱;
    //給了其他值(數字、布林、物件、陣列、String包裝物件、Symbol、BigInt等非字串)者屬給了而不合格: 不補值亦不替換, 原樣留給其後之chkPk依固定詞彙拒絕
    //(主鍵為資料之身分, 呼叫端給了錯值卻換成新主鍵寫入, 事後無從對應); 不可改用isestr等語意可隨wsemi版本改變之判斷函數(R-PKGIVEN-01)
    let isNoPk = (id) => {
        return id === undefined || id === null || id === ''
    }

    //isOwnPk, 列(已cloneDeep之複本)之id是否為自有可列舉之屬性(帳本R-PKOWN-01): 主鍵只認自有可列舉之資料屬性,
    //繼承(原型鏈上, 如Object.create({ id })或類別原型上之getter/資料屬性)者視為未帶: cloneDeep保留原型, 故get(v, 'id')會讀得原型上之值而判為已帶,
    //但lmdb之值編碼只存自有屬性, 結果為寫入無id欄之列(主鍵遺失), 或與資料庫內同值之既有列衝突/覆寫/刪除;
    //自有不可列舉者於複製時已不被複製(cloneDeep只取自有可列舉鍵), 故於複本上不會出現, 此處以propertyIsEnumerable兼判之;
    //只在需要分辨時才呼叫(先以既有路徑getIdIn取值, 值為未帶者免查), 且propertyIsEnumerable不呼叫getter、不讀值, 不致多讀有效輸入
    let isOwnPk = (v) => {
        return Object.prototype.propertyIsEnumerable.call(v, 'id')
    }

    //setPk, 於列(已cloneDeep之複本, procPk已確認為物件)補上主鍵值: 非自有可列舉者(缺此屬性、繼承者)以defineProperty定義自有可列舉之資料屬性, 遮蔽原型上之值,
    //不得以賦值(v.id = id): 原型上之id為唯讀(frozen)或僅有getter者, 嚴格模式下賦值會拋TypeError, 賦值亦會觸發原型上之setter而不產生自有屬性;
    //自有可列舉者(含值為undefined、null、空字串)維持賦值
    let setPk = (v, id) => {
        if (isOwnPk(v)) {
            v.id = id
            return
        }
        Object.defineProperty(v, 'id', { value: id, writable: true, enumerable: true, configurable: true })
    }

    //procPk, 依autoGenPk處理各數據之主鍵, 供insert、insertBulk與save共用
    //各筆須為物件: 陣列、Date、Map、Set等經編碼後不保留id欄位, 寫入後無從以主鍵管理, 屬呼叫端未履行契約之整批性錯誤;
    //未帶主鍵者: id為未帶之值(isNoPk: undefined、null、空字串、無此鍵), 或id非自有可列舉之屬性(繼承, 帳本R-PKOWN-01, 不論繼承值為何);
    //autoGenPk為true時未帶主鍵者補值, 給了者(自有可列舉)原樣; 為false時不補值, 未帶主鍵者屬呼叫端未履行契約, 拋出為整批性錯誤,
    //且檢查於任何寫入之前完成, 故不會有部份筆數已寫入而整批失敗之情形; 給了而非字串者不隨autoGenPk改變, 皆留給getWellFormedMsg(chkPk)拒絕
    //先以既有路徑取值(getIdIn), 值為未帶者短路而不查描述子(isNoPk為真即不呼叫isOwnPk; 補值時setPk另查一次以選定寫入方式), 故有效輸入之讀取次序與次數同修前
    let procPk = (data, fnName) => {
        each(data, function(v, k) {
            if (!isobj(v)) {
                //v為呼叫端給的值: isobj回false後以chkReadable分辨「不可讀」與「非物件」(R-READABLE-01);
                //v為資料複製後之複本之元素, 僅「複製後型別標籤才變為不可讀」者(如原型上之一次性Symbol.toStringTag存取器)可達; 與頂層不可讀同一固定詞彙與通道(invalid data, error事件之data為null, 全族口徑A3與A4)
                if (chkReadable(v) !== '') {
                    throw mkInErr(getUnreadableMsg('data'))
                }
                throw mkErr(`can not ${fnName} by data[${k}] which is not an object`)
            }
        })
        if (autoGenPk) {
            return map(data, function(v) {
                if (isNoPk(getIdIn(v)) || !isOwnPk(v)) {
                    setPk(v, genIDSeq())
                }
                return v
            })
        }
        each(data, function(v, k) {
            if (isNoPk(getIdIn(v)) || !isOwnPk(v)) {
                throw mkErr(`can not ${fnName} by data[${k}] without valid id when autoGenPk is false`)
            }
        })
        return data
    }

    //chkPk, 主鍵之檢核, 回傳null(合格)或固定原因字串(不回顯值), 供寫入前(procWellFormed)、selectByPk與del共用:
    //空字串非有效主鍵(同isestr); 其餘依wsemi之chkOrmStr: 非字串、含NUL(主鍵併入NUL, 與find同標準)、含孤立代理字元(經lmdb值編碼後id欄被改寫為三個U+FFFD,
    //讀回之id無法再定址該列, 且鍵本身為CESU-8而不與U+FFFD之鍵相撞, 故寫入之id與讀回之id不同)
    let chkPk = (id) => {
        if (id === '') {
            return 'string is empty'
        }
        return chkOrmStr(id)
    }

    //hasCtl, 是否含U+0001～U+0004
    let ctls = [1, 2, 3, 4].map((n) => String.fromCharCode(n))
    let hasCtl = (id) => {
        return ctls.some((c) => id.includes(c))
    }

    //chkPkNew, 待寫入之主鍵之檢核, 除chkPk者外, 另拒絕長64以上而含U+0001～U+0004者(R-ROWKEY-01):
    //lmdb-js之鍵編碼(ordered-binary)於長64以上者不跳脫該些字元, 可與另一較短之主鍵編碼為同一鍵而取代其列, 走訪時亦還原為錯誤之鍵;
    //selectByPk與del不用本檢核, 令舊版所寫入者仍可讀取與刪除
    let chkPkNew = (id) => {
        let r = chkPk(id)
        if (r === null && id.length >= 64 && hasCtl(id)) {
            return 'string of 64 or more characters contains U+0001 to U+0004'
        }
        return r
    }

    //getWellFormedMsg, 檢核第k筆之主鍵與資料, 回傳null(合格)或錯誤訊息; 訊息為固定詞彙而不回顯值, 路徑含批次索引(單一物件呼叫之索引為data[0]),
    //與wsemi之cvOrmFind及案例表同詞彙:
    //  invalid id: <原因> at [data[<k>].id]
    //  invalid data: <原因> at [data[<k>].<路徑>]
    //1.作用於procPk之後(已cloneDeep並補主鍵)之複本, 且其後之判定、寫入皆只用該複本, 檢查之值即使用之值; 自有存取器於cloneDeep時已轉為資料屬性
    //2.同一筆主鍵先於資料; 資料(chkOrmData)檢鍵名與字串值(含巢狀物件、陣列、Map、Set、Error與RegExp之文字)之孤立代理字元, 值與鍵名之NUL不拒
    //3.不隨autoGenPk改變: 如實存放性檢核, 非格式偏好(同keyFits)
    let getWellFormedMsg = (v, k) => {
        let r = chkPkNew(getIdIn(v))
        if (r !== null) {
            return `invalid id: ${r} at [data[${k}].id]`
        }
        let e = chkOrmData(v, { root: `data[${k}]` })
        if (e !== null) {
            return `invalid data: ${e.reason} at [${e.path}]`
        }
        return null
    }

    //procWellFormed, 供insert與insertBulk於任何寫入之前檢核各筆: 任一筆不合格即拋出為整批性錯誤(以索引最小者為準)而不寫入任何一筆
    let procWellFormed = (data) => {
        each(data, function(v, k) {
            let msg = getWellFormedMsg(v, k)
            if (msg !== null) {
                throw mkErr(msg)
            }
        })
    }

    //maxKeySize, lmdb之鍵經編碼後之位元組數上限(預設1978)
    let maxKeySize = get(client, 'maxKeySize', 1978)

    //keyFits, 鍵經lmdb之鍵編碼後之位元組數是否不超過maxKeySize, 寫入側與讀取側共用同一判定
    //以lmdb公開匯出之keyValueToBuffer量測, 與lmdb之判定一致(首字元碼小於28者多1位元組跳脫, 中文每字3位元組);
    //其暫存緩衝區為8192位元組, 超過者拋錯, 必超過maxKeySize
    let keyFits = (key) => {
        let n = -1
        try {
            n = keyValueToBuffer(key).length
        }
        catch (err) {
            n = -1
        }
        return n >= 0 && n <= maxKeySize
    }

    //toStored, 實際交給編碼器之列: 去除值為undefined之欄(R-UNDEF-01), 型別陣列與DataView換為其位元組(R-VIEWBYTES-01), 含Blob者拋出errBlob; 不改寫輸入
    let toStored = (v) => {
        return viewsToBytes(dropUndefined(v))
    }

    //chkRowId, row為第k筆實際寫入之列(見toStored), 其id與主鍵不同(含沒有自有之id)者拋錯, 否則回傳row(R-ROWKEY-01): 不同者存入後不能以列內之id查得,
    //來源為toJSON所回傳者: insert與insertBulk之類別實例, 與三個寫入函數之自有toJSON函數且自有constructor欄之物件
    let chkRowId = (row, id, fnName, k) => {
        if (!isobj(row) || !isOwnPk(row) || row.id !== id) {
            throw mkErr(`can not ${fnName} by data[${k}] whose toJSON does not keep the id`)
        }
        return row
    }

    //getBlobMsg, 第k筆含Blob之整批性錯誤之訊息(R-VIEWBYTES-01), 固定詞彙而不回顯值, 供insert、insertBulk與save共用
    let getBlobMsg = (fnName, k) => {
        return `can not ${fnName} by data[${k}] which contains a Blob`
    }

    //procBlob, 供save於任何寫入之前檢查各筆不含Blob, 任一筆含之即拋出為整批性錯誤; 只取自有可列舉欄位, 同其後實際寫入者
    //其餘之拋錯(如toJSON拋錯)不在此回報, 由該筆之寫入以既有通道回報(該筆ok為0)
    let procBlob = (data, fnName) => {
        each(data, function(v, k) {
            try {
                toStored({ ...v })
            }
            catch (err) {
                if (err === errBlob) {
                    throw mkErr(getBlobMsg(fnName, k))
                }
            }
        })
    }

    //procWritable, 供insert與insertBulk於任何寫入之前檢查各筆可寫入, 任一筆不可寫入即拋出為整批性錯誤而不寫入任何一筆
    //1.主鍵經lmdb之鍵編碼後之位元組數不可超過maxKeySize: 超過者lmdb於寫入呼叫內同步拋錯, insert一次排入多筆條件寫入,
    //  拋錯前已排入者仍於其後提交(部份寫入且reject當下不可見); 壞鍵為該事件迴圈之第一筆寫入時, lmdb-js之close()不等候其已排程之批次,
    //  該批次於關閉後啟動寫入而拋出未捕捉例外, 行程崩潰
    //2.數據須可被編碼(如Symbol、超出64位元之BigInt、循環參照不可編碼): 編碼同樣於寫入呼叫內同步執行, 理由同上; 不得含Blob, 編碼器會存為空物件而不報錯
    //訊息以lmdb或編碼器之原訊息為後綴, 與lmdb原本拋出者一致而可辨識
    //3.列之id須與主鍵相同(見chkRowId)
    //回傳各筆實際寫入之列, 檢查與寫入皆用同一份; 輸入之data不被改寫, 供事件使用
    let procWritable = (data, fnName) => {
        return map(data, function(v, k) {
            if (!keyFits(v.id)) {
                throw mkErr(`can not ${fnName} by data[${k}], Key size is larger than the maximum key size (${maxKeySize})`)
            }
            let row = null
            try {
                row = toStored(v)
                client.encoder.encode(row)
            }
            catch (err) {
                if (err === errBlob) {
                    throw mkErr(getBlobMsg(fnName, k))
                }
                //訊息後綴為編碼器之原訊息(外來值), 經diag.mask後與固定前綴組成本套件之錯誤
                throw mkErr(`can not ${fnName} by data[${k}], ${outMsg(err)}`)
            }
            return chkRowId(row, v.id, fnName, k)
        })
    }

    //toRead, 列存入後讀回之內容; encode回傳者為編碼器重複使用之緩衝區, 複製後才解碼
    let toRead = (v) => {
        return client.encoder.decode(Buffer.from(client.encoder.encode(toStored(v))))
    }

    //isSameStored, 兩列存入後之內容是否相同(R-SAMESTORED-01): 兩者相同即止, 否則以待寫入者存入後讀回之內容比對,
    //編碼器會改變之值(Set、RegExp、類別實例、負零、型別陣列等)同值再存才不計為變更;
    //兩側皆再經toStored去除值為undefined之欄: 舊版所寫入之列可含之, 此等列於其他內容相同時不改寫, 於下一次實際寫入時去除;
    //不用lodash之isEqual: 其不分Map之鍵值互換與Map內陣列之次序, 且遇自有鍵__wrapped__拋錯;
    //讀取拋錯或不能編碼者視為不同, 由其後之寫入以既有通道回報
    let isSameStored = (vm, vv) => {
        try {
            return isDeepStrictEqual(vm, vv) || isDeepStrictEqual(toStored(toRead(vm)), toStored(vv))
        }
        catch (err) {
            return false
        }
    }

    //getValue, mode為呼叫之操作別, 供已關閉時之錯誤訊息使用
    //讀取之錯誤(如已關閉、數據無法解碼)不可攔下回null, 否則與[查無資料]同形, 須交由呼叫端之錯誤處理;
    //lmdb-js於查無數據時回undefined而不拋錯, 故會拋出者皆為真錯誤
    let getValue = async (key, mode) => {
        prepareRead(mode)

        //鍵超過lmdb之鍵長上限者必不存在, 視為未命中而不呼叫lmdb之讀取: 其讀取API以4096位元組之緩衝寫鍵,
        //4093位元組起拋錯, 否則同為不存在之鍵將依長度而回未命中或錯誤; 須於prepareRead之後, 令已關閉之判斷優先
        if (!keyFits(key)) {
            return undefined
        }

        let v = client.get(key)

        //含U+0001～U+0004之主鍵可與另一主鍵編碼為同一鍵(見chkPkNew), 所得為他列者視為未命中
        if (hasCtl(key) && isobj(v) && v.id !== key) {
            return undefined
        }

        return v
    }

    /**
     * 查詢數據
     *
     * 條件find僅支援系列白名單(規則同delAll之第1-3點，見delAll)，與delAll共用同一檢核，select(find)命中之數據即delAll(find)刪除之數據
     *
     * 讀取範圍: 條件之最上層或最上層$and之任一項，對id為字串等值({id:'a'})、$eq字串或$in全為字串({id:{$in:['a','b']}})者，只讀取該些主鍵之列再判定其餘條件，耗時不隨整表列數增加；
     * 其餘條件(未限定id、id只在$or內、$ne、$gt等)與id含U+FFFD者，以及useCache為true而尚無快取時，讀取整表。
     * 回傳之列與次序不因讀取範圍而異(次序為主鍵經LMDB鍵編碼後之位元組序，非$in之給定次序；$in內重複之主鍵只回傳一列)，惟有兩點:
     * 1. 只讀取給定主鍵之列者，他列無法解碼時不受影響；讀取整表者整批reject。
     * 2. 只讀取給定主鍵之列者以鍵查找，鍵與列內id不同之列(他方直接寫入，或1.0.126以前存入toJSON所回傳之另一id者)不能以其列內id查得，須以其他欄位為條件。
     *
     * 讀取整表時每讀一段(200列或4毫秒，擇先到者)即讓出主執行緒，令其他請求與計時器得以執行；未滿200列而於4毫秒內讀完者不讓出。
     * 1. 結果為同一時點之內容，讀取期間之寫入與刪除不影響該次結果。
     * 2. 同一程序內(各實例合計)同時進行之分段讀取至多4個，超過者依先後排隊。時點為呼叫當下，排隊者則為輪到其讀取時，皆含呼叫前已提交之資料。
     * 3. 讀取或排隊期間呼叫close()者，該次照常完成，close()等其完成後才關閉。
     * 4. useCache為true者，交出前之複製不分段，期間佔用主執行緒。
     *
     * @memberOf WOrmLmdb
     * @param {Object} [find={}] 輸入查詢條件物件(系列白名單，規則同delAll之第1-3點); 未給、undefined或{}回傳全部數據; 非條件物件或白名單外運算子整批reject
     * @returns {Promise} 回傳Promise，resolve回傳數據，reject回傳錯誤訊息
     */
    async function select(find = {}) {

        //check client, 已關閉(含關閉進行中)為終態, 於任何檢查與寫入之前先行攔下(T4: 實例已關閉屬整批性錯誤)
        if (isClosed()) {
            return procClosed('select', null)
        }

        //fc, 條件之入口檢核(R-FIND-01): 入口順序為closed→find檢核→讀取, 不合者依T10.3先發出error事件再reject(訊息原樣, 不經下方讀取階段之錯誤處理),
        //其後一律只用檢核所回傳之全新複本(null原型, 與呼叫端之find脫勾), 不再讀取呼叫端之find
        let fc = null
        try {
            fc = cvOrmFind(find)
        }
        catch (err) {
            emitError('select', null, err)
            return Promise.reject(err)
        }

        let isErr = false
        let res = null

        try {

            //res, 命中之列
            res = await getData('select', fc)

            //check
            if (!isarr(res)) {
                isErr = true
                res = `can not select by find[${JSON.stringify(fc)}]`
            }

        }
        catch (err) {
            isErr = true
            res = outErr(err)
        }
        // console.log('res', res)

        //check
        if (isErr) {

            //emit, 整批性錯誤須於reject之前發出
            emitError('select', null, res)

            return Promise.reject(res)
        }

        return res
    }

    /**
     * 由主鍵查詢單筆數據，因直接由LMDB取值，不需如select提取全表數據再過濾，故數據量大時效能較佳
     * 註: 本套件之主鍵欄位固定為id，尚未支援指定其他欄位為主鍵
     *
     * @memberOf WOrmLmdb
     * @param {String} pk 輸入主鍵值字串，本套件之主鍵欄位為id；給了而非字串(數字、String包裝物件等)或不合格(空字串、含NUL或孤立代理字元)者視為無效主鍵而回傳null，讀取即拋錯之值(如已撤銷之Proxy、Symbol.toStringTag拋錯者)則reject(invalid pk: must be a readable value，error事件恰一次)
     * @returns {Promise} 回傳Promise，resolve回傳數據物件，若無此主鍵則回傳null(主鍵經LMDB鍵編碼後超過1978位元組者必不存在，亦回傳null；主鍵含NUL或孤立代理字元者亦回傳null，不reject)，reject回傳錯誤訊息
     */
    async function selectByPk(pk) {

        //check client, 已關閉(含關閉進行中)為終態, 於任何檢查與寫入之前先行攔下(T4: 實例已關閉屬整批性錯誤)
        if (isClosed()) {
            return procClosed('selectByPk', null)
        }
        let isErr = false
        let res = null

        try {

            //check, pk為呼叫端給的值: isestr回false後以chkReadable分辨「不可讀」與「型別不符」(R-READABLE-01),
            //不可讀者(已撤銷之Proxy、Symbol.toStringTag拋錯者等)走錯誤路徑(error事件恰一次後reject, 固定詞彙), 不被判為無效主鍵而回null; 可讀而非字串者視為查無數據
            if (!isestr(pk)) {
                if (chkReadable(pk) !== '') {
                    throw mkErr(getUnreadableMsg('pk'))
                }
                return null
            }

            //check, 含NUL或孤立代理字元之主鍵亦屬無效(chkPk): 孤立代理字元於值編碼後被改寫, 此類主鍵不可能由本套件寫入(寫入側已拒收), 回null而不reject, 不發出error事件
            if (chkPk(pk) !== null) {
                //未給有效主鍵值視為查無數據
                return null
            }

            //查找資料表內pk, 讀取之錯誤(含已關閉)由下方catch轉為reject
            let v = await getValue(pk, 'selectByPk')

            //check, 判定基準與insert、save、del內對既有數據之認定一致
            if (iseobj(v)) {
                res = v
            }
            else {
                //不存在此主鍵, 回傳null
                res = null
            }

        }
        catch (err) {
            isErr = true
            res = outErr(err)
        }

        //check
        if (isErr) {

            //emit, 整批性錯誤須於reject之前發出
            emitError('selectByPk', null, res)

            return Promise.reject(res)
        }

        return res
    }

    /**
     * 插入數據
     *
     * @memberOf WOrmLmdb
     * @param {Object|Array} data 輸入數據物件或陣列；id給了而非字串者整批reject(invalid id: not a string at [data[k].id])而不替換為新主鍵，id為繼承(原型鏈上)或自有不可列舉者視為未帶(autoGenPk為true補新主鍵、為false整批reject，不以繼承值為主鍵)，讀取即拋錯者(含巢狀之成員)整批reject(invalid data: must be a readable value)
     * @param {Object} [option={}] 輸入設定物件，預設為{}；讀取即拋錯者(如已撤銷之Proxy)整批reject(invalid option: must be a readable value)，其成員為拋錯之存取器者同樣轉固定詞彙(invalid option.<鍵>: must be a readable value，不轉出存取器拋出之文字)
     * @param {Boolean} [option.returnList=false] 輸入是否改回傳逐筆結果布林值，預設false；非布林值忽略並用預設，讀取即拋錯者(含存取器拋錯)整批reject(invalid option.returnList: must be a readable value)。給true時回傳與輸入等長保序之陣列，各筆為{n,nInserted,ok}，nInserted為1即該筆為新增；聚合計數只回答有幾筆是新的，逐筆結果方能回答是哪幾筆，供下游僅對新資料執行昂貴動作。回傳形式由呼叫點靜態決定，共用之結果處理程式碼不可跨不同取值之呼叫點混用
     * @returns {Promise} 回傳Promise，resolve依returnList回傳插入結果：預設回傳聚合物件{n,nInserted,ok}，n為輸入筆數、nInserted為實際插入筆數；returnList為true時回傳逐筆陣列，各筆n恆為1(主鍵命中或經插入)、ok恆為1(insert之錯誤皆屬整批性而reject，不進逐筆)；reject回傳錯誤訊息。整批性錯誤(實例已關閉、autoGenPk為false而未帶主鍵、id給了而非字串[invalid id: not a string at [data[k].id]]、輸入不可讀[invalid data、invalid option或invalid option.returnList: must be a readable value]、數據元素非物件、主鍵含NUL或孤立代理字元[invalid id: 原因 at [data[k].id]]、資料之鍵名或字串值含孤立代理字元[invalid data: 原因 at [data[k].路徑]]、主鍵經LMDB鍵編碼後超過1978位元組、數據無法序列化)皆於任何寫入之前檢出而reject，不寫入任何一筆
     */
    async function insert(data, option = {}) {

        //check client, 已關閉(含關閉進行中)為終態, 於任何檢查與寫入之前先行攔下(T4: 實例已關閉屬整批性錯誤)
        if (isClosed()) {
            return procClosed('insert', data)
        }
        let isErr = false

        //returnList, option為呼叫端給的值(R-READABLE-01): 不可讀者(option本身或returnList之值)依原失敗通道(error事件恰一次後reject, 不寫入)以固定詞彙拒絕, 不被忽略而改用預設
        let returnList = false
        try {
            returnList = getOptBol(option, 'returnList', false)
        }
        catch (err) {
            return rejectIn('insert', err)
        }

        //check
        if (!hasRows(data)) {
            //data為呼叫端給的值: 判斷函數回false後以chkReadable分辨「不可讀」與「輸入無效」(R-READABLE-01), 不可讀者依原失敗通道拒絕而非當成輸入無效
            if (isUnreadableData(data)) {
                return procUnreadableData('insert')
            }
            if (returnList) {
                //輸入無效, 對齊save與del之T5規定回傳空陣列
                return []
            }
            return {
                n: 0,
                nInserted: 0,
                ok: 1,
            }
        }

        //cloneDeep, 與外部數據脫勾; 無法複製之輸入(巢狀不可讀值、過深之巢狀等)同屬整批性錯誤, 一律依入口階段之失敗通道(見cloneIn: error事件恰一次且data為null後reject), 於任何寫入之前
        let dc = cloneIn('insert', data)
        if (!dc.ok) {
            return dc.res
        }
        data = dc.data

        //res
        let res = null
        try {

            //check
            if (!isarr(data)) {
                data = [data]
            }

            //check id
            data = procPk(data, 'insert')

            //check well-formed, 主鍵(併入NUL)與資料之孤立代理字元, 須於任何寫入之前完成, 只用上方cloneDeep之複本
            procWellFormed(data)

            //check writable, 須於任何寫入之前完成, 其後之寫入呼叫不再同步拋錯, 故不會部份寫入
            let rows = procWritable(data, 'insert')

            //each
            //ifNoExists, 由LMDB於同一寫交易內原子完成[檢查v.id未存在]與[寫入], 併發時同一v.id僅有一次成功,
            //同批含重複v.id時亦僅首筆成功, 故不逐筆await而一次送出, 由LMDB寫執行緒依序處理並合併為批次寫交易
            //注意: 回調函數須為同步函數, 且client.put須於回調函數內直接呼叫,
            //若將client.put置於await之後, 該寫入會逸出條件批次而變成無條件寫入, 並使回傳值與實際狀態不一致
            let nAll = size(data)
            let ltdone = await Promise.all(map(data, function(v, k) {
                // console.log(v)
                return client.ifNoExists(v.id, () => {
                    client.put(v.id, rows[k])
                })
            }))

            //nPush
            let nPush = 0
            each(ltdone, function(done) {
                if (done) {
                    //未存在v.id, 已寫入
                    nPush++
                }
                else {
                    //已存在v.id則不push
                }
            })

            //res
            if (returnList) {
                //逐筆結果, 與輸入等長保序, 元素沿用逐筆結果之家族形狀(同save與del之元素)
                //n恆為1(主鍵命中既有或經插入而產生), ok恆為1(insert之錯誤皆屬整批性而reject, 不進逐筆),
                //資訊由nInserted承載, filter(v=>v.nInserted===1)之長度必等於聚合模式之nInserted
                res = map(ltdone, function(done) {
                    return {
                        n: 1,
                        nInserted: done ? 1 : 0,
                        ok: 1,
                    }
                })
            }
            else {
                res = {
                    n: nAll,
                    nInserted: nPush,
                    ok: 1,
                }
            }

        }
        catch (err) {
            isErr = true
            res = outErr(err)

            //入口階段之拒絕(元素不可讀, mkInErr): error事件之data為null
            if (inErrs.has(err)) {
                data = null
            }
        }

        //update, 不能保證插入多少, 一律重設快取
        dropCache()

        //emit, 於change可能須使用select, 故須放在重設快取之後
        if (!isErr) {
            emitChange('insert', data, res)
        }

        //check
        if (isErr) {

            //emit, 整批性錯誤須於reject之前發出
            emitError('insert', data, res)

            return Promise.reject(res)
        }

        return res
    }

    /**
     * 批次插入數據，全批視為一個單位，全部插入成功或一筆都不寫入；主鍵衝突以外之整批性錯誤(同insert)亦於任何寫入之前檢出而reject
     * 註: 本函數非insert之加速版，兩者衝突政策不同。insert於主鍵已存在時跳過該筆而整批ok為1，
     * 本函數則整批reject且不寫入任何一筆；同批含重複主鍵者亦視為衝突。確無衝突時兩者結果相同
     * 註: 於本套件不會較insert快，因insert本即以Promise.all一次送出全部條件寫入而非逐筆await，
     * 提供本函數係為與其他w-orm系列套件維持同一組函數，令呼叫端得於各套件間替換而不須改寫呼叫
     *
     * @memberOf WOrmLmdb
     * @param {Object|Array} data 輸入數據物件或陣列；id給了而非字串者整批reject(invalid id: not a string at [data[k].id])而不替換為新主鍵，id為繼承(原型鏈上)或自有不可列舉者視為未帶(autoGenPk為true補新主鍵、為false整批reject，不以繼承值為主鍵)，讀取即拋錯者(含巢狀之成員)整批reject(invalid data: must be a readable value)
     * @returns {Promise} 回傳Promise，resolve回傳插入結果物件{n,nInserted,ok}，n為輸入筆數、nInserted成功時恆等於n，任一筆主鍵已存在則reject回傳錯誤訊息；主鍵含NUL或孤立代理字元、資料之鍵名或字串值含孤立代理字元者同insert整批reject
     */
    async function insertBulk(data) {

        //check client, 已關閉(含關閉進行中)為終態, 於任何檢查與寫入之前先行攔下(T4: 實例已關閉屬整批性錯誤)
        if (isClosed()) {
            return procClosed('insertBulk', data)
        }
        let isErr = false

        //check
        if (!hasRows(data)) {
            //data為呼叫端給的值: 判斷函數回false後以chkReadable分辨「不可讀」與「輸入無效」(R-READABLE-01), 不可讀者依原失敗通道拒絕而非當成輸入無效
            if (isUnreadableData(data)) {
                return procUnreadableData('insertBulk')
            }
            return {
                n: 0,
                nInserted: 0,
                ok: 1,
            }
        }

        //cloneDeep, 與外部數據脫勾; 無法複製之輸入(巢狀不可讀值、過深之巢狀等)同屬整批性錯誤, 一律依入口階段之失敗通道(見cloneIn: error事件恰一次且data為null後reject), 於任何寫入之前
        let dc = cloneIn('insertBulk', data)
        if (!dc.ok) {
            return dc.res
        }
        data = dc.data

        //res
        let res = null

        //pkConflict, 置於try外供catch分辨衝突與已關閉
        let pkConflict = null

        try {

            //check
            if (!isarr(data)) {
                data = [data]
            }

            //check id
            data = procPk(data, 'insertBulk')

            //check well-formed, 同insert
            procWellFormed(data)

            //check writable, 交易回滾雖已保證全無寫入, 仍於寫入前檢出以與insert之訊息一致
            let rows = procWritable(data, 'insertBulk')

            //nAll
            let nAll = size(data)

            //childTransaction, 全有全無由交易回滾保證
            //註: 非同步之client.transaction於中止時並不回滾, 實測其內之put仍會落盤, 故此處須用childTransaction
            //註: 交易內之讀取讀得到同一交易稍早之put, 故同批含重複主鍵者亦會於此被偵測為衝突
            //註: 存在與否採鍵層判定(doesExist只判鍵而不解碼數據), 與insert之ifNoExists一致
            await client.childTransaction(() => {
                for (let [k, v] of data.entries()) {
                    if (client.doesExist(v.id)) {
                        pkConflict = v.id
                        return ABORT
                    }
                    client.put(v.id, rows[k])
                }
            })

            //check, 衝突則整批視為失敗, 交易已回滾故無任何寫入
            if (isestr(pkConflict)) {
                throw mkErr(`can not insertBulk by existed id[${pkConflict}]`)
            }

            //res, 未衝突則全數插入, 故nInserted恆等於n
            res = {
                n: nAll,
                nInserted: nAll,
                ok: 1,
            }

        }
        catch (err) {
            isErr = true
            res = outErr(err)

            //入口階段之拒絕(元素不可讀, mkInErr): error事件之data為null
            if (inErrs.has(err)) {
                data = null
            }

            //入口通過後才close者, childTransaction之回調延後執行而遇關閉, lmdb回報Database is closed,
            //統一為已關閉之訊息(T4: 訊息明示closed); 主鍵衝突者交易已實際執行, 保留其衝突訊息
            if (isClosed() && !isestr(pkConflict)) {
                res = mkErr(getClosedMsg('insertBulk'))
            }

        }

        //update, 不能保證插入多少, 一律重設快取
        dropCache()

        //emit, 於change可能須使用select, 故須放在重設快取之後
        if (!isErr) {
            emitChange('insertBulk', data, res)
        }

        //check
        if (isErr) {

            //emit, 整批性錯誤須於reject之前發出
            emitError('insertBulk', data, res)

            return Promise.reject(res)
        }

        return res
    }

    /**
     * 儲存數據
     *
     * 預設以主鍵為準更新既有數據：有給之欄位以新值整個取代，不分純量、陣列、物件，不往內合併；未給之欄位(含值為undefined者)保留，故無法刪除欄位；
     * option.merge給false則改為整筆覆寫：各筆於同一個LMDB寫交易內以輸入整筆取代既有數據，舊數據中不在輸入內(含值為undefined)之鍵不保留，
     * 不經刪除故無[刪後插前]之空窗，寫入失敗(如數據無法序列化)時原數據仍在。merge為w-orm-lmdb之選項，系列其他後端未提供。
     * 存入內容為輸入經LMDB編碼器往返後之結果，型別與欄名之保真範圍同insert與預設save(如Set讀回為陣列，自有欄名__proto__與__proto_會併為一鍵)
     * 比對與寫入皆只用各筆最外層之自有可列舉欄位：類別實例等之原型上之欄位不存入，亦不影響[內容相同不寫入]之判定
     *
     * @memberOf WOrmLmdb
     * @param {Object|Array} data 輸入數據物件或陣列；id給了而非字串者該筆ok為0並附err(invalid id: not a string at [data[k].id])而不替換為新主鍵，id為繼承(原型鏈上)或自有不可列舉者視為未帶(autoGenPk為true補新主鍵、為false整批reject，不以繼承值覆寫同值之既有列)，讀取即拋錯者(含巢狀之成員)整批reject(invalid data: must be a readable value)
     * @param {Object} [option={}] 輸入設定物件，預設為{}；讀取即拋錯者(如已撤銷之Proxy)整批reject(invalid option: must be a readable value)，其成員(autoInsert、merge)為拋錯之存取器，或其值本身不可讀者，同樣整批reject(invalid option.<鍵>: must be a readable value，不轉出存取器拋出之文字；error事件恰一次且data為null，不寫入)
     * @param {boolean} [option.autoInsert=true] 輸入是否於儲存時發現原本無數據，則自動改以插入處理，預設為true；僅嚴格給false才不插入，其餘值(含null、0、''、NaN)一律視同true。merge為false時同樣適用，已有數據者不受影響
     * @param {boolean} [option.merge=true] 輸入已有數據時是否保留輸入未給之欄位，預設為true(有給之欄位整個取代，未給者保留)；僅嚴格給false才改為整筆覆寫(存入者恰為該筆輸入之內容)，其餘值(含null、0、'false')一律視同true。覆寫時[內容相同不寫入]之基準為輸入與既有數據相同
     * @returns {Promise} 回傳Promise，resolve回傳與輸入等長之儲存結果陣列，各筆為{n,nInserted,nModified,ok}，n為主鍵命中筆數(主鍵經LMDB鍵編碼後超過1978位元組者視為未命中)，單筆失敗者(如主鍵含NUL或孤立代理字元[invalid id: 原因 at [data[k].id]]、資料之鍵名或字串值含孤立代理字元[invalid data: 原因 at [data[k].路徑]]、須插入而主鍵超過上述上限、數據無法序列化)ok為0並附err，reject回傳錯誤訊息；數據元素非物件、含Blob等整批性錯誤於任何寫入之前reject；處理中途發生整批性錯誤(如操作進行中被close)時整批reject，先前已處理之筆不回滾且其逐筆事件不發出，呼叫端須重新讀取確認
     */
    async function save(data, option = {}) {

        //check client, 已關閉(含關閉進行中)為終態, 於任何檢查與寫入之前先行攔下(T4: 實例已關閉屬整批性錯誤)
        if (isClosed()) {
            return procClosed('save', data)
        }
        let isErr = false

        //check
        let bRows = hasRows(data)
        if (!bRows && isUnreadableData(data)) {
            //data為呼叫端給的值: 判斷函數回false後以chkReadable分辨「不可讀」與「輸入無效」(R-READABLE-01), 不可讀者依原失敗通道拒絕而非當成輸入無效
            return procUnreadableData('save')
        }

        //autoInsert與isOverwrite, option為呼叫端給的值: option不可讀(已撤銷之Proxy等)、其成員為拋錯之存取器或值本身不可讀者依原失敗通道(error事件恰一次且data為null後reject, 不寫入)以固定詞彙拒絕(R-READABLE-01, 全族口徑A1與A2);
        //二者皆只有嚴格等於false者才改變預設行為, 其餘(未給、true與可讀之非布林值)一律用預設:
        //autoInsert: false者不插入; isOverwrite: option.merge為false者為整筆覆寫, 其餘只取代有給之欄;
        //選項取值拋錯屬整批性錯誤而先發出error事件(T10.3), 且於任何寫入之前
        let autoInsert = true
        let isOverwrite = false
        try {
            autoInsert = getOptBol(option, 'autoInsert', true)
            isOverwrite = !getOptBol(option, 'merge', true)
        }
        catch (err) {
            return rejectIn('save', err)
        }

        //check, 無數據者於選項檢核之後才回傳(R-EMPTYOPT-01)
        if (!bRows) {
            return []
        }

        //cloneDeep, 與外部數據脫勾; 無法複製之輸入(巢狀不可讀值、過深之巢狀等)同屬整批性錯誤, 一律依入口階段之失敗通道(見cloneIn: error事件恰一次且data為null後reject), 於任何寫入之前
        let dc = cloneIn('save', data)
        if (!dc.ok) {
            return dc.res
        }
        data = dc.data

        //res
        let res = null

        //evs, 逐筆之事件先緩存, 待整批定案(resolve)後依序發出; 整批性錯誤而reject者不發出(T10.1第1條、T10.2)
        let evs = []

        try {

            //check
            if (!isarr(data)) {
                data = [data]
            }

            //check id
            data = procPk(data, 'save')

            //check Blob, 任一筆含Blob者整批reject, 須於任何寫入之前完成
            procBlob(data, 'save')

            //msgs, 各筆主鍵(併入NUL)與資料之良構檢核結果(合格者為null), 於任何讀取與寫入之前完成, 只用上方cloneDeep之複本;
            //save為逐筆函數, 不合格者僅該筆失敗(ok為0並附err), 同批其他筆照常處理
            let msgs = map(data, function(v, k) {
                return getWellFormedMsg(v, k)
            })

            //pmSeries, 回呼之第二參數為批次索引
            res = await pmSeries(data, async(v, k) => {

                //rest
                let rest = null

                //inserted, 供emit使用
                let inserted = false

                try {

                    //不合格者以該筆失敗回報(下方catch組成ok為0之結果), 先於該筆之任何讀取與寫入
                    if (msgs[k] !== null) {
                        throw mkErr(msgs[k])
                    }

                    //vo, 只含v之自有可列舉欄位之淺複本(自有存取器已於cloneDeep轉為資料屬性), 其後之比對與寫入一律用之:
                    //v保留原型, 編碼器會改存原型上toJSON之結果
                    let vo = { ...v }

                    //vIn, 有給之欄: vo去除值為undefined者(R-MERGETYPE-01)
                    let vIn = Object.fromEntries(Object.entries(vo).filter((e) => e[1] !== undefined))

                    //getNew, 寫入後之列: 覆寫為待寫入物件本身(現值中不在其內之鍵不保留); 否則有給之欄以新值整個取代, 未給之欄保留現值
                    let getNew = (cur) => {
                        return isOverwrite ? vo : { ...cur, ...vIn }
                    }

                    //快速路徑, 先不開寫交易直接預讀, 內容相同者本就不須寫入, 可省去開啟寫交易之成本
                    //預讀值縱使已被其他寫入者更動而過期亦不影響正確性, 因內容相同時本次save等價於無操作,
                    //無操作可視為於預讀當下即已完成, 其後他人之寫入結果與[本次save先執行再輪到他人]相同
                    //前提為預讀所見不早於本次呼叫開始, 由getValue之讀前重設保證(含同一程序之其他實例與其他程序已提交者);
                    //若沿用呼叫前之快照, [預讀當下]將早於呼叫本身, 呼叫端於呼叫前已知之較新寫入會被略過而遺失
                    //註: 預讀僅用於判斷是否略過寫入, 不用於決定寫入內容, 寫入內容一律由交易內讀到之現值決定
                    let vp
                    try {
                        vp = await getValue(v.id, 'save')
                    }
                    catch (err) {
                        //已關閉者往外拋; 其餘錯誤放棄快速路徑而續走寫交易, 結果由交易內之讀取決定,
                        //快速路徑為省略寫交易之選擇性優化, 不可使原本可由寫交易完成之儲存失敗(如讀交易之reader slot不足)
                        if (isClosed()) {
                            throw err
                        }
                        vp = undefined
                    }
                    //內容相同之判定基準為[寫入後之列與現值相同], 隨merge而異(見getNew):
                    //覆寫不可保留未給之欄, 否則輸入為現值之子集(欲刪鍵)時會被誤判為無須寫入
                    if (iseobj(vp) && isSameStored(getNew(vp), vp)) {
                        //寫入後之列與現值相同不須寫入, 惟已命中v.id故n為1
                        return {
                            n: 1,
                            nInserted: 0,
                            nModified: 0,
                            ok: 1,
                        }
                    }

                    //existed, updated
                    let existed = false
                    let updated = false

                    //transaction, 由LMDB於同一寫交易內原子完成[查找v.id]與[取代寫入],
                    //併發時不會有兩方各自讀到同一舊值再各自寫入而導致遺失更新
                    //注意: 回調函數須為同步函數, client.get於寫交易內為同步取值, 不可使用await,
                    //若將client.get或client.put置於await之後, 該操作會逸出本交易而失去原子性
                    await client.transaction(() => {

                        //查找資料表內v.id, 鍵超過lmdb之鍵長上限者必不存在, 視為未命中而不呼叫lmdb之讀取(同getValue)
                        let vv = keyFits(v.id) ? client.get(v.id) : undefined

                        //existed
                        existed = iseobj(vv)

                        //check
                        if (existed) {
                            //已存在v.id

                            //未覆寫者再檢核一次, 令檢查之值即寫入之值; 不合格者交易中止, 該筆ok為0:
                            //入口之檢核會讀到原型上之存取器, 其被讀取時可改寫自有欄位, 故入口所檢核者與此處寫入者未必相同;
                            //只檢核來自輸入者(vIn), 不檢核現值vv之既有內容
                            if (!isOverwrite) {
                                let eIn = chkOrmData(vIn, { root: `data[${k}]` })
                                if (eIn !== null) {
                                    throw mkErr(`invalid data: ${eIn.reason} at [${eIn.path}]`)
                                }
                            }

                            //vm, 寫入後之列, 由同一寫交易內之put直接取代, 不經刪除, 故無[刪後插前]之空窗, put失敗(如數據無法序列化)時交易中止而原記錄仍在
                            let vm = getNew(vv)

                            //判定基準為[寫入後之列與現值相同], 而非[待寫入物件與現值全等],
                            //令nModified忠實反映資料庫端是否真的寫入, 僅給部份欄位且值皆相同者不應回報已修改
                            if (isSameStored(vm, vv)) {
                                //寫入後與現值相同不須寫入
                            }
                            else {
                                //寫入後與現值不同須更新

                                //put, 經toStored與chkRowId
                                client.put(v.id, chkRowId(toStored(vm), v.id, 'save', k))

                                updated = true
                            }
                        }
                        else {
                            //內容不存在, 若autoInsert則須插入
                            if (autoInsert) {

                                //put, 經toStored與chkRowId
                                client.put(v.id, chkRowId(toStored(vo), v.id, 'save', k))

                                inserted = true
                            }
                        }

                    })

                    //rest, nInserted與nModified恆存在, 無對應行為者給0
                    if (inserted) {
                        rest = {
                            n: 1,
                            nInserted: 1,
                            nModified: 0,
                            ok: 1,
                        }
                    }
                    else if (updated) {
                        rest = {
                            n: 1,
                            nInserted: 0,
                            nModified: 1,
                            ok: 1,
                        }
                    }
                    else {
                        //未寫入, 有二:
                        // 已存在v.id而內容相同不更新, 已命中故n為1
                        // 不存在v.id且未開啟autoInsert, 未命中故n為0
                        //n為v.id之命中筆數, 與nModified[實際更新筆數]分屬不同語義, 不可混用
                        rest = {
                            n: existed ? 1 : 0,
                            nInserted: 0,
                            nModified: 0,
                            ok: 1,
                        }
                    }

                }
                catch (err) {

                    //已關閉(含操作進行中被close)影響後續所有筆數, 屬整批性錯誤(T4), 往外拋令整批reject, 不降為該筆ok為0
                    if (isClosed()) {
                        throw mkErr(getClosedMsg('save'))
                    }

                    //交易回調內已設inserted, 惟交易失敗時未實際寫入, 須重設以免發出insert事件
                    inserted = false

                    //本筆失敗不中斷整批, 以ok為0並附err回報, 由呼叫端逐筆檢查; err於建立時經outMsg(外來值經diag.mask), 令change事件與回傳值同源
                    rest = {
                        n: 1,
                        nInserted: 0,
                        nModified: 0,
                        ok: 0,
                        err: outMsg(err),
                    }

                }

                //emit, 原autoInsert係轉呼叫insert故會發出insert事件, 此處維持既有行為,
                //須於交易外發出, 避免外部訂閱函數於寫交易內執行
                if (inserted) {

                    //update, 不能保證插入多少, 一律重設快取
                    dropCache()

                    //evs, 待整批定案後發出
                    evs.push(() => {
                        emitChange('insert', [v], rest)
                    })

                }

                //evs, 逐筆失敗之error事件, 待整批定案後發出, 每筆一次
                //此事件之發出不表示整批失敗, 整批仍resolve, 該筆以ok為0回報
                if (rest.ok === 0) {
                    evs.push(() => {
                        emitError('save', [v], rest.err)
                    })
                }

                return rest
            })

        }
        catch (err) {
            isErr = true
            res = outErr(err)

            //入口階段之拒絕(元素不可讀, mkInErr): error事件之data為null
            if (inErrs.has(err)) {
                data = null
            }
        }

        //update, 不能保證變更多少, 一律重設快取
        dropCache()

        //emit, 於change可能須使用select, 故須放在重設快取之後
        //逐筆事件依序先發出, 故必早於本整批change
        if (!isErr) {
            each(evs, (fn) => {
                fn()
            })
            emitChange('save', data, res)
        }

        //check
        if (isErr) {

            //emit, 整批性錯誤須於reject之前發出
            emitError('save', data, res)

            return Promise.reject(res)
        }

        return res
    }

    /**
     * 刪除數據
     *
     * nDeleted依刪除當下該筆是否存在決定：同一程序內多方同時刪除同一筆者只有一方得1，其餘為{n:0,nDeleted:0,ok:1}(同主鍵未命中)，故nDeleted為1即表示該筆由本次呼叫刪除。
     *
     * @memberOf WOrmLmdb
     * @param {Object|Array} data 輸入數據物件或陣列；id非字串(含未給)者該筆ok為0並附err，id為繼承(原型鏈上)或自有不可列舉者視為未給(同樣ok為0並附invalid id: not a string，不刪除庫內與繼承值同值之列)，讀取即拋錯者(含巢狀之成員)整批reject(invalid data: must be a readable value)
     * @returns {Promise} 回傳Promise，resolve回傳與輸入等長之刪除結果陣列，各筆為{n,nDeleted,ok}，n為主鍵命中筆數(主鍵經LMDB鍵編碼後超過1978位元組者視為未命中)，單筆失敗或未給有效id者(id未給、非字串、空字串、含NUL或孤立代理字元，err為invalid id: 原因 at [data[k].id]，不回顯值)ok為0並附err，reject回傳錯誤訊息；處理中途發生整批性錯誤(如操作進行中被close)時整批reject，先前已刪除之筆不回滾且其逐筆事件不發出，呼叫端須重新讀取確認
     */
    async function del(data) {

        //check client, 已關閉(含關閉進行中)為終態, 於任何檢查與寫入之前先行攔下(T4: 實例已關閉屬整批性錯誤)
        if (isClosed()) {
            return procClosed('del', data)
        }
        let isErr = false

        //check
        if (!hasRows(data)) {
            //data為呼叫端給的值: 判斷函數回false後以chkReadable分辨「不可讀」與「輸入無效」(R-READABLE-01), 不可讀者依原失敗通道拒絕而非當成輸入無效
            if (isUnreadableData(data)) {
                return procUnreadableData('del')
            }
            return []
        }

        //cloneDeep, 與外部數據脫勾; 無法複製之輸入(巢狀不可讀值、過深之巢狀等)同屬整批性錯誤, 一律依入口階段之失敗通道(見cloneIn: error事件恰一次且data為null後reject), 於任何刪除之前
        let dc = cloneIn('del', data)
        if (!dc.ok) {
            return dc.res
        }
        data = dc.data

        //res
        let res = null

        //evs, 逐筆之事件先緩存, 待整批定案(resolve)後依序發出; 整批性錯誤而reject者不發出(T10.1第1條)
        let evs = []

        try {

            //check
            if (!isarr(data)) {
                data = [data]
            }

            //各筆id之讀取先於任何刪除: 類別實例之原型上之存取器拋錯者屬呼叫端給的值不可讀, 整批性之入口階段拒絕(invalid data, 全族口徑A2與A3), 不降為逐筆之原錯誤文字
            each(data, function(v) {
                getIdIn(v)
            })

            //pmSeries, 回呼之第二參數為批次索引
            res = await pmSeries(data, async(v, k) => {

                //rest
                let rest = null

                try {

                    //id
                    let id = get(v, 'id')

                    //check, 主鍵之檢核(chkPk): 非字串、空字串、含NUL、含孤立代理字元者皆無效
                    let msgPk = chkPk(id)

                    //check, 主鍵只認自有可列舉之屬性(帳本R-PKOWN-01): 有效字串而為繼承者視為未給, 同未給id之處置(chkPk(undefined), 訊息not a string),
                    //不得以原型上之值刪除同值之既有列; 已為無效者(繼承之空字串、數字等)沿用上方原訊息(不多查描述子)
                    if (msgPk === null && !isOwnPk(v)) {
                        msgPk = chkPk(undefined)
                    }

                    //check
                    if (msgPk !== null) {
                        //未給有效v.id視為該筆數據有問題而無法處理, 以ok為0並附err回報,
                        //與[已給v.id但查無數據]之ok為1有別, 二者須可由ok分辨; 訊息為固定詞彙, 含批次索引而不回顯值
                        //註: 此處不可直接return, 否則會跳過本回調末尾之error事件發出
                        rest = {
                            n: 0,
                            nDeleted: 0,
                            ok: 0,
                            err: `invalid id: ${msgPk} at [data[${k}].id]`,
                        }
                    }
                    else {

                        //查找資料表內v.id, 讀取之錯誤由下方catch處置
                        let vv = await getValue(id, 'del')

                        //del, 已存在v.id則須刪除; 讀取後可能已由他人先刪除, 故以IF_EXISTS條件刪除, 由LMDB於寫交易內判定刪除當下是否存在,
                        //回傳true才是由本次刪除(不帶IF_EXISTS者不論有無刪到恆回true)
                        let done = iseobj(vv) && await client.del(id, IF_EXISTS)

                        //check
                        if (done) {
                            //由本次刪除

                            //rest
                            rest = {
                                n: 1,
                                nDeleted: 1,
                                ok: 1,
                            }

                        }
                        else {
                            //不存在v.id, 或於讀取後已由他人刪除, 未命中故n為0
                            rest = {
                                n: 0,
                                nDeleted: 0,
                                ok: 1,
                            }

                        }

                    }

                }
                catch (err) {

                    //已關閉(含操作進行中被close)影響後續所有筆數, 屬整批性錯誤(T4), 往外拋令整批reject, 不降為該筆ok為0
                    if (isClosed()) {
                        throw mkErr(getClosedMsg('del'))
                    }

                    //本筆失敗不中斷整批, 以ok為0並附err回報, 由呼叫端逐筆檢查; err於建立時經outMsg(外來值經diag.mask)
                    rest = {
                        n: 1,
                        nDeleted: 0,
                        ok: 0,
                        err: outMsg(err),
                    }

                }

                //evs, 逐筆失敗之error事件, 待整批定案後發出, 每筆一次
                //此事件之發出不表示整批失敗, 整批仍resolve, 該筆以ok為0回報
                if (rest.ok === 0) {
                    evs.push(() => {
                        emitError('del', [v], rest.err)
                    })
                }

                return rest
            })

        }
        catch (err) {
            isErr = true
            res = outErr(err)

            //入口階段之拒絕(id存取器不可讀, mkInErr): error事件之data為null
            if (inErrs.has(err)) {
                data = null
            }
        }

        //update, 不能保證刪除多少, 一律重設快取
        dropCache()

        //emit, 於change可能須使用select, 故須放在重設快取之後
        //逐筆事件依序先發出, 故必早於本整批change
        if (!isErr) {
            each(evs, (fn) => {
                fn()
            })
            emitChange('del', data, res)
        }

        //check
        if (isErr) {

            //emit, 整批性錯誤須於reject之前發出
            emitError('del', data, res)

            return Promise.reject(res)
        }

        return res
    }

    /**
     * 依條件刪除多筆數據(破壞性操作，須審慎使用，非必要不用；刪除單筆請用del)
     *
     * 使用須知:
     * 1. 不給條件即刪除全部數據: find未給、為undefined或為{}時，刪除資料表內全部數據，不另行確認。
     *    給了條件才是部分刪除。
     * 2. 傳了值卻不是條件物件(null、陣列含[]與[{...}]、字串、數值、布林、函數、Date、RegExp、Map、Set、類別實例等)
     *    一律整批reject，不視為{}，不刪除任何數據。
     * 3. 條件僅支援系列白名單: 欄位等值{欄:純量}(多欄為AND)、欄位運算子$eq $ne $gt $gte $lt $lte(值為純量)與
     *    $in $nin(值為純量陣列)、文件層$and $or(值為條件物件之非空陣列)。純量為字串(不含NUL字元與孤立代理字元)、有限數字、布林、有效Date；
     *    null僅可用於欄位等值、$eq、$ne。白名單外之運算子($not $nor $regex $options $exists $where $expr $like $ilike等)、
     *    欄位層$and/$or、子查詢、函數值、Symbol鍵、undefined值、空的$nin/$and/$or等一律整批reject，
     *    訊息為invalid find: 原因 at [路徑]，且不刪除任何數據。
     * 4. 與select共用同一檢核與同一條件，select(find)命中之數據即本函數刪除之數據；
     *    建議先以select(find)確認命中範圍再刪除(useCache開啟且他方已寫入時，select可能回傳快取，而本函數一律直讀資料庫)。
     * 5. 條件值若來自可能為undefined、null或空陣列之變數，呼叫端須先自行判斷；undefined值會reject而非被忽略，
     *    空的$nin會reject，$in:[]則為恆假(刪除0筆)。
     * 6. 語意差異(依後端，見README): MongoDB式: $ne(比較值非null時)與$nin會命中欄位為null或缺欄之數據，$ne:null則排除之；
     *    欄名同於Object.prototype成員(constructor、toString等)者，數據無此自有欄位時視為缺欄。
     *    需明確表達時可用可攜寫法: 排除NULL為{$and:[{f:{$ne:null}},{f:{$ne:x}}]}，含NULL為{$or:[{f:null},{f:{$ne:x}}]}。
     *
     * n與nDeleted皆為實際刪除筆數，不取全表筆數。條件無命中時回{n:0,nDeleted:0,ok:1}，不視為錯誤。
     * 判定與刪除於同一個寫交易內完成，全有全無：整批reject者(如刪除開始前被close、刪除中某筆無法讀取)一筆都不刪；刪除已開始後才close者，close等其完成而照常回傳。
     * 是否命中以刪除當下為準：呼叫後他人已改為不符條件或已先刪除者，不刪亦不計入nDeleted；呼叫後他人才新增或才改為符合條件者，不保證刪除，須連同刪除者請於他人寫入完成後再呼叫一次。
     * 上述保證只及於同一程序內之寫入，多個程序同時寫入者不保證(見README)。刪除依資料庫之實際鍵。
     * 讀取範圍同select(見select): 條件以字串限定id者只讀取該些主鍵之列，他列無法解碼時仍可刪除；鍵與列內id不同之列不能以其列內id刪除，須以其他欄位為條件。
     * 其餘條件於呼叫當下一次讀完整表而不分段，期間佔用主執行緒：分段讀取會拉長讀取至刪除之間隔，其間他人才改為符合條件之列即不被刪除。
     *
     * @memberOf WOrmLmdb
     * @param {Object} [find={}] 輸入刪除條件物件，不給予find則代表刪除全部數據
     * @returns {Promise} 回傳Promise，resolve回傳刪除結果物件{n,nDeleted,ok}，reject回傳錯誤訊息
     */
    async function delAll(find = {}) {

        //check client, 已關閉(含關閉進行中)為終態, 於任何檢查與寫入之前先行攔下(T4: 實例已關閉屬整批性錯誤)
        if (isClosed()) {
            return procClosed('delAll', null)
        }

        //fc, 條件之入口檢核(R-FIND-01): 入口順序為closed→find檢核→讀取, 不合者依T10.3先發出error事件再reject而不讀取、不刪除、不重設快取,
        //訊息原樣(不經下方刪除階段之catch: 該處遇實例已關閉會改寫為closed訊息, 不得套用於檢核之錯誤);
        //其後一律只用檢核所回傳之全新複本(null原型, 與呼叫端之find脫勾), 與select所用者同一規則
        let fc = null
        try {
            fc = cvOrmFind(find)
        }
        catch (err) {
            emitError('delAll', null, err)
            return Promise.reject(err)
        }

        let isErr = false

        //res
        let res = null
        try {

            //ltkv, 一律直讀資料庫而不經快取, 刪除對象不可依可能過期之快取決定
            //刪除依資料庫之實際鍵而非數據之id欄位: 數據不帶有效id者(如他方寫入)以id刪除會拋錯, 致整表無從刪除
            //條件可由主鍵限定者只讀該些主鍵之列, 與select相同
            let pks = getFindPks(fc)
            let ltkv = pks !== null ? readByPks('delAll', pks) : readAll('delAll')

            //match, 有條件者之命中判定, 複本無自有鍵(未給、undefined、{})為全部而無須判定, 為null
            let match = Reflect.ownKeys(fc).length > 0 ? mkMatch(fc) : null

            //kps, 候選之鍵, 有條件者逐筆以同一查詢條件判定是否命中
            //判定逐筆進行而不另建主鍵對照, 故無以一般物件加in判斷時之原型鏈誤判(主鍵為constructor、toString等)
            let kps = []
            for (let kv of ltkv) {
                if (match === null || match(kv.value)) {
                    kps.push(kv.key)
                }
            }

            //nDel, 實際刪除筆數; 無候選者不開寫交易: 已完成全部資料庫存取, 其後被close者仍照常回傳(T4)
            let nDel = 0
            if (size(kps) > 0) {

                //childTransaction, 候選之鍵於同一寫交易內逐筆重讀再判, 仍命中才刪: 上方讀取後至此之間他人可能已改為不符條件或已刪除;
                //回調內任一處拋錯(如某筆無法解碼)則整個交易回滾, 一筆都不刪(非同步之client.transaction拋錯時不回滾, 故不可用)
                //注意: 回調函數須為同步函數, 不可使用await, 否則其後之操作會逸出本交易
                nDel = await client.childTransaction(() => {
                    let n = 0
                    for (let k of kps) {
                        let hit = false
                        if (match === null) {
                            //無條件者只判鍵是否存在而不解碼數據, 無法解碼者亦可刪除
                            hit = client.doesExist(k)
                        }
                        else {
                            //已不存在者為undefined, 須先排除: 條件為$ne或null者會將undefined判為命中
                            let v = client.get(k)
                            hit = v !== undefined && match(v)
                        }
                        if (hit) {
                            client.remove(k)
                            n++
                        }
                    }
                    return n
                })

            }

            //res, n為實際刪除筆數而非全表筆數, 故與nDeleted同值
            res = {
                n: nDel,
                nDeleted: nDel,
                ok: 1,
            }

        }
        catch (err) {
            isErr = true
            res = outErr(err)

            //刪除途中被close者, lmdb回報之訊息不一, 統一為已關閉之訊息(T4: 訊息明示closed)
            if (isClosed()) {
                res = mkErr(getClosedMsg('delAll'))
            }

        }

        //update, 不能保證刪除多少, 一律重設快取
        dropCache()

        //emit, 於change可能須使用select, 故須放在重設快取之後
        if (!isErr) {
            emitChange('delAll', null, res)
        }

        //check
        if (isErr) {

            //emit, 整批性錯誤須於reject之前發出
            emitError('delAll', null, res)

            return Promise.reject(res)
        }

        return res
    }

    //nBackup, 備份序號(暫存子資料夾命名用)
    let nBackup = 0

    /**
     * 一致性備份(w-orm-lmdb專屬擴充, 系列其他後端無對應函數)
     *
     * 以LMDB之環境複製(mdb_env_copy, lmdb-js之backup)產生本資料表之備份: 複製於讀交易下進行，所得為某一提交點之完整快照，
     * 本程序或其他程序同時寫入不致產生撕裂(直接複製或壓縮data.mdb可能讀到寫入中之頁面而不一致)，亦不阻擋寫入。
     * 快照含呼叫前已await完成之寫入；呼叫當下進行中而未完成之寫入不保證含入。備份進行期間環境保有一個讀交易，期間被覆寫之頁面不被回收，資料庫檔可能暫時增大。
     *
     * 目標fpTar為資料夾：不存在時(含其上層)自動建立；已存在時須為空資料夾，否則整批reject而不寫入任何東西(不覆蓋、不合併)；
     * 不得為本資料表自身之資料夾或其內(以實體路徑比對，經符號連結、連接點(含指向磁碟區路徑者、目標尚不存在者)、subst磁碟、8.3短名或`\\?\`前綴之別名亦同；其內名稱以..起首之資料夾如..old亦屬其內)。
     * 完成後目標內只有data.mdb(不含lock.mdb)，其為完整之LMDB資料庫檔，
     * 還原法為將data.mdb置於資料表資料夾(url/db/cl)內以WOrmLmdb開啟，或直接以lmdb開啟該目標資料夾。
     * 備份先寫於目標內之暫存子資料夾，完成後再確認目標內除該暫存夾外別無他物(備份期間他處於目標內建立東西者整批reject且不動該東西)，才以改名將data.mdb移入目標、再刪暫存子資料夾，故目標內出現data.mdb即表示複製已完成；
     * 失敗時移除暫存子資料夾，並自目標向上逐層移除本次所建立之資料夾(僅限空資料夾，他處於其內建立之內容不刪)，已存在之空目標資料夾原樣保留。
     *
     * fpTar須為非空字串且良構(不含孤立代理字元與NUL，與系列字串良構規則一致)，否則整批reject，訊息為invalid fpTar: 原因(原因同主鍵：not a string、string is empty、
     * string contains NUL、string contains lone surrogate)。已關閉之實例整批reject。錯誤皆於reject之前發出一次error事件(mode為'backup'，data為null以不回顯路徑)，不發出change事件(不異動資料)。
     * 備份進行中呼叫close()會等候備份結束後才關閉環境，期間實例已視為已關閉而拒絕新操作。
     *
     * 使用限制: 資料庫較大且備份期間有無間歇之持續寫入(例如寫入迴圈不留空檔地連續提交)時，備份可能停住甚久
     * (實測約12MB資料庫、每秒百餘批之連續寫入下偶有逾百秒；裸lmdb-js之db.backup同樣如此，屬lmdb層而非本套件)。
     * 停住期間寫入不受阻擋，但close()會等候備份而同樣不結束。建議備份期間讓寫入有間歇，或於寫入較少時備份。
     *
     * Limitation (network-share paths): a UNC path that points back to this machine, such as `\\localhost\C$\...`, is not resolved to the local folder;
     * a target given that way is not recognised as being inside the table folder, and the backup is written there. Pass a local path.
     *
     * 註: 以另一程序備份時，於該程序以同一url、db、cl建構實例後呼叫本函數即可(讀取可由任意多個程序進行)；建構不存在之資料表會建立空環境，請只對既有資料表備份。
     *
     * @memberOf WOrmLmdb
     * @param {String} fpTar 輸入備份目標資料夾路徑字串
     * @param {Object} [option={}] 輸入設定物件，預設{}；讀取即拋錯者(如已撤銷之Proxy)整批reject(invalid option: must be a readable value)，其成員為拋錯之存取器者同樣轉固定詞彙(不轉出存取器拋出之文字)
     * @param {Boolean} [option.compact=true] 輸入是否於備份時壓實(較慢但檔案較小)，預設true；僅布林值生效，其餘可讀值視同預設，讀取即拋錯者(含存取器拋錯)整批reject(invalid option.compact: must be a readable value)
     * @returns {Promise} 回傳Promise，resolve回傳{ok,fpData,size,compact}，fpData為產出之data.mdb絕對路徑，size為其位元組數；reject回傳錯誤訊息
     */
    async function backup(fpTar, option = {}) {

        //check client, 已關閉(含關閉進行中)為終態, 於任何檢查與寫入之前先行攔下
        if (isClosed()) {
            return procClosed('backup', null)
        }

        //bad, 檢核之錯誤(訊息已完整, 不再加前綴; 本套件自身之錯誤, 以ownErrs辨識而不用可被外來錯誤偽造之自有屬性)
        let bad = (msg) => {
            return mkErr(msg)
        }

        //core
        let core = async() => {

            //compact, option為呼叫端給的值: 不可讀者(option本身或compact之值)以固定詞彙拒絕, 依原失敗通道(error事件恰一次後reject), 不被忽略而改用預設(R-READABLE-01);
            //可讀而非布林者視同預設
            let compact = getOptBol(option, 'compact', true)

            //check fpTar, 非空字串且良構(含NUL)
            let r = fpTar === '' ? 'string is empty' : chkOrmStr(fpTar)
            if (r !== null) {
                throw bad(`invalid fpTar: ${r}`)
            }

            //realOf, 取路徑之實際位置(wsemi之fsRealPath, 經fs.realpathSync.native解開符號連結、連接點、指向磁碟區路徑之連接點、subst磁碟、8.3短名、\\?\前綴):
            //尚未存在之各層原樣接回; 懸空連結(目標尚不存在)依其目標續解, 因寫入會落在其目標處; 指回本機之UNC路徑解不開(使用限制); 取不到(null)則用原路徑
            let realOf = (p) => {
                return fsRealPath(p) ?? p
            }

            //dir, 目標之絕對路徑; 不得為本資料表自身之資料夾或其內(以實體路徑比對, 經符號連結或連接點之別名亦同):
            //同一路徑或位於其內(wsemi之isPathInside之includeSelf, 按路徑分段判定, 其內名稱以..起首者亦在其內; 帶\\?\長路徑前綴與不帶者視為同一處);
            //fpTar已於入口檢核為非空且無NUL之字串; storage取自建構時之url/db/cl(含NUL者open()即拋ERR_INVALID_ARG_VALUE, 空字串者取預設值), 不含NUL且非空;
            //二者經path.resolve後皆不觸及isPathInside對空字串與NUL之拒收(R-PATHIN-01)
            let dir = path.resolve(fpTar)
            let realSrc = realOf(path.resolve(storage))
            let realDir = realOf(dir)
            if (isPathInside(realSrc, realDir, { includeSelf: true })) {
                throw bad('can not backup by target inside the source table folder')
            }

            //check target, 已存在者須為空資料夾(不覆蓋、不合併)
            let st = fs.statSync(dir, { throwIfNoEntry: false })
            if (st !== undefined) {
                if (!st.isDirectory()) {
                    throw bad('can not backup by target which is not a folder')
                }
                if (fs.readdirSync(dir).length > 0) {
                    throw bad('can not backup by target folder which is not empty')
                }
            }

            //created, 本次所建立之最上層資料夾(失敗時自目標向上逐層移除空資料夾至此為止), 目標已存在則為undefined
            let created
            let tmp = null
            try {

                //mkdir, lmdb-js之backup不建立目標資料夾(僅建其上層), 目標須先存在
                created = fs.mkdirSync(dir, { recursive: true })

                //tmp, 先備份於目標內之暫存子資料夾, 完成後改名移入, 目標內之data.mdb因而恆為完整;
                //名稱含序號與亂數, 令同一程序同一毫秒對同一目標之並行備份不致撞名; 建立成功後才記入tmp,
                //使失敗清理只移除本次建立者(撞名時不誤刪他人之暫存夾)
                nBackup++
                let dirTmp = path.join(dir, `.backup-${process.pid}-${Date.now()}-${nBackup}-${Math.random().toString(36).slice(2, 8)}`)
                fs.mkdirSync(dirTmp)
                tmp = dirTmp
                await client.backup(tmp, compact)

                //move, 目標內除本次暫存夾外不得有任何東西(備份期間他處於目標內建立之檔案或另一備份之成果亦視為非空): 不覆蓋、不合併
                if (fs.readdirSync(dir).some((v) => v !== path.basename(tmp))) {
                    throw bad('can not backup by target folder which is not empty')
                }
                //wsemi之檔案函數失敗時回傳{ error }而不拋錯(占用類錯誤已於其內有界重試), 以chkFsResult轉拋固定詞彙之錯誤(R-PATHIN-01規則3, 不吞錯):
                //拋出後經下方catch清理, 並於整批性錯誤通道發出error事件後reject
                let fpData = path.join(dir, 'data.mdb')
                chkFsResult(fsRenameFileSafe(path.join(tmp, 'data.mdb'), fpData), 'failed to move data.mdb into the target folder')
                chkFsResult(fsDeleteFolderSafe(tmp), 'failed to remove the temp folder of the backup')
                tmp = null

                return {
                    ok: 1,
                    fpData,
                    size: fs.statSync(fpData).size,
                    compact,
                }
            }
            catch (err) {

                //clean, 暫存子資料夾(本次所建立)與本次所建立之資料夾; 已存在之空目標資料夾原樣保留;
                //資料夾自目標向上逐層以非遞迴之rmdir移除至created為止, 遇非空(他處已於其內建立東西)即停止, 不刪非本次建立之內容
                try {
                    if (tmp !== null) {
                        fs.rmSync(tmp, { recursive: true, force: true })
                    }
                    if (created !== undefined) {
                        //Windows之fs.mkdirSync(recursive)回傳帶長路徑前綴之路徑(磁碟機路徑為\\?\C:\…, UNC路徑為\\?\UNC\伺服器\分享\…), 呼叫端給之目標亦可能帶前綴:
                        //created與dir皆還原為不帶前綴之寫法方可逐層比對(\\?\UNC\→\\, \\?\後接磁碟機者去除前綴; 磁碟區等其他寫法兩者本即一致, 不改);
                        //兩者寫法不一致時, 以長度為界之向上移除會越過created而刪到原有之空資料夾, 或一層都不移除
                        let plain = (p) => path.resolve(p.replace(/^\\\\\?\\UNC\\/i, '\\\\').replace(/^\\\\\?\\(?=[a-z]:)/i, ''))
                        let top = plain(created)
                        for (let p = plain(dir); p.length >= top.length; p = path.dirname(p)) {
                            fs.rmdirSync(p)
                            if (p === top) {
                                break
                            }
                        }
                    }
                }
                catch (errClean) {
                    //清理失敗(含遇非空資料夾而停止)不可掩蓋原錯誤
                }

                throw err
            }
        }

        //pm, close()須等候其結束
        let pm = holdEnv(core())

        try {
            return await pm
        }
        catch (err) {

            //emit, 整批性錯誤須於reject之前發出; 檢核之錯誤訊息已完整, 其餘(檔案系統或lmdb之錯誤, 外來值經diag.mask)加前綴
            let msg = ownErrs.has(err) ? err.message : `can not backup, ${outMsg(err)}`
            emitError('backup', null, msg)

            return Promise.reject(new Error(msg))
        }
    }

    //close, 關閉內部LMDB env並釋放檔案鎖, close後該實例即報廢, 須重新new WOrmLmdb,
    //呼叫close()之後(含其未完成之關閉進行中)再呼叫任何操作函數將立即reject(訊息明示closed), 不與[查無資料]同形;
    //操作進行中被close者, 其後續步驟亦以整批性錯誤reject; 重複呼叫close()無妨, lmdb於關閉中與已關閉時皆正常回傳;
    //備份與分段讀取進行中(含排隊中)者(pmHolds)先令實例視為已關閉(closing)再等候其結束, 才關閉環境
    let close = async () => {
        if (pmHolds.size > 0) {
            closing = true
            await Promise.all([...pmHolds])
        }
        if (client && client.status !== 'closed') {
            await client.close() //lmdb root database之close(), 回傳Promise
        }
    }

    //save
    ee.select = select
    ee.selectByPk = selectByPk
    ee.insert = insert
    ee.insertBulk = insertBulk
    ee.save = save
    ee.del = del
    ee.delAll = delAll
    ee.backup = backup
    ee.close = close

    return ee
}


export default WOrmLmdb
