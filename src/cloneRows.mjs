import map from 'lodash-es/map.js'
import cloneDeepWith from 'lodash-es/cloneDeepWith.js'


//reKept, lodash之cloneDeep不複製而沿用原參照之型別陣列
let reKept = /^\[object (BigInt64|BigUint64|Float16)Array\]$/

//copyView, 上述型別陣列、SharedArrayBuffer(cloneDeep亦沿用原參照)與Buffer另行複製, 令複本與原值不共用記憶體; 其餘回傳undefined, 由cloneDeep處理
//Buffer: 打包後之dist內, cloneDeep改以buffer.slice()複製而與原值共用記憶體; 直接使用src時則不共用, 故只測src看不出來
let copyView = (v) => {
    if (v instanceof SharedArrayBuffer) {
        let r = new SharedArrayBuffer(v.byteLength) //不用slice: 長度為0者拋錯
        new Uint8Array(r).set(new Uint8Array(v))
        return r
    }
    if (Buffer.isBuffer(v)) {
        return Buffer.from(v)
    }
    return ArrayBuffer.isView(v) && reKept.test(Object.prototype.toString.call(v)) ? new v.constructor(v) : undefined
}


//cloneData, 深層複製數據, 其中之位元組值亦為獨立之複本(帳本R-VIEWBYTES-01規則3)
export let cloneData = (data) => {
    return cloneDeepWith(data, copyView)
}


//cloneRows, 複製寫入入口之data(帳本R-ROWUNIT-01): 陣列者逐元素各自複製, 令同一物件於一批內出現多次者各為獨立之列, 補主鍵時互不影響;
//整個陣列一次cloneDeep則保留共用參照, 同一物件之各次出現會成為同一列
//以cloneDeep([v])[0]而非cloneDeep(v): 函數、Error等無法複製者, cloneDeep於頂層回傳空物件而於陣列內保留原值, 須保留原值才能由其後之檢核認出其不是列
//讀取成員而拋錯者不攔截, 由呼叫端轉為其既有之錯誤
let cloneRows = (data) => {
    if (Array.isArray(data)) {
        return map(data, (v) => cloneData([v])[0])
    }
    return cloneData(data)
}


export default cloneRows
