import { types } from 'util'
import map from 'lodash-es/map.js'
import cloneDeepWith from 'lodash-es/cloneDeepWith.js'
import cloneData from 'wsemi/src/cloneData.mjs'


//copyBytes, 位元組值(以內部槽判定, 他領域者亦同)以wsemi之cloneData複製, 其餘回傳undefined, 由cloneDeepWith處理
//緩衝區已分離(內容已轉移至他處)者拋錯而整批拒絕: cloneData將其複製為長度0, 會存成空值而沒有提示
let copyBytes = (v) => {
    let isView = ArrayBuffer.isView(v)
    if (!isView && !types.isAnyArrayBuffer(v)) {
        return undefined
    }
    new Uint8Array(isView ? v.buffer : v) // eslint-disable-line no-new
    return cloneData(v)
}


//cloneRows, 複製寫入入口之data(帳本R-ROWUNIT-01): 陣列者逐元素各自複製, 令同一物件於一批內出現多次者各為獨立之列, 補主鍵時互不影響;
//整個陣列一次複製則保留共用參照, 同一物件之各次出現會成為同一列
//以[v]複製後取[0]: 函數、Error等無法複製者, cloneDeepWith於頂層回傳空物件而於陣列內保留原值, 須保留原值才能由其後之檢核認出其不是列
//origins給予WeakSet者, 記入所走訪之各個原物件, 供呼叫端辨認結果內何者未複製而仍為原物件(Error、自訂標籤者等)
//讀取成員而拋錯者不攔截, 由呼叫端轉為其既有之錯誤
let cloneRows = (data, origins = new WeakSet()) => {
    let copy = (v) => {
        if (v !== null && typeof v === 'object') {
            origins.add(v)
        }
        return copyBytes(v)
    }
    if (Array.isArray(data)) {
        return map(data, (v) => cloneDeepWith([v], copy)[0])
    }
    return cloneDeepWith(data, copy)
}


export { cloneData } //深層複製, 位元組值亦為獨立之複本(帳本R-VIEWBYTES-01規則3)
export default cloneRows
