import map from 'lodash-es/map.js'
import cloneRows from './cloneRows.mjs'
import copyBytes from './copyBytes.mjs'
import { isRow } from './hasRows.mjs'
import hideAccessors from './hideAccessors.mjs'


//keys, 複製之後會自原型鏈讀取之鍵: 主鍵, 型別標籤, 與序列化(JSON、msgpackr)所讀者
let keys = ['id', 'constructor', 'toJSON', 'toISOString', 'valueOf', 'toString', Symbol.toPrimitive, Symbol.toStringTag]


//toPlain, 自訂標籤之列(cloneRows不複製者)改為只含其自有欄位之一般物件, 其餘原樣; 標籤讀取拋錯者不攔截, 為不可讀之列
let toPlain = (v) => {
    return Object.prototype.toString.call(v) === '[object Object]' ? v : Object.fromEntries(Object.entries(v))
}


//copyRows, 複製寫入入口之data(hasRows已判定為有列者), 一律回傳陣列; 讀取成員而拋錯者不攔截, 由呼叫端轉為其既有之錯誤
//不是一列之元素為原物件, 不複製亦不讀取其成員(帳本R-ROWSHAPE-01), 供其後之拒絕與error事件之data交回; 惟位元組值仍複製, 不能讀取者整批拒絕
let copyRows = (data) => {
    let origins = new WeakSet()
    let rows = []
    let rs = map(Array.isArray(data) ? data : [data], (v) => {
        if (!isRow(v)) {
            return copyBytes(v) ?? v
        }
        let r = cloneRows(toPlain(v), origins)
        rows.push(r)
        return r
    })
    hideAccessors(rows, { keys, origins })
    return rs
}


//chkRows, 檢核整批之各元素皆為一列(帳本R-ROWSHAPE-01), 回傳null或錯誤訊息
export let chkRows = (rows) => {
    let k = rows.findIndex((v) => !isRow(v))
    return k < 0 ? null : `invalid data[${k}]: must be an object`
}


export default copyRows
