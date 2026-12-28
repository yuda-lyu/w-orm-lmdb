import { types } from 'util'
import map from 'lodash-es/map.js'
import isobj from 'wsemi/src/isobj.mjs'
import cloneRows from './cloneRows.mjs'
import { isRow } from './hasRows.mjs'


//keysRead, 複製之後會自原型鏈讀取之鍵: 主鍵, 型別標籤, 與序列化(JSON、msgpackr)所讀者
let keysRead = new Set(['id', 'constructor', 'toJSON', 'toISOString', 'valueOf', 'toString', Symbol.toPrimitive, Symbol.toStringTag])


//findProp, 自p起沿原型鏈取第一個符合之屬性描述子, 只看描述子而不讀值
let findProp = (p, k, fit) => {
    for (; p !== null; p = Object.getPrototypeOf(p)) {
        let d = Object.getOwnPropertyDescriptor(p, k)
        if (d !== undefined && fit(d)) {
            return d
        }
    }
    return undefined
}


let isData = (d) => Object.hasOwn(d, 'value')


//getHidden, 原型鏈上須遮蔽之存取器, 回傳[鍵, 值]之陣列: 可列舉者(chkOrmData讀取之)與keysRead所列者;
//值為略過存取器後, 原型鏈上之第一個資料屬性(如Date之toJSON), 無者為undefined; 原型鏈上有Proxy者無從遮蔽, 回傳null
let getHidden = (proto) => {
    let r = []
    let seen = new Set()
    for (let p = proto; p !== null; p = Object.getPrototypeOf(p)) {
        if (types.isProxy(p)) {
            return null
        }
        for (let k of Reflect.ownKeys(p)) {
            let d = Object.getOwnPropertyDescriptor(p, k)
            if (!seen.has(k) && !isData(d) && (d.enumerable || keysRead.has(k))) {
                r.push([k, findProp(p, k, isData)?.value])
            }
            seen.add(k)
        }
    }
    return r
}


//KINDS, 其後之序列化以instanceof或建構函數辨認之內建型別
let KINDS = [[types.isDate, Date], [types.isMap, Map], [types.isSet, Set], [types.isArrayBuffer, ArrayBuffer], [types.isSharedArrayBuffer, SharedArrayBuffer]]


//toLocal, 複本內來自他領域(如vm、jest)之內建值, 原型改為本領域之同類, 令其結果與本領域者相同; 不改者會存成空物件
let toLocal = (v) => {
    let kind = KINDS.find(([fit, C]) => fit(v) && !(v instanceof C))
    if (kind !== undefined) {
        Object.setPrototypeOf(v, kind[1].prototype)
    }
}


//hideAccessors, 於複本之各層物件遮蔽繼承之存取器(帳本R-OWNDATA-01), 令其後之檢核與寫入皆不執行呼叫端之程式, 檢核所見即寫入之值
//以自有不可列舉之資料屬性遮蔽, 不改變自有可列舉之欄位與原型; 惟一般物件之原型鏈上有Proxy者, 原型改為Object.prototype
//origins, 呼叫端之原物件(見cloneRows), 仍為原物件者不得改動, 亦不再讀取其標籤
export let hideAccessors = (rows, origins = new WeakSet()) => {
    let memo = new Map()
    let seen = new Set()
    let stack = [rows]
    while (stack.length > 0) {
        let v = stack.pop()
        if (v === null || typeof v !== 'object' || seen.has(v) || ArrayBuffer.isView(v) || origins.has(v)) {
            continue
        }
        seen.add(v)
        toLocal(v)
        let proto = Object.getPrototypeOf(v)
        if (!memo.has(proto)) {
            memo.set(proto, getHidden(proto))
        }
        let hidden = memo.get(proto)
        if (hidden === null && !Array.isArray(v) && !types.isMap(v) && !types.isSet(v) && !types.isDate(v)) {
            Object.setPrototypeOf(v, Object.prototype)
        }
        for (let [k, value] of hidden ?? []) {
            if (!Object.hasOwn(v, k)) {
                Object.defineProperty(v, k, { value, writable: true, enumerable: false, configurable: true })
            }
        }

        //Map之鍵不複製, 仍為呼叫端之物件, 故只走訪其值
        if (types.isMap(v)) {
            Map.prototype.forEach.call(v, (e) => stack.push(e))
        }
        if (types.isSet(v)) {
            Set.prototype.forEach.call(v, (e) => stack.push(e))
        }
        for (let k of Object.keys(v)) {
            stack.push(v[k])
        }
    }
    return rows
}


//toPlain, 自訂標籤之列(cloneRows不複製者)改為只含其自有欄位之一般物件, 其餘原樣
let toPlain = (v) => {
    return isobj(v) || !isRow(v) ? v : Object.fromEntries(Object.entries(v))
}


//copyRows, 複製寫入入口之data(hasRows已判定為有列者), 一律回傳陣列; 讀取成員而拋錯者不攔截, 由呼叫端轉為其既有之錯誤
let copyRows = (data) => {
    let origins = new WeakSet()
    return hideAccessors(cloneRows(map(Array.isArray(data) ? data : [data], toPlain), origins), origins)
}


//chkRows, 檢核整批之各元素皆為一列(帳本R-ROWSHAPE-01), 回傳null或錯誤訊息
export let chkRows = (rows) => {
    let k = rows.findIndex((v) => !isRow(v))
    return k < 0 ? null : `invalid data[${k}]: must be an object`
}


export default copyRows
