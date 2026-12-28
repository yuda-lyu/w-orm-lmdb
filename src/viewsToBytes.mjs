import { newLike } from './dropUndefined.mjs'


//setOwn, 以定義屬性而非賦值加入欄位: 鍵名為__proto__者, 或原型上有同名之setter或唯讀屬性者, 賦值不會成為自有屬性
let setOwn = (r, k, value) => {
    Object.defineProperty(r, k, { value, writable: true, enumerable: true, configurable: true })
}


//errBlob, 遇Blob(含File)時所拋出者: 其內容只能非同步取得, 編碼器會存為空物件而不報錯
//固定為同一個物件, 供呼叫端以全等辨認: 走訪時亦可能拋出呼叫端之任意值(如toJSON拋出已撤銷之Proxy), 對其用instanceof本身即拋錯
export let errBlob = new Error('a Blob can not be stored')


//viewsToBytes, 將型別陣列、DataView、ArrayBuffer與SharedArrayBuffer換為同一段記憶體之位元組(Buffer), 供寫入前與比對內容是否相同之用(帳本R-VIEWBYTES-01)
//走訪之分派與編碼器(msgpackr)一致, 令其存入之每一層皆已轉換: 物件(含類別實例)、陣列、Map之鍵與值、Set之元素、Error之cause、toJSON之回傳值
//Buffer與Uint8Array原樣(編碼器即以其位元組存入), 其餘之值原樣
//遇Blob拋出errBlob
//不改寫輸入: 有異動之各層另建新物件, 無異動者回傳原參照; 循環參照保留為循環, 由其後之編碼回報
let viewsToBytes = (value) => {

    //memo, 已處理之物件 => 結果; 共用參照只處理一次, 處理中者(循環)先記為原值
    let memo = new Map()

    //convList, 逐一轉換, 皆無異動時回傳原陣列
    let convList = (vs) => {
        let r = null
        for (let i = 0; i < vs.length; i++) {
            let t = conv(vs[i])
            if (r === null && !Object.is(t, vs[i])) {
                r = vs.slice(0, i)
            }
            if (r !== null) {
                r.push(t)
            }
        }
        return r === null ? vs : r
    }

    let convMap = (v) => {
        let ks = [...v.keys()]
        let vs = [...v.values()]
        let tks = convList(ks)
        let tvs = convList(vs)
        return tks === ks && tvs === vs ? v : new Map(tks.map((k, i) => [k, tvs[i]]))
    }

    let convSet = (v) => {
        let vs = [...v]
        let ts = convList(vs)
        return ts === vs ? v : new Set(ts)
    }

    //convErr, 編碼器以[name, message, cause]存入Error, 其cause有異動者改以該陣列交出, 存入之內容相同
    let convErr = (v) => {
        let t = conv(v.cause)
        return Object.is(t, v.cause) ? v : [v.name, v.message, t]
    }

    let convObj = (v) => {
        let ks = Object.keys(v)
        let vs = ks.map((k) => v[k])
        let ts = convList(vs)
        if (ts === vs) {
            return v
        }
        let r = newLike(v)
        ks.forEach((k, i) => setOwn(r, k, ts[i]))
        return r
    }

    //convOther, 建構函數不是Object、Array、Map者, 次序同編碼器
    let convOther = (v) => {
        if (v instanceof Date || v instanceof RegExp) {
            return v
        }
        if (v instanceof Set) {
            return convSet(v)
        }
        if (v instanceof Error) {
            return convErr(v)
        }
        if (v instanceof ArrayBuffer || v instanceof SharedArrayBuffer) {
            return Buffer.from(v)
        }
        if (ArrayBuffer.isView(v)) {
            return v instanceof Uint8Array ? v : Buffer.from(v.buffer, v.byteOffset, v.byteLength)
        }
        if (Array.isArray(v)) {
            return convList(v)
        }
        if (v.toJSON) {
            let t = v.toJSON()
            if (t !== v) {
                return conv(t)
            }
        }
        if (v instanceof Blob) {
            throw errBlob
        }
        return convObj(v)
    }

    let conv = (v) => {
        if (v === null || typeof v !== 'object') {
            return v
        }
        if (memo.has(v)) {
            return memo.get(v)
        }
        memo.set(v, v)
        let c = v.constructor
        let r = c === Object ? convObj(v) : c === Array ? convList(v) : c === Map ? convMap(v) : convOther(v)
        memo.set(v, r)
        return r
    }

    return conv(value)
}


export default viewsToBytes
