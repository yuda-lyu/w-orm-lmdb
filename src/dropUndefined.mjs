//tagsWhole, 內容不由自有可列舉鍵構成之內建型別, 整個視為一個值而不進入; 一般之Map與Set已先行處理, 列於此者為其子類別或跨realm者
let tagsWhole = new Set(['Date', 'RegExp', 'Error', 'Boolean', 'Number', 'String', 'Symbol', 'BigInt', 'ArrayBuffer', 'SharedArrayBuffer', 'Map', 'Set'].map((v) => `[object ${v}]`))


//isWhole, 是否整個視為一個值: 上列內建型別、型別陣列與Buffer, 及帶toJSON之類別實例(存入之內容由其toJSON決定); 讀取拋錯者亦同, 留待其後之序列化回報
let isWhole = (v) => {
    try {
        if (ArrayBuffer.isView(v) || tagsWhole.has(Object.prototype.toString.call(v))) {
            return true
        }
        return v.constructor !== Object && typeof v.toJSON === 'function'
    }
    catch (err) {
        return true
    }
}


//setOwn, 以定義屬性而非賦值加入欄位: 鍵名為__proto__者, 或原型上有同名之setter或唯讀屬性者, 賦值不會成為自有屬性
let setOwn = (r, k, value) => {
    Object.defineProperty(r, k, { value, writable: true, enumerable: true, configurable: true })
}


//newLike, 重建物件用之空物件: 原型同v, 並帶上v之自有不可列舉屬性, 即copyRows遮蔽原型上之存取器者(帳本R-OWNDATA-01), 令其後之序列化仍不執行之
export let newLike = (v) => {
    let r = Object.create(Object.getPrototypeOf(v))
    for (let k of Reflect.ownKeys(v)) {
        let d = Object.getOwnPropertyDescriptor(v, k)
        if (!d.enumerable) {
            Object.defineProperty(r, k, d)
        }
    }
    return r
}


//dropUndefined, 去除值為undefined之欄(帳本R-UNDEF-01), 供寫入前與比對內容是否相同之用:
//  物件(含巢狀與類別實例): 去除值為undefined之自有可列舉鍵, 原型與鍵序不變
//  陣列: undefined之元素與空位改為null, 位置不變
//  Map: 去除值為undefined之項; Set: undefined之元素改為null
//  其餘之值(含null)原樣
//不改寫輸入: 有異動之各層另建新物件, 無異動者回傳原參照; 循環參照保留為循環, 由其後之序列化回報
let dropUndefined = (value) => {

    //memo, 已處理之物件 => 結果; 共用參照只處理一次, 處理中者(循環)先記為原值
    let memo = new Map()

    let dropArr = (v) => {
        let r = null
        for (let i = 0; i < v.length; i++) {
            let t = v[i] === undefined ? null : drop(v[i])
            if (r === null && !Object.is(t, v[i])) {
                r = []
                for (let j = 0; j < i; j++) {
                    r.push(v[j])
                }
            }
            if (r !== null) {
                r.push(t)
            }
        }
        return r === null ? v : r
    }

    let dropSet = (v) => {
        let vs = [...v]
        let ts = dropArr(vs)
        return ts === vs ? v : new Set(ts)
    }

    let dropMap = (v) => {
        let r = new Map()
        let b = false
        for (let [k, e] of v) {
            let t = drop(e)
            if (t !== undefined) {
                r.set(k, t)
            }
            b = b || t === undefined || !Object.is(t, e)
        }
        return b ? r : v
    }

    let dropObj = (v) => {
        let ks = Object.keys(v)
        let r = null
        for (let i = 0; i < ks.length; i++) {
            let e = v[ks[i]]
            let t = drop(e)
            if (r === null && (t === undefined || !Object.is(t, e))) {
                r = newLike(v)
                for (let j = 0; j < i; j++) {
                    setOwn(r, ks[j], v[ks[j]])
                }
            }
            if (r !== null && t !== undefined) {
                setOwn(r, ks[i], t)
            }
        }
        return r === null ? v : r
    }

    let drop = (v) => {
        if (v === null || typeof v !== 'object') {
            return v
        }
        if (memo.has(v)) {
            return memo.get(v)
        }
        memo.set(v, v)
        let r = v
        if (Array.isArray(v)) {
            r = dropArr(v)
        }
        else if (v instanceof Set) {
            r = dropSet(v)
        }
        else if (v instanceof Map && Object.getPrototypeOf(v) === Map.prototype) {
            r = dropMap(v)
        }
        else if (!isWhole(v)) {
            r = dropObj(v)
        }
        memo.set(v, r)
        return r
    }

    return drop(value)
}


export default dropUndefined
