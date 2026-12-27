//計數套件實例對lmdb之讀取呼叫(getRange與get), 供「不讀整表」以讀取次數驗證而不以耗時驗證
//lmdb-js於每次open()內定義類別LMDBStore, 其讀取方法以Object.assign加入原型(node_modules/lmdb/read.js之addReadMethods), 無從自外部取得該類別;
//故只於mk執行(建構實例)期間攔截Object.assign, 包裝該次加入之getRange與get後即還原, 包裝後照常呼叫原方法
//hook, 選用: 每次get完成後呼叫hook(第幾次, 鍵), 供於兩次取列之間插入他方之提交


let spyReads = (mk, hook = null) => {
    let c = { nRange: 0, keys: [] }
    let nWrapped = 0
    let orig = Object.assign
    Object.assign = function(target, ...sources) {
        let r = orig(target, ...sources)
        if (sources.some((s) => typeof s?.getRange === 'function' && typeof s?.getBinaryFast === 'function')) {
            nWrapped++
            let { getRange, get } = target
            target.getRange = function(...args) {
                c.nRange++
                return getRange.apply(this, args)
            }
            target.get = function(...args) {
                c.keys.push(args[0])
                let v = get.apply(this, args)
                if (hook !== null) {
                    hook(c.keys.length, args[0])
                }
                return v
            }
        }
        return r
    }
    let wo = null
    try {
        wo = mk()
    }
    finally {
        Object.assign = orig
    }

    //攔截處隨lmdb-js之版本而可能失效, 失效時計數恆為0而使「不讀整表」之斷言假綠, 故須恰包裝一次
    if (nWrapped !== 1) {
        throw new Error(`read methods of lmdb were wrapped ${nWrapped} times, expected 1`)
    }

    //take, 取出自上次以來之計數並歸零
    let take = () => {
        let r = { nRange: c.nRange, keys: c.keys }
        c.nRange = 0
        c.keys = []
        return r
    }

    return { wo, take }
}


export default spyReads
