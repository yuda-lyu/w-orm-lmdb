//計數套件實例對lmdb之讀取呼叫(getRange與get), 供「不讀整表」以讀取次數驗證而不以耗時驗證
//lmdb-js於每次open()內定義類別LMDBStore, 其讀取方法以Object.assign加入原型(node_modules/lmdb/read.js之addReadMethods), 無從自外部取得該類別;
//故只於mk執行(建構實例)期間攔截Object.assign, 包裝該次加入之getRange、get、useReadTransaction與close後即還原, 包裝後照常呼叫原方法
//hook, 選用: 每次get完成後呼叫hook(第幾次, 鍵), 供於兩次取列之間插入他方之提交
//onRow, 選用: getRange之走訪每讀得一列即呼叫onRow(第幾次getRange, 該次走訪之第幾列, 列{key,value}), 皆自1起算, 供觀察與減慢整表讀取


let spyReads = (mk, hook = null, onRow = null) => {
    let c = { nRange: 0, keys: [], nRow: 0, nHeld: 0, nIter: 0, nClose: 0 }
    let nWrapped = 0
    let iRange = 0
    let orig = Object.assign
    //inIter, 執行走訪器自己之函數, 其間nIter大於0
    let inIter = (fn, self, args) => {
        c.nIter++
        try {
            return fn.apply(self, args)
        }
        finally {
            c.nIter--
        }
    }
    Object.assign = function(target, ...sources) {
        let r = orig(target, ...sources)
        if (sources.some((s) => typeof s?.getRange === 'function' && typeof s?.getBinaryFast === 'function')) {
            nWrapped++
            let { getRange, get, useReadTransaction, close } = target
            target.getRange = function(...args) {
                c.nRange++
                let i = ++iRange
                let range = getRange.apply(this, args)
                let iterate = range.iterate
                range.iterate = function(...as) {
                    let it = iterate.apply(this, as)
                    let { next, return: end } = it
                    let k = 0
                    it.next = function(...bs) {
                        let v = inIter(next, this, bs)
                        if (!v.done) {
                            k++
                            c.nRow++
                            onRow?.(i, k, v.value)
                        }
                        return v
                    }
                    it.return = function(...bs) {
                        return inIter(end, this, bs)
                    }
                    return it
                }
                return range
            }
            target.useReadTransaction = function(...args) {
                let txn = useReadTransaction.apply(this, args)
                if (!Object.hasOwn(txn, 'done')) { //同一讀交易可被取用多次, 只包裝一次
                    let done = txn.done
                    txn.done = function(...bs) {
                        if (c.nIter === 0) { //走訪結束時亦由走訪器呼叫, 不計
                            c.nHeld--
                        }
                        return done.apply(this, bs)
                    }
                }
                c.nHeld++
                return txn
            }
            target.close = function(...args) {
                c.nClose++
                return close.apply(this, args)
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
        c.nRow = 0
        return r
    }

    //rows, 自上次take以來getRange走訪所讀得之列數
    let rows = () => c.nRow

    //held, 目前以useReadTransaction明確取得而未歸還(done)之讀交易數; 走訪自身所持有者不計
    let held = () => c.nHeld

    //nClose, 關閉環境之次數
    let nClose = () => c.nClose

    return { wo, take, rows, held, nClose }
}


export default spyReads
