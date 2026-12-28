import assert from 'assert/strict'
import { inspect } from 'util'
import { mkStore } from './tools/mkStore.mjs'
import { mkRand, genOp, mess } from './tools/randOps.mjs'


//rulebook R-EVSEND-01、R-ORMSTR-01、R-OWNDATA-01: 呼叫後隨即改動所給之資料, 且訂閱函數隨機拋錯或回傳被拒絕之Promise,
//  寫入之內容、回傳值、事件之次序與內容皆與未受干擾者相同
//  本檔與w-orm-lowdb、w-orm-level、w-orm-lmdb之同名檔內容相同


let NSEED = 120
let NOP = 8

let show = (v) => inspect(v, { depth: null, maxArrayLength: null })


describe('unit-interfere', function() {
    let store = mkStore('interfere')
    before(store.init)
    after(store.clean)

    //funLog, 各組共用同一個函數, 只計次
    let nLog = 0
    let funLog = () => {
        nLog++
    }

    //run, 以種子seed執行一串操作, 回傳各次之結果、事件與資料庫內容之文字; bad為true者加入干擾
    //evs為先註冊之訂閱函數所收到者, late為其後註冊者; 兩者於干擾之下皆須完整
    let run = async (seed, bad) => {
        let rand = mkRand(seed)
        let randBad = mkRand(seed + 1e6)
        let nBad = 0
        nLog = 0
        let { wo, evs } = await store.mk({ funLog })
        if (bad) {
            for (let name of ['change', 'error']) {
                wo.on(name, (...args) => {
                    let k = randBad(3)
                    if (k < 2) {
                        nBad++
                        mess(randBad, name === 'change' ? args[2] : null)
                    }
                    if (k === 0) {
                        throw new Error('listener')
                    }
                    return k === 1 ? Promise.reject(new Error('listener')) : undefined
                })
            }
        }
        let late = []
        wo.on('change', (mode) => late.push(['change', mode]))
        wo.on('error', (mode) => late.push(['error', mode]))
        let results = []
        for (let i = 0; i < NOP; i++) {
            let [fn, ...args] = genOp(rand)
            let p = wo[fn](...args)
            if (bad) {
                args.forEach((v) => mess(randBad, v))
            }
            results.push([fn, await p.then((v) => ({ v: show(v) }), (err) => ({ err: err.message }))])
        }
        let rows = show(await wo.select())
        await new Promise((resolve) => setImmediate(resolve))
        assert.equal(nLog, nBad)
        return { results, evs: evs.map((v) => [v[0], v[1], v[0] === 'change' ? '' : v[3]]), late, rows, nBad }
    }

    it(`${NSEED}組隨機操作: 受干擾者與未受干擾者相同, 沒有未處理之拒絕, 每次出錯各輸出一次診斷`, async function() {
        let nUnhandled = 0
        let count = () => {
            nUnhandled++
        }
        process.on('unhandledRejection', count)
        try {
            let nBad = 0
            let nRow = 0
            for (let seed = 1; seed <= NSEED; seed++) {
                let a = await run(seed, false)
                let b = await run(seed, true)
                nBad += b.nBad
                nRow += a.rows === '[]' ? 0 : 1
                assert.deepEqual({ ...b, nBad: 0 }, { ...a, nBad: 0 }, `seed ${seed}`)
                assert.equal(a.evs.length, a.late.length)
            }

            //干擾確有發生, 且多數組別留有資料
            assert.ok(nBad > NSEED && nRow > NSEED / 2, `${nBad} ${nRow}`)
        }
        finally {
            process.removeListener('unhandledRejection', count)
        }
        assert.equal(nUnhandled, 0)
    })

})
