import assert from 'assert/strict'
import { fork } from 'child_process'
import { mkStore } from './tools/mkStore.mjs'


//統一規格T10.1第3條、rulebook R-EVSEND-01: 訂閱函數之同步拋錯與其回傳之Promise被拒絕, 皆不得影響本次操作, 亦不得成為未處理之拒絕;
//  一個訂閱函數出錯不得使其餘收不到; 每次拋錯或拒絕輸出一則診斷, 標籤與摘要固定
//統一規格T10.2: change於操作整批成功後發出, 含0筆異動
//  本檔與w-orm-lowdb、w-orm-level、w-orm-lmdb之同名檔內容相同


//run, 於子行程執行情境, 回傳其回報與輸出; 子行程未回報(如因未處理之拒絕而結束)者視為失敗
let nRun = 0
let run = (event, fns) => new Promise((resolve, reject) => {
    nRun++
    let arg = JSON.stringify({ name: `eventsend_${nRun}`, event, fns })
    let p = fork('./test/tools/eventSendScenario.mjs', [arg], { silent: true, windowsHide: true, timeout: 30000 })
    let out = ''
    let err = ''
    let msg = null
    p.stdout.on('data', (v) => {
        out += v
    })
    p.stderr.on('data', (v) => {
        err += v
    })
    p.on('message', (v) => {
        msg = v
    })
    p.on('close', (code) => {
        if (msg === null || code !== 0) {
            reject(new Error(`exit ${code}: ${err.slice(0, 500)}`))
            return
        }
        resolve({ ...msg, out: out.split('\n').filter((v) => v !== ''), err })
    })
})

let MSG_EXISTED = 'can not insertBulk by existed id[k0]'
let MSG_ID = 'invalid id: not a string at [data[0].id]'
let INS = { n: 1, nInserted: 1, ok: 1 }
let BAD = [{ n: 1, nInserted: 0, nModified: 0, ok: 0, err: MSG_ID }]

//EVENTS, 各事件之: 診斷標籤與操作別, 兩次操作之結果, 兩次事件之引數, 其後之主鍵
let EVENTS = {
    change: {
        line: 'change handler threw { mode: \'insert\', errType: \'TypeError\' }',
        results: [{ r: INS }, { r: INS }],
        args: [['insert', [{ id: 'a1' }], INS], ['insert', [{ id: 'a2' }], INS]],
        ids: ['a1', 'a2', 'k0'],
    },
    error: {
        line: 'error handler threw { mode: \'insertBulk\', errType: \'TypeError\' }',
        results: [{ err: MSG_EXISTED }, { err: MSG_EXISTED }],
        args: [['insertBulk', [{ id: 'k0' }], MSG_EXISTED], ['insertBulk', [{ id: 'k0' }], MSG_EXISTED]],
        ids: ['k0'],
    },
    rowError: {
        line: 'error handler threw { mode: \'save\', errType: \'TypeError\' }',
        results: [{ r: BAD }, { r: BAD }],
        args: [['save', [{ id: 5 }], MSG_ID], ['save', [{ id: 5 }], MSG_ID]],
        ids: ['k0'],
    },
}


describe('unit-eventsend', function() {
    this.timeout(60000)
    let store = mkStore('eventsend')
    before(store.init)
    after(store.clean)

    for (let [event, e] of Object.entries(EVENTS)) {
        for (let act of ['throw', 'reject']) {

            it(`${event}: 一個訂閱函數${act}: 操作之結果不變, 各輸出一則診斷, 無未處理之拒絕`, async function() {
                let r = await run(event, [['on', act]])
                assert.deepEqual(r.results, e.results)
                assert.deepEqual(r.calls, e.args.map((v) => [0, ...v]))
                assert.deepEqual([r.nUnhandled, r.out, r.err, r.ids], [0, [e.line, e.line], '', e.ids])
            })

            it(`${event}: 第一個訂閱函數${act}: 其後之訂閱函數仍收到相同引數`, async function() {
                let r = await run(event, [['on', act], ['on', 'ok'], ['on', act], ['on', 'ok']])
                assert.deepEqual(r.results, e.results)
                assert.deepEqual(r.calls, e.args.flatMap((v) => [0, 1, 2, 3].map((i) => [i, ...v])))
                assert.deepEqual([r.nUnhandled, r.out, r.err, r.ids], [0, [e.line, e.line, e.line, e.line], '', e.ids])
            })

            it(`${event}: once之訂閱函數${act}: 只呼叫一次, 其餘照常`, async function() {
                let r = await run(event, [['once', act], ['on', 'ok']])
                assert.deepEqual(r.results, e.results)
                assert.deepEqual(r.calls, [[0, ...e.args[0]], [1, ...e.args[0]], [1, ...e.args[1]]])
                assert.deepEqual([r.nUnhandled, r.out, r.err, r.ids], [0, [e.line], '', e.ids])
            })

        }

        it(`${event}: 對照: 訂閱函數正常與沒有訂閱函數者, 皆不輸出`, async function() {
            for (let fns of [[], [['on', 'ok'], ['once', 'ok']]]) {
                let r = await run(event, fns)
                assert.deepEqual(r.results, e.results)
                assert.equal(r.calls.length, fns.length === 0 ? 0 : 3)
                assert.deepEqual([r.nUnhandled, r.out, r.err, r.ids], [0, [], '', e.ids])
            }
        })
    }

    it('change: 0筆異動亦發出(主鍵已存在、內容相同、未命中、條件無命中), 實際筆數由res得知', async function() {
        let { wo, evs } = await store.mk()
        await wo.insert({ id: 'a', v: 1 })
        evs.length = 0
        await wo.insert({ id: 'a', v: 2 })
        await wo.save({ id: 'a', v: 1 })
        await wo.save({ id: 'b', v: 1 }, { autoInsert: false })
        await wo.del({ id: 'b' })
        await wo.delAll({ v: 9 })
        assert.deepEqual(evs, [
            ['change', 'insert', [{ id: 'a', v: 2 }], { n: 1, nInserted: 0, ok: 1 }],
            ['change', 'save', [{ id: 'a', v: 1 }], [{ n: 1, nInserted: 0, nModified: 0, ok: 1 }]],
            ['change', 'save', [{ id: 'b', v: 1 }], [{ n: 0, nInserted: 0, nModified: 0, ok: 1 }]],
            ['change', 'del', [{ id: 'b' }], [{ n: 0, nDeleted: 0, ok: 1 }]],
            ['change', 'delAll', null, { n: 0, nDeleted: 0, ok: 1 }],
        ])
    })

    it('change: 訂閱函數所得之res為複本, 改寫之不影響回傳值', async function() {
        let { wo } = await store.mk()
        wo.on('change', (mode, data, res) => {
            res.n = 99
        })
        assert.deepEqual(await wo.insert({ id: 'a' }), INS)
    })

})
