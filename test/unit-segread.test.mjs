import assert from 'assert/strict'
import path from 'path'
import fs from 'fs'
import { fork } from 'child_process'
import { open } from 'lmdb'
import WOrm from '../src/WOrmLmdb.mjs'
import { takeSeg, giveSeg } from '../src/segGate.mjs'
import spyReads from './tools/spyReads.mjs'


//select未限定主鍵者分段讀取整表, 各段之間讓出主執行緒(帳本R-READ-01規則3至7)
//案名標[修前紅]者, 於套用本規則前之src為紅; 標[對照]者為結果不變之對照, 套用前後皆綠
//一段為200列或4毫秒, 擇先到者: 需要段界落在定點者換掉performance.now, 需要讀取持續至他事完成者以onRow減慢, 皆不以總耗時斷言
describe('segread', function() {
    let root = './test/_tmp/segread'
    let nCl = 0
    let closes = []
    let nHeld = 0 //本檔所占而未還之名額數

    before(function() {
        fs.rmSync(root, { recursive: true, force: true })
    })

    afterEach(async function() {
        delete performance.now
        giveAll(nHeld)
        for (let fn of closes.reverse()) {
            await fn()
        }
        closes = []
    })

    after(function() {
        fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 })
    })

    let newCl = () => `c${nCl++}`
    let mk = (cl, opt = {}) => {
        let wo = WOrm({ url: root, db: 'worm', cl, ...opt })
        closes.push(() => wo.close())
        return wo
    }
    let mkSpy = (cl, onRow = null, opt = {}) => {
        let r = spyReads(() => WOrm({ url: root, db: 'worm', cl, ...opt }), null, onRow)
        closes.push(() => r.wo.close())
        return r
    }
    let openRaw = (cl, opt = {}) => {
        let db = open({ path: path.resolve(`${root}/worm/${cl}`), compression: true, useVersions: true, ...opt })
        closes.push(() => db.close())
        return db
    }
    let mkChild = async (cl) => {
        let child = fork(path.resolve('./test/tools/ormWriter.mjs'), [root, 'worm', cl], { windowsHide: true })
        let ask = (m) => new Promise((resolve, reject) => {
            let done = (r) => {
                child.off('exit', lost)
                resolve(r)
            }
            let lost = () => reject(new Error('child exited'))
            child.once('message', done)
            child.once('exit', lost)
            if (m) {
                child.send(m)
            }
        })
        await ask(null)
        let end = async () => {
            if (child.connected) {
                let pm = new Promise((resolve) => child.once('exit', resolve))
                child.disconnect()
                await pm
            }
        }
        closes.push(end)
        let call = async (fn, ...args) => {
            let r = await ask({ fn, args })
            if ('err' in r) {
                throw new Error(r.err)
            }
            return r.res
        }
        call.end = end //關閉其實例並結束
        return call
    }

    let idOf = (i) => `r${String(i).padStart(5, '0')}`
    let mkRows = (n) => Array.from({ length: n }, (_, i) => ({ id: idOf(i), g: i % 10, v: 0 }))
    let fill = async (cl, n) => {
        let rows = mkRows(n)
        await mk(cl).insertBulk(rows)
        return rows
    }
    //same, 逐列比對; 先比列數, 不同時只報第一處(大陣列之deepEqual失敗時產生差異文字極耗記憶體)
    let same = (rs, vs, msg = '') => {
        assert.equal(rs.length, vs.length, `${msg}列數`)
        let i = vs.findIndex((v, k) => JSON.stringify(v) !== JSON.stringify(rs[k]))
        assert.equal(i, -1, `${msg}第${i}列: ${JSON.stringify(rs[i])} 應為 ${JSON.stringify(vs[i])}`)
    }
    //mkBad, n列之表, 其中鍵為id者改為(或另增)無法解碼之值
    let bad = Buffer.from([0xd9, 0x50, 0x41]) //截斷之msgpack字串
    let mkBad = async (n, id) => {
        let cl = newCl()
        await fill(cl, n)
        let raw = open({ path: path.resolve(`${root}/worm/${cl}`), compression: true, useVersions: true, encoding: 'binary' })
        await raw.put(id, bad)
        await raw.close()
        return cl
    }
    let turn = () => new Promise((resolve) => setImmediate(resolve))
    let turns = async (n) => {
        for (let i = 0; i < n; i++) {
            await turn()
        }
    }
    let idle = new Int32Array(new SharedArrayBuffer(4))
    let nap = (ms) => Atomics.wait(idle, 0, 0, ms)
    //watch, 回傳可同步查詢是否已結束之物件
    let watch = (pm) => {
        let s = { done: false, pm }
        let end = () => {
            s.done = true
        }
        pm.then(end, end)
        return s
    }
    //freeze, 時鐘不走, 令段界只由列數決定
    let freeze = () => {
        performance.now = () => 0
    }
    //slots, 本程序於該資料表所占之讀取槽數
    let slots = (raw) => raw.readerList().split('\n').filter((ln) => ln.trim().split(/\s+/)[0] === String(process.pid)).length
    //fillGate, 占滿全部名額, 回傳所占之數; 無上限時止於50, 令其以斷言失敗現形而非無窮迴圈
    let fillGate = () => {
        let n = 0
        while (n < 50 && takeSeg()) {
            n++
            nHeld++
        }
        return n
    }
    let giveAll = (n) => {
        for (let i = 0; i < n; i++) {
            giveSeg()
            nHeld--
        }
    }
    //slowUntil, 第一次走訪自第二列起減慢, 直至flag.done, 令他方之操作必於該次讀取期間完成; flag.k為其已讀之列數
    //最後數十列減慢較多, 他方因整機忙碌而延後時仍有數秒可完成
    let slowUntil = (flag) => (i, k) => {
        if (i !== 1) {
            return
        }
        flag.k = k
        if (k > 1 && !flag.done) {
            nap(k < 250 ? 5 : 100)
        }
    }


    describe('SR1 列數少之表不分段', function() {

        //ticks, 自呼叫至結束所經之微任務數; 逾20次者視為不只用微任務
        let ticks = async (fn) => {
            let s = watch(fn())
            let n = 0
            while (!s.done && n < 20) {
                await null
                n++
            }
            await s.pm
            return n
        }

        it('[對照] 0、1、199列之select只用微任務完成, 次數與以主鍵取列者相同', async function() {
            for (let n of [0, 1, 199]) {
                let cl = newCl()
                let rows = n > 0 ? await fill(cl, n) : []
                let wo = mk(cl)
                await wo.select({ id: 'none' })
                freeze()
                let byPk = await ticks(() => wo.select({ id: 'none' }))
                assert.ok(byPk < 10, `以主鍵取列 ${byPk}`)
                assert.equal(await ticks(() => wo.select()), byPk, `${n}列`)
                assert.equal(await ticks(() => wo.select({ g: 1 })), byPk, `${n}列, 有條件`)
                same(await wo.select(), rows)
                delete performance.now
            }
        })

        it('[對照] useCache為true者亦同, 命中快取時亦只用微任務', async function() {
            let cl = newCl()
            let rows = await fill(cl, 199)
            let wo = mk(cl, { useCache: true })
            freeze()
            let n1 = await ticks(() => wo.select())
            let n2 = await ticks(() => wo.select())
            assert.ok(n1 < 10 && n1 === n2, `${n1}, ${n2}`)
            same(await wo.select(), rows)
        })

        it('[修前紅] 201列與1,000列者須經事件迴圈, 每輪至多200列', async function() {
            for (let n of [201, 1000]) {
                let cl = newCl()
                let rows = await fill(cl, n)
                let r = mkSpy(cl)
                freeze()
                let s = watch(r.wo.select())
                let seen = [r.rows()]
                while (!s.done) {
                    await turn()
                    seen.push(r.rows())
                }
                same(await s.pm, rows)
                let steps = seen.map((v, i) => v - (seen[i - 1] ?? 0)).filter((v) => v > 0)
                assert.deepEqual(steps, n === 201 ? [200, 1] : [200, 200, 200, 200, 200])
            }
        })

    })


    describe('SR2 結果為呼叫當下同一時點', function() {

        let N = 300
        let last = { id: 'z', g: 1, v: 1 }

        //OPS, 於讀取期間由他方執行之操作; after為其後整表應有之內容
        let OPS = {
            insert: { run: (call) => call('insert', last), after: (rows) => [...rows, last] },
            save: { run: (call) => call('save', [{ id: idOf(1), v: 1 }, { id: idOf(N - 1), v: 1 }]), after: (rows) => rows.map((v, i) => i === 1 || i === N - 1 ? { ...v, v: 1 } : v) },
            del: { run: (call) => call('del', [{ id: idOf(1) }, { id: idOf(N - 1) }]), after: (rows) => rows.filter((v, i) => i !== 1 && i !== N - 1) },
            delAll: { run: (call) => call('delAll'), after: () => [] },
            insertBulk: { run: (call) => call('insertBulk', mkRows(N).map((v) => ({ ...v, id: `s${v.id}` }))), after: (rows) => [...rows, ...rows.map((v) => ({ ...v, id: `s${v.id}` }))] },
            backup: { run: (call) => call('backup', path.resolve(`${root}/bk-${nCl++}`)), after: (rows) => rows },
        }

        //WHO, 執行者
        let WHO = {
            同一實例: (cl, wo) => (fn, ...as) => wo[fn](...as),
            同程序另一實例: (cl) => {
                let w2 = mk(cl)
                return (fn, ...as) => w2[fn](...as)
            },
            另一程序: (cl) => mkChild(cl),
        }

        for (let who of Object.keys(WHO)) {
            for (let op of Object.keys(OPS)) {

                it(`${who}於讀取期間執行${op}: 該次結果不含其影響, 其後之讀取可見`, async function() {
                    let cl = newCl()
                    let rows = await fill(cl, N)
                    let flag = { done: false }
                    let r = mkSpy(cl, slowUntil(flag))
                    let raw = openRaw(cl)
                    let call = await WHO[who](cl, r.wo)

                    let s = watch(r.wo.select())
                    assert.ok(flag.k < N, '呼叫返回時尚未讀完')
                    await OPS[op].run(call)
                    assert.equal(s.done, false, '操作完成時讀取尚未結束')
                    assert.ok(flag.k < N, '操作完成時尚未讀完')
                    flag.done = true

                    same(await s.pm, rows)
                    same(await r.wo.select(), OPS[op].after(rows))
                    await turns(3)
                    assert.ok(slots(raw) <= 2)
                })

            }
        }

        it('底層同步寫入緊接於呼叫之後者亦不影響該次結果', async function() {
            let cl = newCl()
            let rows = await fill(cl, 300)
            let wo = mk(cl)
            let raw = openRaw(cl)
            let pm = wo.select({ v: 0 })
            for (let v of rows) {
                raw.putSync(v.id, { ...v, v: 1 })
            }
            same(await pm, rows)
            assert.equal((await wo.select({ v: 0 })).length, 0)
        })

        it('讓出期間持有明確之讀交易, 每次select各一; 讀完即歸還; 不分段者與排隊中者不取得', async function() {
            let cl = newCl()
            let rows = await fill(cl, 1000)
            let c2 = newCl()
            let few = await fill(c2, 5)
            let [r, r2] = [mkSpy(cl), mkSpy(c2)]

            let pms = [r.wo.select(), r.wo.select()]
            assert.equal(r.held(), 2)
            for (let rs of await Promise.all(pms)) {
                same(rs, rows)
            }
            assert.equal(r.held(), 0)

            let pm = r2.wo.select()
            assert.equal(r2.held(), 0)
            same(await pm, few)

            //排隊者輪到讀取時才取得
            freeze()
            let n = fillGate()
            let s = watch(r.wo.select())
            await turns(5)
            assert.equal(r.held(), 0)
            r.take()
            giveAll(n)
            while (!s.done && r.rows() === 0) {
                await turn()
            }
            assert.equal(s.done, false)
            assert.equal(r.held(), 1)
            same(await s.pm, rows)
            assert.equal(r.held(), 0)
        })

    })


    describe('SR3 讀取期間讓出主執行緒', function() {

        it('[修前紅] 每列約1毫秒之600列: 其間計時器之最大延遲低於200毫秒', async function() {
            let cl = newCl()
            let rows = await fill(cl, 600)
            let r = mkSpy(cl, () => {
                let t0 = process.hrtime.bigint()
                while (process.hrtime.bigint() - t0 < 1000000n) {
                    //佔用主執行緒
                }
            })
            let max = 0
            let n = 0
            let last = Date.now()
            let tm = setInterval(() => {
                n++
                max = Math.max(max, Date.now() - last)
                last = Date.now()
            }, 5)
            let rs = await r.wo.select()
            max = Math.max(max, Date.now() - last)
            clearInterval(tm)
            same(rs, rows)
            assert.ok(n >= 10, `計時器執行 ${n} 次`)
            assert.ok(max < 200, `最大延遲 ${max} 毫秒`)
        })

        it('[修前紅] 列大者每段以時間為界: 自第一列讀得後滿4毫秒即讓出', async function() {
            let cl = newCl()
            let rows = await fill(cl, 23)
            let t = 0
            let r = mkSpy(cl, () => {
                t += 1
            })
            performance.now = () => t
            let s = watch(r.wo.select())
            let seen = [r.rows()]
            while (!s.done) {
                await turn()
                seen.push(r.rows())
            }
            same(await s.pm, rows)
            assert.deepEqual(seen.map((v, i) => v - (seen[i - 1] ?? 0)).filter((v) => v > 0), [5, 5, 5, 5, 3])
        })

        it('讓出不受使用端換掉setImmediate影響', async function() {
            let cl = newCl()
            let rows = await fill(cl, 1000)
            let wo = mk(cl)
            let orig = globalThis.setImmediate
            let calls = []
            globalThis.setImmediate = (fn) => {
                calls.push(fn)
            }
            let s = null
            let ok = false
            try {
                s = watch(wo.select())
                for (let i = 0; i < 200 && !s.done; i++) {
                    await new Promise((resolve) => orig(resolve))
                }
                ok = s.done
            }
            finally {
                globalThis.setImmediate = orig
                calls.forEach((fn) => fn()) //令其仍可結束, 不影響其後各案
            }
            assert.ok(ok, '換掉期間即讀完')
            same(await s.pm, rows)
        })

    })


    describe('SR4 逐列判定, 只收命中之列', function() {

        it('[修前紅] 讀得一列即判定該列, 不待整表讀完', async function() {
            for (let n of [5, 250]) {
                let cl = newCl()
                let rows = await fill(cl, n)
                let log = []
                let r = mkSpy(cl, (i, k, kv) => {
                    log.push(`讀${k}`)
                    let g = kv.value.g
                    Object.defineProperty(kv.value, 'g', {
                        get: () => {
                            if (log.at(-1) !== `判${k}`) {
                                log.push(`判${k}`)
                            }
                            return g
                        },
                        enumerable: true,
                    })
                })
                let rs = await r.wo.select({ g: 3 })
                let seq = [...log]
                assert.equal(rs.length, rows.filter((v) => v.g === 3).length)
                assert.equal(seq.join(), rows.flatMap((v, i) => [`讀${i + 1}`, `判${i + 1}`]).join())
            }
        })

        it('[對照] 各種條件之結果與次序同逐列判定整表, 跨段亦同', async function() {
            let cl = newCl()
            let rows = await fill(cl, 1000)
            let wo = mk(cl)
            for (let [find, fn] of [
                [undefined, () => true],
                [{}, () => true],
                [{ g: 3 }, (v) => v.g === 3],
                [{ g: { $ne: 3 } }, (v) => v.g !== 3],
                [{ id: { $gte: idOf(195) } }, (v) => v.id >= idOf(195)],
                [{ $or: [{ id: idOf(199) }, { id: idOf(200) }, { id: idOf(999) }] }, (v) => [199, 200, 999].includes(Number(v.id.slice(1)))],
                [{ none: null }, () => true],
                [{ g: 99 }, () => false],
            ]) {
                same(await wo.select(find), rows.filter(fn), `${JSON.stringify(find)} `)
            }
        })

        it('[對照] 他方寫入之非物件與undefined之值, 分段與否皆照改前收入', async function() {
            for (let n of [3, 400]) {
                let cl = newCl()
                let rows = await fill(cl, n)
                let raw = openRaw(cl)
                for (let [k, v] of [['a1', null], ['a2', 'x'], ['a3', 5], ['z1', undefined]]) {
                    await raw.put(k, v)
                }
                let rs = await mk(cl).select()
                assert.equal(rs.length, n + 4)
                assert.deepEqual(rs.slice(0, 3), [null, 'x', 5])
                assert.equal(rs.at(-1), undefined)
                same(rs.slice(3, -1), rows)
            }
        })

    })


    describe('SR5 同時進行之分段讀取有上限', function() {

        it('上限為4, 全數歸還後可再取得同數', function() {
            for (let i = 0; i < 3; i++) {
                let n = fillGate()
                giveAll(n)
                assert.equal(n, 4)
            }
        })

        it('兩實例共200個同時之select全部成功, 期間另一程序持續提交: 讀取槽不逾上限加現行用量, 結束後歸還', async function() {
            let cl = newCl()
            let rows = await fill(cl, 1000)
            let was = [mk(cl), mk(cl)]
            let child = fork(path.resolve('./test/tools/rawLmdbWriter.mjs'), [path.resolve(`${root}/worm/${cl}`)], { windowsHide: true })
            closes.push(() => child.exitCode === null && child.kill()) //中途失敗而未走到exit者, 由afterEach結束
            let ask = (m) => new Promise((resolve) => {
                child.once('message', resolve)
                if (m) {
                    child.send(m)
                }
            })
            await ask(null)
            await ask({ cmd: 'loopStart', pid: process.pid })
            let m0 = await ask({ cmd: 'mark' })
            let rs = await Promise.allSettled(Array.from({ length: 200 }, (_, i) => was[i % 2].select({ v: 0 })))
            let st = await ask({ cmd: 'loopStop' })
            child.send({ cmd: 'exit' })
            await new Promise((resolve) => child.once('exit', resolve))

            assert.equal(rs.filter((r) => r.status === 'rejected').length, 0)
            for (let r of rs) {
                same(r.value, rows)
            }
            assert.ok(st.nCommit > m0.nCommit, '其間他程序有提交')

            //同程序二實例共用一個lmdb環境, 現行用量為各實例1個
            assert.ok(st.maxSlots <= 4 + 2, `讀取槽最多 ${st.maxSlots}`)

            let raw = openRaw(cl)
            await turns(5)
            assert.ok(slots(raw) <= 2, `結束後 ${slots(raw)}`)
        })

        it('名額已滿者排隊而不讀取也不占讀取槽, 有名額後才完成; 依呼叫先後', async function() {
            let cl = newCl()
            let rows = await fill(cl, 1000)
            let r = mkSpy(cl)
            let raw = openRaw(cl)
            await turns(3)
            let s0 = slots(raw)
            let n = fillGate()
            let order = []
            let ss = [0, 1, 2].map((i) => watch(r.wo.select().then((rs) => {
                order.push(i)
                return rs
            })))
            let nRow = r.rows()
            await turns(30)
            assert.deepEqual(ss.map((s) => s.done), [false, false, false])
            assert.equal(r.rows(), nRow, '排隊期間不讀取')
            assert.ok(slots(raw) <= s0 + 1, `排隊期間 ${slots(raw)}, 原 ${s0}`)
            giveAll(1)
            for (let s of ss) {
                same(await s.pm, rows)
            }
            assert.deepEqual(order, [0, 1, 2])
            giveAll(n - 1)
            let n2 = fillGate()
            giveAll(n2)
            assert.equal(n2, n, '名額全數歸還')
        })

        it('排隊者之時點為開始讀取時: 可見呼叫前已提交之寫入, 亦可見排隊期間之寫入', async function() {
            let cl = newCl()
            let rows = await fill(cl, 1000)
            let [w1, w2] = [mk(cl), mk(cl)]
            let n = fillGate()
            await w1.insert({ id: 'z1' })
            let s1 = watch(w1.select())
            let s2 = watch(w2.select())
            await w1.insert({ id: 'z2' })
            await turns(5)
            assert.ok(!s1.done && !s2.done)
            giveAll(n)
            for (let s of [s1, s2]) {
                same(await s.pm, [...rows, { id: 'z1' }, { id: 'z2' }])
            }
        })

        it('輪到前一刻才提交者, 排隊者亦可見: 不沿用提交前所取之讀交易', async function() {
            let cl = newCl()
            let rows = await fill(cl, 1000)
            let wo = mk(cl)
            let raw = openRaw(cl)
            let n = fillGate()
            let s = watch(wo.select())

            //lmdb-js於取得讀交易時以setTimeout(…, 0)排定其重設, 延後之, 令輪到時提交前所取之讀交易仍在; 先前已排定者亦會重設, 故先等其執行完
            let orig = globalThis.setTimeout
            await new Promise((resolve) => orig(resolve, 20))
            globalThis.setTimeout = (fn, ms, ...as) => orig(fn, Math.max(ms, 300), ...as)
            let pm = null
            try {
                pm = wo.selectByPk(idOf(1))
            }
            finally {
                globalThis.setTimeout = orig
            }
            raw.putSync('z1', { id: 'z1' })
            giveAll(n)
            same(await s.pm, [...rows, { id: 'z1' }])
            same([await pm], [rows[1]])
        })

        it('名額已滿時, 列數少之表與以主鍵取列者照常', async function() {
            let [c1, c2] = [newCl(), newCl()]
            let rows = await fill(c1, 1000)
            let few = await fill(c2, 5)
            let n = fillGate()
            try {
                same(await mk(c2).select(), few)
                same(await mk(c1).select({ id: idOf(7) }), [rows[7]])
            }
            finally {
                giveAll(n)
            }
        })

    })


    describe('SR6 關閉', function() {
        let msg = 'can not select by closed client, instance can not be used after close()'

        it('分段讀取進行中關閉: 該次照常完成, 期間拒絕新操作, 讀完才關閉, 讀取槽歸還', async function() {
            let cl = newCl()
            let rows = await fill(cl, 1000)
            let wo = WOrm({ url: root, db: 'worm', cl })
            let raw = openRaw(cl)
            let log = []
            let pm = wo.select().then((rs) => {
                log.push('select')
                return rs
            })
            let pmClose = wo.close().then(() => log.push('close'))
            assert.equal(await wo.select().then(() => '', (e) => e.message), msg)
            assert.equal(await wo.insert({ id: 'z' }).then(() => '', (e) => e.message), msg.replace('select', 'insert'))
            assert.deepEqual(log, [])
            same(await pm, rows)
            await pmClose
            assert.deepEqual(log, ['select', 'close'])
            assert.equal(slots(raw), 0)
        })

        it('沒有進行中者時於呼叫當下即關閉環境, 先前之分段讀取(含失敗者)已結束即不再等候', async function() {
            for (let isBad of [false, true]) {
                let cl = newCl()
                isBad ? cl = await mkBad(1000, 'z') : await fill(cl, 1000)
                let r = mkSpy(cl)
                assert.equal(await r.wo.select().then(() => false, () => true), isBad)
                await turn()
                let pm = r.wo.close()
                assert.equal(r.nClose(), 1)
                await pm
            }
            let r = mkSpy(newCl())
            let pm = r.wo.close()
            assert.equal(r.nClose(), 1)
            await pm
        })

        it('排隊中關閉: 該次照常完成, 期間拒絕新操作, 讀完才關閉', async function() {
            let cl = newCl()
            let rows = await fill(cl, 1000)
            let wo = WOrm({ url: root, db: 'worm', cl })
            let n = fillGate()
            let s = watch(wo.select())
            let c = watch(wo.close())
            await turns(20)
            assert.ok(!s.done && !c.done)
            assert.equal(await wo.select().then(() => '', (e) => e.message), msg)
            giveAll(n)
            same(await s.pm, rows)
            await c.pm
            let n2 = fillGate()
            giveAll(n2)
            assert.equal(n2, n)
        })

        it('200個同時之select後立即關閉: 全部照常完成', async function() {
            let cl = newCl()
            let rows = await fill(cl, 1000)
            let wo = WOrm({ url: root, db: 'worm', cl })
            let raw = openRaw(cl)
            let pms = Array.from({ length: 200 }, () => wo.select())
            await wo.close()
            for (let pm of pms) {
                same(await pm, rows)
            }
            assert.equal(slots(raw), 0)
        })

        it('同程序另一實例與另一程序於讀取期間關閉, 不影響該次', async function() {
            let cl = newCl()
            let rows = await fill(cl, 300)
            let w2 = WOrm({ url: root, db: 'worm', cl })
            await w2.select({ id: 'none' })
            let call = await mkChild(cl)
            await call('select', { id: 'none' })
            for (let end of [() => w2.close(), () => call.end()]) {
                let flag = { done: false }
                let r = mkSpy(cl, slowUntil(flag))
                let s = watch(r.wo.select())
                await end()
                assert.equal(s.done, false)
                assert.ok(flag.k < 300)
                flag.done = true
                same(await s.pm, rows)
            }
        })

    })


    describe('SR7 途中某列無法解碼', function() {
        it('整批reject, 訊息同列數少之表, error事件恰一次且data為null; 讀取槽與名額歸還', async function() {
            let msgs = []
            let evs = []
            for (let [n, id] of [[5, idOf(3)], [1000, idOf(3)], [1000, idOf(700)], [1000, 'z']]) {
                let cl = await mkBad(n, id)
                let raw = openRaw(cl)
                let r = mkSpy(cl)
                let wo = r.wo
                wo.on('error', (...as) => evs.push(as))
                let w2 = mk(cl)
                for (let i = 0; i < 10; i++) {
                    evs = []
                    let e = await wo.select({ g: 1 }).then(() => null, (e) => e)
                    assert.ok(e instanceof Error)
                    msgs.push(e.message)
                    assert.deepEqual(evs, [['select', null, e.message]])
                    assert.equal(r.held(), 0)
                    await w2.insert({ id: `zz${i}` }) //有新提交時lmdb-js才另開讀交易, 否則沿用同一個而看不出未歸還
                }
                same(await wo.select({ id: idOf(4) }), [mkRows(5)[4]])
                await turns(3)
                assert.ok(slots(raw) <= 3, `讀取槽 ${slots(raw)}`)
                let k = fillGate()
                giveAll(k)
                assert.equal(k, 4)
            }
            assert.equal(new Set(msgs).size, 1, [...new Set(msgs)].join(' | '))
            assert.notEqual(msgs[0], '')
        })

        it('排隊者中有失敗者, 其後者照常', async function() {
            let cl = await mkBad(1000, idOf(700))
            let c2 = newCl()
            let rows = await fill(c2, 1000)
            let [w1, w2] = [mk(cl), mk(c2)]
            let n = fillGate()
            let pms = [w1.select(), w2.select(), w1.select(), w2.select()].map((pm) => pm.catch((e) => e))
            giveAll(n)
            let rs = await Promise.all(pms)
            assert.ok(rs[0] instanceof Error && rs[2] instanceof Error)
            same(rs[1], rows)
            same(rs[3], rows)
        })

    })


    describe('SR8 delAll不分段', function() {

        it('[對照] 候選之列於呼叫當下同步讀完, 有無條件皆然', async function() {
            for (let find of [undefined, { g: 3 }]) {
                let cl = newCl()
                await fill(cl, 1000)
                let r = mkSpy(cl)
                let pm = r.wo.delAll(find)
                assert.equal(r.rows(), 1000)
                let res = await pm
                let n = find ? 100 : 1000
                assert.deepEqual(res, { n, nDeleted: n, ok: 1 })
                assert.equal((await r.wo.select()).length, 1000 - n)
            }
        })

        it('[對照] 途中某列無法解碼者整批reject而不刪除, 反覆失敗亦歸還讀取槽', async function() {
            let cl = await mkBad(1000, idOf(700))
            let raw = openRaw(cl)
            let wo = mk(cl)
            let w2 = mk(cl)
            for (let i = 0; i < 10; i++) {
                assert.ok(await wo.delAll({ g: 1 }).then(() => null, (e) => e) instanceof Error)
                await w2.insert({ id: `z${i}` }) //有新提交時lmdb-js才另開讀交易, 否則沿用同一個而看不出未歸還
            }
            await turns(3)
            assert.ok(slots(raw) <= 3, `讀取槽 ${slots(raw)}`)
            same(await wo.select({ id: idOf(1) }), [mkRows(2)[1]])
        })

    })


    describe('SR9 useCache', function() {
        let N = 300

        let WRITES = {
            'insert': (wo) => wo.insert({ id: 'z' }),
            'insertBulk': (wo) => wo.insertBulk([{ id: 'z' }]),
            'save(修改)': (wo) => wo.save({ id: idOf(1), v: 1 }),
            'save(自動插入)': (wo) => wo.save({ id: 'z', v: 1 }, { autoInsert: true }),
            'del': (wo) => wo.del({ id: idOf(1) }),
            'delAll': (wo) => wo.delAll({ g: 1 }),
        }

        for (let name of Object.keys(WRITES)) {

            it(`讀取期間本實例${name}: 該次結果不含之, 其後不得由快取取得舊資料`, async function() {
                let cl = newCl()
                let rows = await fill(cl, N)
                let flag = { done: false }
                let r = mkSpy(cl, slowUntil(flag), { useCache: true })
                let s = watch(r.wo.select())
                await WRITES[name](r.wo)
                assert.equal(s.done, false, '寫入完成時讀取尚未結束')
                flag.done = true
                same(await s.pm, rows)
                let now = await mk(cl).select()
                assert.notEqual(JSON.stringify(now), JSON.stringify(rows), '寫入有作用')
                same(await r.wo.select(), now)
            })

        }

        it('讀取期間無寫入者成為快取, 其後不再讀取; 有條件者亦然; 回傳者為獨立複本', async function() {
            let cl = newCl()
            let rows = await fill(cl, 1000)
            let r = mkSpy(cl, null, { useCache: true })
            let r1 = await r.wo.select({ g: 3 })
            same(r1, rows.filter((v) => v.g === 3))
            assert.equal(r.take().nRange, 1)
            r1[0].v = 'x'
            let r2 = await r.wo.select()
            same(r2, rows)
            r2[0].v = 'x'
            same(await r.wo.select(), rows)
            assert.equal(r.take().nRange, 0)
        })

        it('排隊期間已有快取者直接使用, 不再讀取整表', async function() {
            let cl = newCl()
            let rows = await fill(cl, 1000)
            let r = mkSpy(cl, null, { useCache: true })
            let n = fillGate()
            let pms = [r.wo.select(), r.wo.select({ g: 3 }), r.wo.select()]
            assert.equal(r.take().nRange, 3, '各自讀第一段')
            giveAll(1) //只放一個名額, 令依序進行
            same(await pms[0], rows)
            same(await pms[1], rows.filter((v) => v.g === 3))
            same(await pms[2], rows)
            assert.equal(r.take().nRange, 1)
            giveAll(n - 1)
        })

        it('排隊期間快取建立後又因寫入而重設者, 重新讀取', async function() {
            let cl = newCl()
            let rows = await fill(cl, 1000)
            let wo = mk(cl, { useCache: true })
            let n = fillGate()
            let s = watch(wo.select())
            await wo.insert({ id: 'z' })
            giveAll(n)
            same(await s.pm, [...rows, { id: 'z' }])
            await wo.insert({ id: 'z2' })
            same(await wo.select(), [...rows, { id: 'z' }, { id: 'z2' }])
        })

    })

})
