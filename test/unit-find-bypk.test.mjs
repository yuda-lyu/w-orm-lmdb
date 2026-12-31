import assert from 'assert/strict'
import path from 'path'
import fs from 'fs'
import { keyValueToBuffer, open } from 'lmdb'
import WOrm from '../src/WOrmLmdb.mjs'
import spyReads from './tools/spyReads.mjs'


//條件可由主鍵限定者, select與delAll只取該些主鍵之列而不讀整表(帳本R-PKFIND-01)
//案名標[修前紅]者, 於套用本規則前之src為紅; 標[對照]者為結果不變之對照, 套用前後皆綠
//不讀整表以讀取次數驗(nRange為getRange之呼叫次數, keys為get之各鍵), 不以耗時驗
describe('find-bypk', function() {
    let root = './test/_tmp/find-bypk'
    let nCl = 0
    let closes = []

    before(function() {
        fs.rmSync(root, { recursive: true, force: true })
    })

    afterEach(async function() {
        for (let fn of closes.reverse()) {
            await fn()
        }
        closes = []
    })

    after(function() {
        fs.rmSync(root, { recursive: true, force: true })
    })

    let newCl = () => `c${nCl++}`
    let mk = (cl, opt = {}) => {
        let wo = WOrm({ url: root, db: 'worm', cl, ...opt })
        closes.push(() => wo.close())
        return wo
    }
    let mkSpy = (cl, opt = {}, hook = null) => {
        let r = spyReads(() => WOrm({ url: root, db: 'worm', cl, ...opt }), hook)
        closes.push(() => r.wo.close())
        return r
    }
    let openRaw = (cl, opt = {}) => {
        let db = open({ path: path.resolve(`${root}/worm/${cl}`), compression: true, useVersions: true, ...opt })
        closes.push(() => db.close())
        return db
    }
    let listen = (wo) => {
        let evs = []
        wo.on('change', (...a) => evs.push(['change', ...a]))
        wo.on('error', (...a) => evs.push(['error', ...a]))
        return evs
    }
    let bad = Buffer.from([0xd9, 0x50, 0x41]) //截斷之msgpack字串, 無法解碼

    //ROWS, 鍵序為a、b、c、d、e
    let ROWS = ['c', 'a', 'e', 'b', 'd'].map((id) => ({ id, g: id < 'c' ? 'x' : 'y' }))
    let rowOf = (id) => ROWS.find((v) => v.id === id)
    let U = 'a'.repeat(1979) //鍵編碼後超過1978位元組


    describe('reads', function() {

        //[條件, 應讀取之鍵, 命中之列]
        let byKey = [
            [{ id: 'a' }, ['a'], ['a']],
            [{ id: 'zz' }, ['zz'], []],
            [{ id: '' }, [''], []],
            [{ id: { $eq: 'b' } }, ['b'], ['b']],
            [{ id: { $in: ['d', 'a', 'zz', 'd'] } }, ['a', 'd', 'zz'], ['a', 'd']],
            [{ id: { $in: [] } }, [], []],
            [{ id: 'a', g: 'x' }, ['a'], ['a']],
            [{ id: 'a', g: 'y' }, ['a'], []],
            [{ id: { $eq: 'a', $ne: 'a' } }, ['a'], []],
            [{ id: { $in: ['a', 'b'], $nin: ['a'] } }, ['a', 'b'], ['b']],
            [{ id: { $eq: 5, $in: ['a'] } }, ['a'], []],
            [{ $and: [{ g: 'x' }, { id: 'b' }] }, ['b'], ['b']],
            [{ $and: [{ g: 'x' }, { id: { $in: ['c', 'b'] } }] }, ['b', 'c'], ['b']],
            [{ id: { $ne: 'a' }, $and: [{ id: 'b' }] }, ['b'], ['b']],
            [{ id: 'a', $and: [{ id: 'b' }] }, ['a'], []],
            [{ id: 'a', $or: [{ g: 'y' }, { id: 'a' }] }, ['a'], ['a']],
            [{ id: 'a', constructor: null }, ['a'], ['a']],
            [{ id: U }, [], []],
            [{ id: { $in: [U, 'a'] } }, ['a'], ['a']],
        ]
        for (let [find, keys, ids] of byKey) {
            let nm = JSON.stringify(find).replaceAll(U, '<1979 bytes>')

            it(`[修前紅] select(${nm}) reads only the given keys`, async function() {
                let { wo, take } = mkSpy(newCl())
                await wo.insert(ROWS)
                take()
                assert.deepEqual(await wo.select(find), ids.map(rowOf))
                assert.deepEqual(take(), { nRange: 0, keys })
            })

            it(`[修前紅] delAll(${nm}) reads only the given keys, and again those it deletes`, async function() {
                let { wo, take } = mkSpy(newCl())
                await wo.insert(ROWS)
                take()
                let evs = listen(wo)
                let r = { n: ids.length, nDeleted: ids.length, ok: 1 }
                assert.deepEqual(await wo.delAll(find), r)
                assert.deepEqual(take(), { nRange: 0, keys: [...keys, ...ids] })
                assert.deepEqual(evs, [['change', 'delAll', null, r]])
                assert.deepEqual((await wo.select()).map((v) => v.id), ['a', 'b', 'c', 'd', 'e'].filter((v) => !ids.includes(v)))
            })
        }

        //不能由主鍵限定者讀整表一次, 不另以主鍵取列
        let byScan = [
            [undefined, ['a', 'b', 'c', 'd', 'e']],
            [{}, ['a', 'b', 'c', 'd', 'e']],
            [{ g: 'x' }, ['a', 'b']],
            [{ id: { $ne: 'a' } }, ['b', 'c', 'd', 'e']],
            [{ id: { $nin: ['a', 'b'] } }, ['c', 'd', 'e']],
            [{ id: { $gte: 'd' } }, ['d', 'e']],
            [{ id: null }, []],
            [{ id: { $eq: null } }, []],
            [{ id: 5 }, []],
            [{ id: new Date(0) }, []],
            [{ id: { $in: ['a', 5] } }, ['a']],
            [{ $or: [{ id: 'a' }, { g: 'y' }] }, ['a', 'c', 'd', 'e']],
            [{ $and: [{ g: 'x' }, { id: { $gt: 'a' } }] }, ['b']],
            [{ id: 'a\uFFFD' }, []],
        ]
        for (let [find, ids] of byScan) {
            it(`[對照] select(${JSON.stringify(find)}) reads the whole table once`, async function() {
                let { wo, take } = mkSpy(newCl())
                await wo.insert(ROWS)
                take()
                assert.deepEqual(await wo.select(find), ids.map(rowOf))
                assert.deepEqual(take(), { nRange: 1, keys: [] })
            })
        }

        //快取須為全表: 以主鍵取列之結果不得成為快取, 有快取者不讀資料庫
        it('[對照] with useCache a condition on id reads the whole table once and then uses the cache', async function() {
            let { wo, take } = mkSpy(newCl(), { useCache: true })
            await wo.insert(ROWS)
            take()
            assert.deepEqual(await wo.select({ id: 'a' }), [rowOf('a')])
            assert.deepEqual(take(), { nRange: 1, keys: [] })
            assert.deepEqual((await wo.select()).map((v) => v.id), ['a', 'b', 'c', 'd', 'e'])
            assert.deepEqual(await wo.select({ id: { $in: ['b', 'a'] } }), [rowOf('a'), rowOf('b')])
            assert.deepEqual(take(), { nRange: 0, keys: [] })
        })

        it('[修前紅] with useCache delAll still reads the database, by key', async function() {
            let cl = newCl()
            let { wo, take } = mkSpy(cl, { useCache: true })
            await wo.insert(ROWS)
            await wo.select()
            openRaw(cl).putSync('n', { id: 'n', g: 'z' })
            take()
            assert.deepEqual(await wo.delAll({ id: 'n' }), { n: 1, nDeleted: 1, ok: 1 })
            assert.deepEqual(take(), { nRange: 0, keys: ['n', 'n'] })
        })

    })


    describe('same as reading the whole table', function() {

        //次序為鍵編碼後之位元組序, 與字串序(UTF-16)不同: U+E000於字串序在代理對之後, 於位元組序在前
        it('[對照] $in returns rows in the order of the table, not of the list or of string comparison', async function() {
            let ids = ['\u{1F600}', '\uE000', 'b', '中', '\u001Bz', 'B', '10', '9']
            let wo = mk(newCl())
            await wo.insert(ids.map((id) => ({ id })))
            let all = (await wo.select()).map((v) => v.id)
            assert.deepEqual(all, ['\u001Bz', '10', '9', 'B', 'b', '中', '\uE000', '\u{1F600}'])
            assert.notDeepEqual(all, ids.slice().sort())
            assert.deepEqual((await wo.select({ id: { $in: ids } })).map((v) => v.id), all)
            assert.deepEqual((await wo.select({ id: { $in: ids.slice().reverse() } })).map((v) => v.id), all)
        })

        //useCache之實例一律讀整表後判定, 作為對照之結果; 修前紅者為最後之前提(無以主鍵讀取者), 逐組之比對於修前後皆同
        it('[修前紅] 1200 random conditions on random rows give the same rows, order and types', async function() {
            this.timeout(60000)
            let s = 1625
            let rnd = () => { //mulberry32, 固定種子
                s = (s + 0x6D2B79F5) | 0
                let t = Math.imul(s ^ (s >>> 15), 1 | s)
                t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
                return ((t ^ (t >>> 14)) >>> 0) / 4294967296
            }
            let int = (n) => Math.floor(rnd() * n)
            let pick = (vs) => vs[int(vs.length)]
            let IDS = ['a', 'b', 'A', '5', '05', 'null', 'constructor', '__proto__', 'toString', '$eq', '\uFFFF', '\u{1F600}', '\uE000', '中', '中文', '\u0001a', '\uFFFD', 'x\uFFFD', 'L'.repeat(64), 'm'.repeat(1978)]
            let scal = () => pick([0, 1, -1, 'x', 'y', '', true, false, new Date(0)])
            let mkRow = (id) => {
                let r = { id }
                for (let k of ['a', 'b', 'constructor']) {
                    if (rnd() < 0.5) {
                        r[k] = rnd() < 0.2 ? null : scal()
                    }
                }
                if (rnd() < 0.2) {
                    r.o = pick([{ p: [1, null] }, new Map([['k', { v: 1 }]]), Buffer.from([1, 2]), 12345678901234567n])
                }
                return r
            }
            let pk = () => (rnd() < 0.9 ? pick(IDS) : pick(['zz', '', U, 'n'.repeat(9000)]))
            let list = () => Array.from({ length: int(8) }, pk)
            let idCond = () => pick([
                pk,
                () => ({ $eq: pk() }),
                () => ({ $in: list() }),
                () => ({ $in: [...IDS, ...list()] }),
                () => ({ $in: list(), $ne: pk() }),
                () => ({ $eq: pk(), $in: list() }),
                () => ({ $in: [...list(), 5] }),
                () => ({ $nin: [pk()] }),
                () => pick([null, 5, { $gt: 'a' }]),
            ])()
            let doc = (depth) => {
                let r = {}
                if (rnd() < 0.7) {
                    r.id = idCond()
                }
                if (rnd() < 0.4) {
                    r[pick(['a', 'b', 'constructor'])] = pick([scal(), null, { $ne: scal() }, { $in: [scal(), scal()] }, { $gte: scal() }])
                }
                for (let op of ['$and', '$or']) {
                    if (depth > 0 && rnd() < 0.3) {
                        r[op] = Array.from({ length: 1 + int(3) }, () => doc(depth - 1))
                    }
                }
                return Object.keys(r).length > 0 ? r : { a: scal() }
            }
            let nKey = 0
            let nHit = 0
            for (let t = 0; t < 12; t++) {
                let cl = newCl()
                let whole = mk(cl, { useCache: true })
                let { wo, take } = mkSpy(cl)
                await whole.insert(IDS.filter(() => rnd() < 0.7).map(mkRow))
                for (let i = 0; i < 100; i++) {
                    let find = doc(2)
                    let r = await wo.select(find)
                    assert.deepEqual(r, await whole.select(find), JSON.stringify(find))
                    nKey += take().nRange === 0 ? 1 : 0
                    nHit += r.length > 0 ? 1 : 0
                }
            }

            //前提: 兩種讀法與有命中者皆有足夠之組數
            assert.ok(nKey > 400 && nKey < 1000, `by key: ${nKey}`)
            assert.ok(nHit > 300, `with rows: ${nHit}`)
        })

        it('[對照] the returned rows are copies: changing them does not change what is read next', async function() {
            let wo = mk(newCl())
            await wo.insert({ id: 'a', o: { p: [1] } })
            for (let i = 0; i < 2; i++) {
                let [r] = await wo.select({ id: 'a' })
                assert.deepEqual(r, { id: 'a', o: { p: [1] } })
                r.o.p.push(2)
                r.id = 'changed'
            }
        })

        //兩次取列之間他方提交: 讀取中之快照不變, 其後之呼叫才見到
        it('[修前紅] all keys of one call are read from one snapshot', async function() {
            let cl = newCl()
            let raw = null
            let nPut = 0
            let { wo } = mkSpy(cl, {}, (n) => {
                if (raw !== null && n === 1) {
                    raw.putSync('b', { id: 'b', v: 'new' })
                    nPut++
                }
            })
            await mk(cl).insert([{ id: 'a', v: 'old' }, { id: 'b', v: 'old' }])
            raw = openRaw(cl)
            assert.deepEqual(await wo.select({ id: { $in: ['a', 'b'] } }), [{ id: 'a', v: 'old' }, { id: 'b', v: 'old' }])
            assert.equal(nPut, 1)
            assert.deepEqual(await wo.select({ id: { $in: ['a', 'b'] } }), [{ id: 'a', v: 'old' }, { id: 'b', v: 'new' }])
        })

    })


    describe('errors', function() {

        let settle = async(pm) => {
            try {
                return { resolve: await pm }
            }
            catch (err) {
                return { reject: err.message }
            }
        }

        let mkBad = async() => {
            let cl = newCl()
            let raw = openRaw(cl, { encoding: 'binary' })
            raw.putSync('bad', bad)
            let wo = mk(cl)
            await wo.insert({ id: 'a', v: 1 })
            return { wo, evs: listen(wo), raw }
        }

        for (let fn of ['select', 'delAll']) {

            it(`[對照] ${fn} rejects with one error event when a requested row cannot be decoded`, async function() {
                let { wo, evs, raw } = await mkBad()
                for (let find of [{ id: 'bad' }, { id: { $in: ['a', 'bad'] } }]) {
                    evs.length = 0
                    let r = await settle(wo[fn](find))
                    assert.equal(typeof r.reject, 'string', JSON.stringify(r))
                    assert.deepEqual(evs, [['error', fn, null, r.reject]])
                }
                assert.deepEqual([raw.doesExist('a'), raw.doesExist('bad')], [true, true])
            })

            //讀取交易之名額(預設126)用盡屬環境層錯誤, 不得回報為查無
            it(`[對照] ${fn} rejects when no reader slot is left`, async function() {
                let cl = newCl()
                let wo = mk(cl)
                await wo.insert({ id: 'a' })
                let evs = listen(wo)
                let dbs = []
                try {
                    await assert.rejects(async() => {
                        for (let i = 0; i < 200; i++) {
                            let db = open({ path: path.resolve(`${root}/worm/${cl}`), compression: true, useVersions: true })
                            dbs.push({ db, txn: null })
                            dbs[i].txn = db.useReadTransaction()
                            db.get('a')
                        }
                    }, /MDB_READERS_FULL/)
                    let r = await settle(wo[fn]({ id: 'a' }))
                    assert.match(r.reject, /MDB_READERS_FULL/)
                    assert.deepEqual(evs, [['error', fn, null, r.reject]])
                }
                finally {
                    //名額於關閉實例時才歸還
                    for (let { db, txn } of dbs) {
                        txn?.done()
                        await db.close()
                    }
                }
                assert.deepEqual(await wo.select({ id: 'a' }), [{ id: 'a' }])
            })

            it(`[對照] ${fn} on a closing and on a closed instance rejects without reading`, async function() {
                let { wo, take } = mkSpy(newCl())
                await wo.insert({ id: 'a' })
                take()
                let msg = `can not ${fn} by closed client, instance can not be used after close()`
                let pm = wo.close()
                assert.deepEqual(await settle(wo[fn]({ id: 'a' })), { reject: msg })
                await pm
                assert.deepEqual(await settle(wo[fn]({ id: 'a' })), { reject: msg })
                assert.deepEqual(take(), { nRange: 0, keys: [] })
            })

            //入口之已關閉判斷通過後、讀取前才關閉(條件為Proxy而於檢核時關閉實例): 讀取前須再擋
            it(`[對照] ${fn} on an instance closed while the condition is checked rejects without reading`, async function() {
                for (let cond of [{ id: 'a' }, { v: 1 }]) {
                    let { wo, take } = mkSpy(newCl())
                    await wo.insert({ id: 'a', v: 1 })
                    take()
                    let evs = listen(wo)
                    let msg = `can not ${fn} by closed client, instance can not be used after close()`
                    let pc = null
                    let find = new Proxy(cond, {
                        ownKeys(t) {
                            pc = wo.close()
                            return Reflect.ownKeys(t)
                        },
                    })
                    assert.deepEqual(await settle(wo[fn](find)), { reject: msg })
                    await pc
                    assert.deepEqual(evs, [['error', fn, null, msg]])
                    assert.deepEqual(take(), { nRange: 0, keys: [] })
                }
            })

        }

        //他列無法解碼者不再使本次呼叫失敗: 該列與條件無關而未被讀取(README之Breaking changes)
        it('[修前紅] a row that cannot be decoded does not affect a condition on other ids', async function() {
            let { wo, evs, raw } = await mkBad()
            assert.deepEqual(await wo.select({ id: 'a' }), [{ id: 'a', v: 1 }])
            assert.deepEqual(await wo.select({ id: 'zz' }), [])
            assert.equal(typeof (await settle(wo.select({ v: 1 }))).reject, 'string')
            evs.length = 0
            assert.deepEqual(await wo.delAll({ id: 'a' }), { n: 1, nDeleted: 1, ok: 1 })
            assert.deepEqual(evs, [['change', 'delAll', null, { n: 1, nDeleted: 1, ok: 1 }]])
            assert.deepEqual([raw.doesExist('a'), raw.doesExist('bad')], [false, true])
        })

        it('[對照] select called before close() still resolves', async function() {
            let wo = mk(newCl())
            await wo.insert({ id: 'a' })
            let pm = wo.select({ id: 'a' })
            let pc = wo.close()
            assert.deepEqual(await pm, [{ id: 'a' }])
            await pc
        })

    })


    describe('rows whose key differs from their id', function() {

        //舊版以含孤立代理字元之主鍵寫入者: 列之id讀回為U+FFFD, 仍須能以讀回之id查得並刪除(README之清除法)
        it('[對照] an old row with a lone surrogate in its key is still found and deleted by the id it reads back as', async function() {
            let cl = newCl()
            let raw = openRaw(cl)
            raw.putSync('x\uD800', { id: 'x\uD800', v: 1 })
            raw.putSync('b', { id: 'b' })
            let wo = mk(cl)
            let id = 'x\uFFFD\uFFFD\uFFFD'
            for (let find of [{ id }, { id: { $eq: id } }, { id: { $in: [id, 'zz'] } }, { $and: [{ id }] }]) {
                assert.deepEqual(await wo.select(find), [{ id, v: 1 }], JSON.stringify(find))
            }
            assert.deepEqual(await wo.delAll({ id: { $in: ['zz', id] } }), { n: 1, nDeleted: 1, ok: 1 })
            assert.deepEqual(await wo.select(), [{ id: 'b' }])
        })

        //已知限制: 他方寫入者以鍵定址, 不以列內之id
        it('[修前紅] limitation: a row written by others under another key is not found by its id, by both select and delAll', async function() {
            let cl = newCl()
            let raw = openRaw(cl)
            raw.putSync('k1', { id: 'other', v: 1 })
            raw.putSync('k2', 'other')
            let wo = mk(cl)
            assert.deepEqual(await wo.select({ id: 'other' }), [])
            assert.deepEqual(await wo.delAll({ id: 'other' }), { n: 0, nDeleted: 0, ok: 1 })
            assert.deepEqual(await wo.select({ id: 'k1' }), [])
            assert.deepEqual(await wo.select({ v: 1 }), [{ id: 'other', v: 1 }])
            assert.deepEqual(await wo.delAll({ v: 1 }), { n: 1, nDeleted: 1, ok: 1 })
        })

        //本套件之寫入: 鍵與列內之id相同
        let ids = ['a', '5', '中文', '\u{1F600}', '\u0001x', '\uFFFD', '__proto__', 'constructor', 'L'.repeat(64), 'm'.repeat(1978)]
        class Row {
            constructor(id) {
                this.id = id
                this.v = 1
            }

            toJSON() {
                return { id: 'other', v: this.v }
            }
        }
        let kinds = {
            'a plain object': (id) => ({ id, v: 1 }),
            'an object without prototype': (id) => Object.assign(Object.create(null), { id, v: 1 }),
            'an object with id on the prototype': (id) => Object.assign(Object.create({ id: 'other' }), { id, v: 1 }),
            'a plain object with a function named toJSON': (id) => ({ id, v: 1, toJSON: () => ({ id: 'other' }) }),
        }
        let writes = {
            'insert': (wo, rows) => wo.insert(rows),
            'insertBulk': (wo, rows) => wo.insertBulk(rows),
            'save adding rows': (wo, rows) => wo.save(rows),
            'save updating rows': async(wo, rows) => {
                await wo.insert(ids.map((id) => ({ id, w: 1 })))
                await wo.save(rows)
            },
            'save with merge false': async(wo, rows) => {
                await wo.insert(ids.map((id) => ({ id, w: 1 })))
                await wo.save(rows, { merge: false })
            },
        }
        let pairs = async(fn) => {
            let cl = newCl()
            await fn(mk(cl))
            //以值之id取鍵, 不用走訪所得之鍵: 走訪對部分長鍵之還原有誤(lmdb-js)
            let raw = openRaw(cl)
            return [...raw.getRange()].map(({ value }) => [value.id, raw.get(value.id)?.v])
        }
        for (let nm in writes) {
            it(`[對照] ${nm} stores every row under its own id`, async function() {
                for (let kind in kinds) {
                    let r = await pairs((wo) => writes[nm](wo, ids.map(kinds[kind])))
                    assert.deepEqual(r.map((v) => v[0]).sort(), ids.slice().sort(), kind)
                    assert.deepEqual(r.map((v) => v[1]), ids.map(() => 1), kind)
                }
                if (nm.startsWith('save')) {
                    //save只存自有欄位, 不採用類別之toJSON
                    let r = await pairs((wo) => writes[nm](wo, ids.map((id) => new Row(id))))
                    assert.deepEqual(r.map((v) => v[0]).sort(), ids.slice().sort())
                }
            })
        }

        it('[對照] rows given without id are stored under the generated id', async function() {
            for (let fn of ['insert', 'insertBulk', 'save']) {
                let r = await pairs((wo) => wo[fn]([{ v: 1 }, { v: 1 }]))
                assert.deepEqual(r.map((v) => v[1]), [1, 1], fn)
            }
        })

        //存入者為toJSON所回傳者(insert與insertBulk之類別實例; 三個寫入函數之自有toJSON函數且自有constructor欄之物件),
        //其id與該列之鍵不同或不存在時拒絕: 存入後不能以列內之id查得(R-ROWKEY-01)
        let mkOwn = (r) => ({ id: 'a', v: 1, constructor: 'x', toJSON: () => r })
        let mkInst = (r) => {
            class Inst {
                toJSON() {
                    return r
                }
            }
            return Object.assign(new Inst(), { id: 'a', v: 1 })
        }
        let sames = [{ id: 'a', v: 2 }]
        let others = [{ id: 'other', v: 1 }, { v: 1 }, Object.assign(Object.create({ id: 'a' }), { v: 1 }), { id: 5, v: 1 }, { id: null }, {}, ['a'], 'a', null]
        for (let fn of ['insert', 'insertBulk', 'save']) {
            for (let [nm, mkRow] of [['an instance of a class', mkInst], ['an object with its own toJSON and constructor', mkOwn]]) {
                it(`${fn} of ${nm}: rejected when toJSON does not keep the id`, async function() {
                    let isInstSave = fn === 'save' && mkRow === mkInst //save只存自有欄位, 不採用類別之toJSON
                    for (let r of [...others, ...sames]) {
                        let cl = newCl()
                        let wo = mk(cl)
                        let evs = listen(wo)
                        let rows = [{ id: 'ok', v: 0 }, mkRow(r)]
                        let msg = `can not ${fn} by data[1] whose toJSON does not keep the id`
                        let isBad = !isInstSave && others.includes(r)
                        let stored = isInstSave ? { id: 'a', v: 1 } : r
                        if (isBad && fn !== 'save') {
                            await assert.rejects(wo[fn](rows), (e) => e.message === msg)
                            assert.deepEqual([evs.length, evs[0][0], evs[0][3]], [1, 'error', msg])
                            assert.deepEqual(await wo.select(), [])
                            continue
                        }
                        let res = await wo[fn](rows)
                        if (isBad) {
                            assert.deepEqual(res, [{ n: 1, nInserted: 1, nModified: 0, ok: 1 }, { n: 1, nInserted: 0, nModified: 0, ok: 0, err: msg }])
                            assert.deepEqual(await wo.select(), [rows[0]])
                            continue
                        }
                        assert.deepEqual(await wo.select(), [stored, rows[0]])
                        assert.deepEqual(await wo.select({ id: 'a' }), [stored])
                    }
                })
            }
        }

        //帶自訂標籤之物件為一列(統一規格T15), 不因標籤而當成沒有保有id
        for (let fn of ['insert', 'insertBulk', 'save']) {
            it(`[修前紅] ${fn}: a toJSON result with a type tag of its own is a row, stored by its own fields`, async function() {
                class Tag {
                    get [Symbol.toStringTag]() {
                        return 'Tag'
                    }
                }
                let mkTag = (r) => Object.assign(new Tag(), r)
                for (let mkRow of fn === 'save' ? [mkOwn] : [mkInst, mkOwn]) {
                    for (let r of [mkTag({ id: 'a', v: 2 }), { id: 'a', v: 2, [Symbol.toStringTag]: 'Tag' }]) {
                        let wo = mk(newCl())
                        await wo[fn](mkRow(r))
                        assert.deepEqual(await wo.select(), [{ id: 'a', v: 2 }])
                        assert.deepEqual(await wo.selectByPk('a'), { id: 'a', v: 2 })
                    }
                    let wo = mk(newCl())
                    let msg = `can not ${fn} by data[0] whose toJSON does not keep the id`
                    if (fn === 'save') {
                        assert.equal((await wo.save(mkRow(mkTag({ id: 'other', v: 2 }))))[0].err, msg)
                    }
                    else {
                        await assert.rejects(wo[fn](mkRow(mkTag({ id: 'other', v: 2 }))), (e) => e.message === msg)
                    }
                    assert.deepEqual(await wo.select(), [])
                }
            })
        }

        it('save of an existing row: a toJSON that does not keep the id leaves the row unchanged', async function() {
            for (let opt of [{}, { merge: false }]) {
                let wo = mk(newCl())
                await wo.insert({ id: 'a', v: 0 })
                let r = await wo.save(mkOwn({ id: 'other' }), opt)
                assert.deepEqual([r[0].ok, r[0].nModified, r[0].err], [0, 0, 'can not save by data[0] whose toJSON does not keep the id'])
                assert.deepEqual(await wo.select(), [{ id: 'a', v: 0 }])
            }
        })

        //列自有toJSON函數且自有constructor欄者, 每次之輸出不同: 比對與寫入為同一次之輸出(R-ROWKEY-01規則4);
        //合併寫入另於寫入前執行一次以判定有無Blob(R-VIEWBYTES-01規則6)
        let mkCount = (outs) => {
            let r = { n: 0 }
            r.row = {
                id: 'a',
                constructor: 'x',
                toJSON: () => {
                    r.n++
                    return outs(r.n)
                },
            }
            return r
        }
        for (let fn of ['insert', 'insertBulk']) {
            it(`${fn}: toJSON of a row runs once`, async function() {
                let wo = mk(newCl())
                let r = mkCount((n) => ({ id: 'a', v: n }))
                await wo[fn](r.row)
                assert.deepEqual([r.n, await wo.select()], [1, [{ id: 'a', v: 1 }]])
            })
        }
        for (let opt of [{}, { merge: false }]) {
            it(`[修前紅] save ${JSON.stringify(opt)}: toJSON runs once to check for a Blob and once for the content that is compared and written`, async function() {
                for (let isExist of [false, true]) {
                    let wo = mk(newCl())
                    if (isExist) {
                        await wo.insert({ id: 'a', v: 0 })
                    }
                    let r = mkCount((n) => ({ id: 'a', v: n }))
                    let res = await wo.save(r.row, opt)
                    assert.deepEqual(res, [{ n: 1, nInserted: isExist ? 0 : 1, nModified: isExist ? 1 : 0, ok: 1 }])
                    assert.deepEqual([r.n, await wo.select()], [2, [{ id: 'a', v: 2 }]])
                }
            })
            it(`[修前紅] save ${JSON.stringify(opt)}: what toJSON returned for the comparison is what counts`, async function() {

                //第2次(比對所用)與現值相同者不寫入; 不同者寫入該次之輸出, 不得為其後另一次者
                for (let [outs, nModified, stored] of [
                    [(n) => ({ id: 'a', v: n === 2 ? 0 : 100 + n }), 0, { id: 'a', v: 0 }],
                    [(n) => ({ id: 'a', v: n === 2 ? 5 : 0 }), 1, { id: 'a', v: 5 }],
                    [(n) => ({ id: n > 2 ? 'other' : 'a', v: n }), 1, { id: 'a', v: 2 }],
                ]) {
                    let wo = mk(newCl())
                    await wo.insert({ id: 'a', v: 0 })
                    let [r] = await wo.save(mkCount(outs).row, opt)
                    assert.deepEqual([r.ok, r.nModified, r.err], [1, nModified, undefined])
                    assert.deepEqual(await wo.select(), [stored])
                }
            })
        }
        it('save: a value of a class with toJSON is compared and written as the same output', async function() {
            class Money {
                toJSON() {
                    Money.n++
                    return { amt: Money.n }
                }
            }
            Money.n = 0
            let wo = mk(newCl())
            await wo.insert({ id: 'a', v: 0 })
            await wo.save({ id: 'a', v: new Money() })
            assert.deepEqual(await wo.select(), [{ id: 'a', v: { amt: Money.n } }])
        })
        it('save: toJSON of a row that has no constructor field of its own, over a stored row that has one', async function() {
            let wo = mk(newCl())
            await wo.insert({ id: 'a', v: 0, constructor: 'k' })
            let r = mkCount((n) => ({ id: 'a', v: n }))
            delete r.row.constructor
            await wo.save(r.row)
            assert.deepEqual([r.n, await wo.select()], [2, [{ id: 'a', v: 2 }]])
        })

        it('a row that another program wrote under another key is not found by the id it holds', async function() {
            let cl = newCl()
            let raw = openRaw(cl)
            await raw.put('a', { id: 'other', v: 1 })
            let wo = mk(cl)
            assert.deepEqual(await wo.select({ id: 'other' }), [])
            assert.deepEqual(await wo.select({ id: 'a' }), [])
            assert.deepEqual(await wo.selectByPk('a'), { id: 'other', v: 1 })
            assert.deepEqual(await wo.select({ v: 1 }), [{ id: 'other', v: 1 }])
        })

        //長64以上之主鍵含U+0001～U+0004者, lmdb-js不跳脫該些字元, 可與較短之主鍵編碼為同一鍵, 走訪時亦還原為錯誤之鍵
        let a62 = 'a'.repeat(62)
        let msgCtl = 'invalid id: string of 64 or more characters contains U+0001 to U+0004 at [data[1].id]'
        it('a long id with a control character is refused before anything is written', async function() {
            let bads = [1, 2, 3, 4].flatMap((n) => {
                let c = String.fromCharCode(n)
                return [`${c}${'k'.repeat(63)}`, `${'k'.repeat(63)}${c}`, `${'k'.repeat(90)}${c}${'k'.repeat(90)}`]
            })
            for (let id of bads) {
                let wo = mk(newCl())
                let evs = listen(wo)
                for (let fn of ['insert', 'insertBulk']) {
                    await assert.rejects(wo[fn]([{ id: 'ok' }, { id }]), (e) => e.message === msgCtl)
                }
                assert.deepEqual(evs.map((v) => v[0]), ['error', 'error'])
                for (let opt of [{}, { merge: false }, { autoInsert: false }]) {
                    let r = await wo.save([{ id: 'ok' }, { id }], opt)
                    assert.deepEqual([r[0].ok, r[1].ok, r[1].err], [1, 0, msgCtl])
                }
                assert.deepEqual(await wo.select(), [{ id: 'ok' }])
            }
        })

        it('[對照] a shorter id with a control character, and a long id with other control characters, are stored as before', async function() {
            let ids = [...[1, 2, 3, 4].map((n) => `${a62}${String.fromCharCode(n)}`), `${'k'.repeat(63)}\u0005`, `\u001f${'k'.repeat(80)}`, 'm'.repeat(64)]
            let wo = mk(newCl())
            assert.deepEqual(await wo.insert(ids.map((id) => ({ id, v: 1 }))), { n: ids.length, nInserted: ids.length, ok: 1 })
            for (let id of ids) {
                assert.deepEqual(await wo.selectByPk(id), { id, v: 1 })
            }
            assert.deepEqual(await wo.delAll({ v: 1 }), { n: ids.length, nDeleted: ids.length, ok: 1 })
        })

        it('selectByPk and del with an id of the same encoded key do not touch the row of the other id', async function() {
            let t = `${a62}\u0001`
            let s = `${a62}\u0004\u0001`
            assert.equal(keyValueToBuffer(t).equals(keyValueToBuffer(s)), true)
            let wo = mk(newCl())
            await wo.insert({ id: t, v: 1 })
            assert.equal(await wo.selectByPk(s), null)
            assert.deepEqual(await wo.del({ id: s }), [{ n: 0, nDeleted: 0, ok: 1 }])
            assert.deepEqual(await wo.selectByPk(t), { id: t, v: 1 })
            assert.deepEqual(await wo.del({ id: t }), [{ n: 1, nDeleted: 1, ok: 1 }])
        })

        it('a row stored under such a long id by an earlier version can still be read and removed', async function() {
            let id = `${a62}\u0004\u0001`
            for (let remove of [(wo) => wo.del({ id }), (wo) => wo.delAll({ id })]) {
                let cl = newCl()
                await openRaw(cl).put(id, { id, v: 1 })
                let wo = mk(cl)
                assert.deepEqual(await wo.selectByPk(id), { id, v: 1 })
                assert.deepEqual(await wo.select({ id }), [{ id, v: 1 }])
                await remove(wo)
                assert.deepEqual(await wo.select(), [])
            }
        })

        //相異之兩主鍵編碼為同一鍵者庫內只有一列: 兩者皆列於條件時只回傳一列, 次數亦為1
        it('two ids of the same encoded key return and delete the one row once', async function() {
            let t = `${'a'.repeat(62)}\u0001`
            let s = `${'a'.repeat(62)}\u0004\u0001`
            assert.equal(keyValueToBuffer(t).equals(keyValueToBuffer(s)), true)
            for (let list of [[t, s], [s, t], [t, 'b', s, t]]) {
                let wo = mk(newCl())
                await wo.insert([{ id: t, v: 1 }, { id: 'b', v: 2 }])
                let exp = (await wo.select()).filter((r) => list.includes(r.id))
                assert.deepEqual(await wo.select({ id: { $in: list } }), exp)
                assert.deepEqual(await wo.delAll({ id: { $in: list } }), { n: exp.length, nDeleted: exp.length, ok: 1 })
            }
        })

        //含U+0001～U+0004且長64以上之主鍵, lmdb-js走訪所得之鍵有誤: 以id刪除者不經走訪故刪得掉
        it('[修前紅] delAll by id deletes a row whose long id contains a control character', async function() {
            let id = `\u0002${'k'.repeat(80)}`
            let cl = newCl()
            await openRaw(cl).put(id, { id }) //本套件自此不再寫入此種主鍵, 以裸lmdb造出舊版所寫之列
            let wo = mk(cl)
            await wo.insert({ id: 'b' })
            assert.deepEqual(await wo.select({ id }), [{ id }])
            assert.deepEqual(await wo.delAll({ id }), { n: 1, nDeleted: 1, ok: 1 })
            assert.deepEqual(await wo.select(), [{ id: 'b' }])
        })

    })

})
