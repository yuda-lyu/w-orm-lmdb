import assert from 'assert/strict'
import { isDeepStrictEqual } from 'util'
import fs from 'fs'
import path from 'path'
import { open } from 'lmdb'
import WOrm from '../src/WOrmLmdb.mjs'
import mergeRow from '../src/mergeRow.mjs'
import viewsToBytes from '../src/viewsToBytes.mjs'


//rulebook R-MERGETYPE-01: save之合併, 只有庫內之值與新值皆為一般物件或皆為陣列時往內合併, 其餘以新值整個取代
//rulebook R-SAVE-01: option.autoInsert僅嚴格等於false者不插入, 其餘一律視同true
//rulebook R-VIEWBYTES-01: 型別陣列與DataView以同一段記憶體之位元組存入, 讀回為Buffer, 同值再存不計為變更
//  每案使用全新資料庫資料夾, 寫入結果一律於關閉後以lmdb直讀資料庫驗證


//save各筆之結果: 新增、更新、內容相同、未命中
let INS = { n: 1, nInserted: 1, nModified: 0, ok: 1 }
let MOD = { n: 1, nInserted: 0, nModified: 1, ok: 1 }
let SAME = { n: 1, nInserted: 0, nModified: 0, ok: 1 }
let NONE = { n: 0, nInserted: 0, nModified: 0, ok: 1 }

//KINDS, 存入值之型別: mk產生該值, obj為輸入時視為一般物件者, always為同值再存仍計為變更者(編碼器改變其型別)
class Point {
    constructor() {
        this.x = 1
    }
}
let KINDS = {
    'an object': { mk: () => ({ p: 1 }), obj: true },
    'another object': { mk: () => ({ q: [1], p: 2 }), obj: true },
    'an empty object': { mk: () => ({}), obj: true },
    'an object without prototype': { mk: () => Object.assign(Object.create(null), { r: 1 }), obj: true },
    'an array': { mk: () => [1, 2] },
    'a longer array': { mk: () => [3, 4, 5] },
    'an empty array': { mk: () => [] },
    'a Date': { mk: () => new Date(1.7e12) },
    'a Buffer': { mk: () => Buffer.from([7, 8, 9]) },
    'a Uint8Array': { mk: () => new Uint8Array([4, 5]) },
    'a Float64Array': { mk: () => new Float64Array([1.5, 2.5]) },
    'a DataView': { mk: () => new DataView(new Uint8Array([1, 2]).buffer) },
    'a Map': { mk: () => new Map([['a', 1]]) },
    'a Set': { mk: () => new Set([1, 2]), always: true },
    'a RegExp': { mk: () => /a/g, always: true },
    'a class instance': { mk: () => new Point(), always: true },
    'a string': { mk: () => 's' },
    'a number': { mk: () => 3 },
    'a boolean': { mk: () => false },
    'null': { mk: () => null },
}


describe('unit-savetype', function() {
    let url = './test/_tmp/savetype'
    let nCase = 0
    let wos = []

    //openRaw, 不經本套件而直接開啟資料庫, 選項同src
    let openRaw = (cl) => {
        return open({ path: path.resolve(`${url}/worm/${cl}`), compression: true, useVersions: true })
    }

    //mk, 每案全新資料庫資料夾; raw為關閉後直讀資料庫所得之全部列(依主鍵排序), 並驗證各列存於其主鍵之下
    let mk = (opt = {}) => {
        nCase++
        let cl = `c${nCase}`
        let wo = WOrm({ url, db: 'worm', cl, ...opt })
        wos.push(wo)
        let evs = []
        wo.on('error', (mode, data, err) => evs.push(['error', mode, data, err]))
        wo.on('change', (mode, data, res) => evs.push(['change', mode, data, res]))
        let raw = async () => {
            await wo.close()
            let db = openRaw(cl)
            let rows = []
            for (let { key, value } of db.getRange()) {
                assert.equal(key, value.id)
                rows.push(value)
            }
            await db.close()
            return rows.sort((a, b) => (a.id < b.id ? -1 : 1))
        }
        return { wo, evs, raw }
    }

    before(function() {
        fs.rmSync(url, { recursive: true, force: true })
        fs.mkdirSync(url, { recursive: true })
    })
    after(async function() {
        for (let wo of wos) {
            await wo.close()
        }
        fs.rmSync(url, { recursive: true, force: true })
    })

    //byId, 直讀資料庫所得之列, 以主鍵為鍵
    let byId = (rows) => Object.fromEntries(rows.map((v) => [v.id, v]))

    //isObj, 讀回之值是否為一般物件
    let isObj = (v) => v !== null && typeof v === 'object' && Object.getPrototypeOf(v) === Object.prototype

    //inward, 往內合併之應然值(各值僅一層): 陣列依索引, 物件依鍵
    let inward = (a, b) => (Array.isArray(a) ? a.map((v, i) => (i < b.length ? b[i] : v)).concat(b.slice(a.length)) : { ...a, ...b })

    //want, 庫內之值cur(讀回者)與新值(型別代號nb, 單獨存入另一列後讀回為alone)之應然值
    let want = (cur, nb, alone) => {
        let b = KINDS[nb].mk()
        if (Array.isArray(cur) && Array.isArray(b)) {
            return inward(cur, alone)
        }
        return isObj(cur) && KINDS[nb].obj ? inward(cur, alone) : alone
    }

    //同一值置於三處: 列之欄、巢狀物件之欄、陣列之元素
    let put3 = (id, mk) => ({ id, c: mk(), n: { c: mk() }, l: [mk()] })

    describe('R-MERGETYPE-01: save merges into a stored value only when both are plain objects or both are arrays', function() {

        for (let na of Object.keys(KINDS)) {
            let nbs = Object.keys(KINDS)

            it(`stored ${na}: every other kind of new value replaces it as if saved into a new row`, async function() {
                let c = mk()
                await c.wo.insert([...nbs.map((nb, i) => put3(`x${i}`, KINDS[na].mk)), ...nbs.map((nb, i) => put3(`y${i}`, KINDS[nb].mk))])
                let before = byId(await c.wo.select())
                let r = await c.wo.save(nbs.map((nb, i) => put3(`x${i}`, KINDS[nb].mk)))
                let after = byId(await c.raw())
                nbs.forEach((nb, i) => {
                    let cur = before[`x${i}`]
                    let alone = before[`y${i}`]
                    let w = { id: `x${i}`, c: want(cur.c, nb, alone.c), n: { c: want(cur.n.c, nb, alone.n.c) }, l: [want(cur.l[0], nb, alone.l[0])] }
                    assert.deepEqual(after[`x${i}`], w, `${na} -> ${nb}`)
                    let changed = !isDeepStrictEqual(w, cur)
                    if (changed || !KINDS[nb].always) {
                        assert.deepEqual(r[i], changed ? MOD : SAME, `${na} -> ${nb}: result`)
                    }
                })
            })

            it(`stored ${na}: two rows with one key in one call give the same as two calls`, async function() {
                let c = mk()
                for (let nb of nbs) {
                    let id = `s-${nb}`
                    let r1 = [...await c.wo.save(put3(id, KINDS[na].mk)), ...await c.wo.save(put3(id, KINDS[nb].mk)), ...await c.wo.save({ id, c: { z: 1 }, l: [[9]] })]
                    let r2 = await c.wo.save([put3(`t-${nb}`, KINDS[na].mk), put3(`t-${nb}`, KINDS[nb].mk), { id: `t-${nb}`, c: { z: 1 }, l: [[9]] }])
                    assert.deepEqual(r2, r1, `${na} -> ${nb}: result`)
                    //已有該列者, 同批各筆皆為更新
                    await c.wo.insert({ id: `u-${nb}` })
                    let r3 = await c.wo.save([put3(`u-${nb}`, KINDS[na].mk), put3(`u-${nb}`, KINDS[nb].mk), { id: `u-${nb}`, c: { z: 1 }, l: [[9]] }])
                    assert.deepEqual(r3, [MOD, ...r1.slice(1)], `${na} -> ${nb}: result, existing row`)
                }
                let rows = byId(await c.raw())
                for (let nb of nbs) {
                    assert.deepEqual({ ...rows[`t-${nb}`], id: '' }, { ...rows[`s-${nb}`], id: '' }, `${na} -> ${nb}`)
                    assert.deepEqual({ ...rows[`u-${nb}`], id: '' }, { ...rows[`s-${nb}`], id: '' }, `${na} -> ${nb}: existing row`)
                }
            })
        }

        it('the given rows are not changed', async function() {
            let c = mk()
            let mkRow = () => ({ id: 'a', o: { p: 1, l: [1, 2] }, l: [{ k: 1 }], b: Buffer.from([1, 2]) })
            let v1 = mkRow()
            let v2 = { id: 'a', o: { q: 2, l: [3] }, l: [{ m: 1 }], b: [5] }
            let s2 = JSON.stringify(v2)
            await c.wo.save([v1, v2])
            assert.deepEqual(v1, mkRow())
            assert.equal(JSON.stringify(v2), s2)
            assert.deepEqual(await c.raw(), [{ id: 'a', o: { p: 1, l: [3, 2], q: 2 }, l: [{ k: 1, m: 1 }], b: [5] }])
        })

    })

    describe('option.autoInsert of save', function() {

        for (let [nm, v] of [['undefined', undefined], ['null', null], ['0', 0], ['NaN', NaN], ['an empty string', ''], ['\'false\'', 'false'], ['new Boolean(false)', Object(false)], ['{}', {}], ['[]', []], ['true', true]]) {
            it(`${nm}: the default true, a row that does not exist is inserted`, async function() {
                let c = mk()
                assert.deepEqual(await c.wo.save({ id: 'a', x: 1 }, { autoInsert: v }), [INS])
                assert.deepEqual(await c.raw(), [{ id: 'a', x: 1 }])
            })
        }

        it('false: a row that does not exist is not inserted, an existing row is updated', async function() {
            let c = mk()
            await c.wo.insert({ id: 'b', x: 1 })
            assert.deepEqual(await c.wo.save([{ id: 'a', x: 1 }, { id: 'b', x: 2 }], { autoInsert: false }), [NONE, MOD])
            assert.deepEqual(await c.raw(), [{ id: 'b', x: 2 }])
        })

    })

    describe('mergeRow', function() {

        it('merges plain objects by key and arrays by index at any depth, everything else is replaced', function() {
            let d = new Date(0)
            assert.deepEqual(mergeRow({ a: { b: [1, { c: 1 }, 3] }, k: 1 }, { a: { b: [undefined, { d: 2 }] }, k: undefined }), { a: { b: [1, { c: 1, d: 2 }, 3] }, k: 1 })
            assert.deepEqual(mergeRow({ a: [1, 2] }, { a: { p: 1 } }), { a: { p: 1 } })
            assert.deepEqual(mergeRow({ a: { p: 1 } }, { a: [1] }), { a: [1] })
            assert.deepEqual(mergeRow({ a: { 0: 'x', 1: 'y', length: 2 } }, { a: [1] }), { a: [1] })
            assert.deepEqual(mergeRow({ a: d }, { a: {} }), { a: {} })
            assert.deepEqual(mergeRow({ a: new Map([['x', 1]]) }, { a: new Map([['y', 2]]) }), { a: new Map([['y', 2]]) })
            assert.deepEqual(mergeRow({ a: [1, 2, 3] }, { a: new Uint8Array([7]) }), { a: new Uint8Array([7]) })
            assert.deepEqual(mergeRow({ a: { p: 1 } }, { a: null }), { a: null })
            assert.deepEqual(mergeRow({}, { a: undefined }), { a: undefined })
            assert.deepEqual(mergeRow({ a: { p: 1 } }, { a: Object.assign(Object.create(null), { q: 2 }) }), { a: { p: 1, q: 2 } })
        })

        it('changes neither argument, also when one object is used in several places', function() {
            let s = { p: { q: 1 } }
            let vv = { a: s, b: s, l: [s] }
            let vIn = { a: { p: { r: 2 } }, l: [{ p: { t: 3 } }], n: { u: 1 } }
            let r = mergeRow(vv, vIn)
            assert.deepEqual(r, { a: { p: { q: 1, r: 2 } }, b: { p: { q: 1 } }, l: [{ p: { q: 1, t: 3 } }], n: { u: 1 } })
            assert.deepEqual(vv, { a: { p: { q: 1 } }, b: { p: { q: 1 } }, l: [{ p: { q: 1 } }] })
            assert.deepEqual(vIn, { a: { p: { r: 2 } }, l: [{ p: { t: 3 } }], n: { u: 1 } })
        })

    })

    describe('R-VIEWBYTES-01: a typed array or a DataView is stored as its bytes and read back as a Buffer', function() {

        let bytes = (v) => (v instanceof ArrayBuffer ? Buffer.from(v) : Buffer.from(v.buffer, v.byteOffset, v.byteLength))
        let shared = () => {
            let b = new SharedArrayBuffer(8)
            new Uint8Array(b).set([1, 2, 3, 4, 5, 6, 7, 250])
            return b
        }
        let part = () => new Uint8Array([9, 9, 9, 9, 1, 2, 3, 4, 5, 6, 7, 8, 9, 9, 9, 9]).buffer

        //VIEWS, [名稱, 產生器]
        let VIEWS = [
            ['Int8Array', () => new Int8Array([-1, 2])],
            ['Uint8Array', () => new Uint8Array([7, 8, 250])],
            ['Uint8ClampedArray', () => new Uint8ClampedArray([7, 8, 250])],
            ['Int16Array', () => new Int16Array([-300, 513])],
            ['Uint16Array', () => new Uint16Array([513, 65535])],
            ['Int32Array', () => new Int32Array([-70000, 5])],
            ['Uint32Array', () => new Uint32Array([70000, 5])],
            ['Float32Array', () => new Float32Array([1.5, 2.5])],
            ['Float64Array', () => new Float64Array([1.5, -2.25])],
            ['BigInt64Array', () => new BigInt64Array([-5n, 2n ** 40n])],
            ['BigUint64Array', () => new BigUint64Array([5n, 2n ** 63n])],
            ['DataView', () => new DataView(new Float64Array([1.5, -2.25]).buffer)],
            ['Buffer', () => Buffer.from([7, 8, 250])],
            ['ArrayBuffer', () => new Float64Array([1.5, -2.25]).buffer],
            ['an empty Float64Array', () => new Float64Array(0)],
            ['a Float64Array of 300 elements', () => Float64Array.from({ length: 300 }, (v, i) => i / 3)],
            ['an Int16Array on a part of its memory', () => new Int16Array(part(), 4, 4)],
            ['a DataView on a part of its memory', () => new DataView(part(), 4, 8)],
            ['a Uint16Array on shared memory', () => new Uint16Array(shared(), 2, 2)],
        ]

        //PLACES, 值所在之處: [名稱, 產生欄值, 自讀回之欄值取出]
        class Pt {
            constructor(v) {
                this.v = v
            }
        }
        class Js {
            constructor(v) {
                this.v = v
            }

            toJSON() {
                return { j: [this.v] }
            }
        }
        class Me extends Pt {
            toJSON() {
                return this
            }
        }
        class Arr extends Array {}
        let PLACES = [
            ['a field', (v) => v, (f) => f, true],
            ['a nested object', (v) => ({ a: { b: v } }), (f) => f.a.b, true],
            ['an array', (v) => [1, v], (f) => f[1], true],
            ['an array of a subclass', (v) => Arr.of(1, v), (f) => f[1], true],
            ['a value of a Map', (v) => new Map([['k', { b: v }]]), (f) => f.get('k').b, true],
            ['a key of a Map', (v) => new Map([[v, 1]]), (f) => [...f.keys()][0], false],
            ['a Set', (v) => new Set([v]), (f) => f[0], false],
            ['a class instance', (v) => new Pt(v), (f) => f.v, false],
            ['the result of toJSON', (v) => new Js(v), (f) => f.j[0], true],
            ['an object whose toJSON returns itself', (v) => new Me(v), (f) => f.v, false],
            ['the cause of an Error', (v) => new Error('e', { cause: v }), (f) => f[2], false],
        ]

        //WRITES, 寫入路徑: [名稱, 寫入]
        let WRITES = [
            ['insert', (wo, f) => wo.insert({ id: 'a', f })],
            ['insertBulk', (wo, f) => wo.insertBulk([{ id: 'a', f }, { id: 'b', f }])],
            ['save of a new row', (wo, f) => wo.save({ id: 'a', f })],
            ['save of an existing row', async (wo, f) => {
                await wo.insert({ id: 'a', g: 1 })
                return wo.save({ id: 'a', f })
            }],
            ['save with merge false', async (wo, f) => {
                await wo.insert({ id: 'a', g: 1 })
                return wo.save({ id: 'a', f }, { merge: false })
            }],
        ]

        for (let [np, wrap, take, same] of PLACES) {
            for (let [nw, write] of WRITES) {

                it(`${nw}, in ${np}: every kind keeps its bytes${same ? ', saving it again is no change' : ''}`, async function() {
                    for (let [nv, mkv] of VIEWS) {
                        let c = mk()
                        let given = mkv()
                        await write(c.wo, wrap(given))
                        assert.deepEqual(given, mkv(), `${nv}: the given value is not changed`)
                        let got = take((await c.wo.selectByPk('a')).f)
                        assert.ok(Buffer.isBuffer(got), `${nv}: ${got?.constructor?.name}`)
                        assert.deepEqual(got, bytes(mkv()), nv)
                        if (same) {
                            for (let option of [{}, { merge: false }]) {
                                let g = nw === 'save of an existing row' ? { g: 1 } : {}
                                assert.deepEqual(await c.wo.save({ id: 'a', ...g, f: wrap(mkv()) }, option), [SAME], `${nv}: ${JSON.stringify(option)}`)
                            }
                            assert.deepEqual(await c.wo.save({ id: 'a', f: wrap(got) }), [SAME], `${nv}: what was read back`)
                        }
                        let rows = await c.raw()
                        assert.deepEqual(take(rows[0].f), bytes(mkv()), `${nv}: stored`)
                    }
                })
            }
        }

        it('changing the given value after the call does not change what is stored', async function() {
            for (let [nw, write] of WRITES) {
                if (nw.startsWith('save of an existing') || nw.startsWith('save with merge')) {
                    continue //先await另一次寫入者, 呼叫時點不在本案控制之內
                }
                for (let [nv, mkv] of VIEWS) {
                    let c = mk()
                    let given = mkv()
                    let pm = write(c.wo, { a: [given] })
                    let mem = (given instanceof ArrayBuffer ? new Uint8Array(given) : new Uint8Array(given.buffer, given.byteOffset, given.byteLength))
                    mem.fill(0)
                    await pm
                    assert.deepEqual((await c.raw())[0].f.a[0], bytes(mkv()), `${nw} ${nv}`)
                }
            }
        })

        it('another content is a change', async function() {
            let c = mk()
            await c.wo.insert({ id: 'a', f: new Float64Array([1, 2]) })
            assert.deepEqual(await c.wo.save({ id: 'a', f: new Float64Array([1, 3]) }), [MOD])
            assert.deepEqual(await c.wo.save({ id: 'a', f: new Float64Array([1]) }), [MOD])
            assert.deepEqual((await c.raw())[0].f, bytes(new Float64Array([1])))
        })

        it('the change event carries the value as given', async function() {
            let c = mk()
            await c.wo.insert({ id: 'a', f: new Float64Array([1, 2]) })
            await c.wo.save({ id: 'a', f: new Float64Array([1, 3]) })
            assert.deepEqual(c.evs.map((v) => v[2][0].f), [new Float64Array([1, 2]), new Float64Array([1, 3])])
        })

        it('a row whose class has toJSON: stored under its own key', async function() {
            let c = mk()
            class Row {
                constructor() {
                    this.id = 'a'
                    this.x = 1
                }

                toJSON() {
                    return { x: new Float64Array([1.5]) }
                }
            }
            assert.deepEqual(await c.wo.insert(new Row()), { n: 1, nInserted: 1, ok: 1 })
            assert.deepEqual(await c.wo.insertBulk(Object.assign(new Row(), { id: 'b' })), { n: 1, nInserted: 1, ok: 1 })
            await c.wo.close()
            let db = openRaw(`c${nCase}`)
            assert.deepEqual([...db.getRange()].map(({ key, value }) => [key, value]), [['a', { x: bytes(new Float64Array([1.5])) }], ['b', { x: bytes(new Float64Array([1.5])) }]])
            await db.close()
        })

        it('viewsToBytes: a field named __proto__, or named as an accessor of the prototype, stays an own field', function() {
            let f = new Uint16Array([513])
            let v = JSON.parse('{"__proto__":{"p":1}}')
            v.f = f
            let r = viewsToBytes(v)
            assert.deepEqual(Object.entries(r), [['__proto__', { p: 1 }], ['f', bytes(f)]])
            assert.equal(Object.getPrototypeOf(r), Object.prototype)
            class G {
                get g() {
                    return 1
                }
            }
            let w = Object.defineProperty(new G(), 'g', { value: f, enumerable: true })
            let q = viewsToBytes(w)
            assert.deepEqual(Object.entries(q), [['g', bytes(f)]])
            assert.equal(Object.getPrototypeOf(q), G.prototype)
        })

        it('viewsToBytes: what holds no such value is returned as it is, the argument is not changed, a cycle stays a cycle', function() {
            let v = { a: [1, { b: new Date(0) }], m: new Map([['x', new Set([1])]]), n: null, u: undefined, b: Buffer.from([1]), r: /a/, e: new Error('e') }
            assert.equal(viewsToBytes(v), v)
            let f = new Uint16Array([513])
            let s = { f }
            let w = { a: s, b: s, k: 1 }
            let r = viewsToBytes(w)
            assert.deepEqual(r, { a: { f: bytes(f) }, b: { f: bytes(f) }, k: 1 })
            assert.equal(r.a, r.b)
            assert.equal(w.a.f, f)
            let y = { k: 1 }
            y.self = y
            assert.equal(viewsToBytes(y), y)
            for (let x of [1, 'a', null, undefined, true, 5n]) {
                assert.equal(viewsToBytes(x), x)
            }
        })

    })

})
