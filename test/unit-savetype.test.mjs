import assert from 'assert/strict'
import { isDeepStrictEqual } from 'util'
import fs from 'fs'
import path from 'path'
import { open } from 'lmdb'
import WOrm from '../src/WOrmLmdb.mjs'
import viewsToBytes from '../src/viewsToBytes.mjs'


//rulebook R-MERGETYPE-01: save更新既有之列, 有給之欄以新值整個取代而不往內合併, 未給之欄保留庫內之值
//rulebook R-SAMESTORED-01: 取代後之列以存入後讀回之內容與庫內比對, 相同者不寫入
//rulebook R-SAVE-01: option.autoInsert僅嚴格等於false者不插入, 其餘一律視同true
//rulebook R-VIEWBYTES-01: 型別陣列、DataView、ArrayBuffer與SharedArrayBuffer以同一段記憶體之位元組存入, 讀回為Buffer, 同值再存不計為變更;
//  含Blob(含File)者整批拒絕而不寫入任何一筆
//  每案使用全新資料庫資料夾, 寫入結果一律於關閉後以lmdb直讀資料庫驗證


//save各筆之結果: 新增、更新、內容相同、未命中
let INS = { n: 1, nInserted: 1, nModified: 0, ok: 1 }
let MOD = { n: 1, nInserted: 0, nModified: 1, ok: 1 }
let SAME = { n: 1, nInserted: 0, nModified: 0, ok: 1 }
let NONE = { n: 0, nInserted: 0, nModified: 0, ok: 1 }

//KINDS, 存入值之型別: mk產生該值
//  陣列與物件各含彼此前段相同或鍵互為子集者, 往內合併與整個取代之結果因此不同
class Point {
    constructor() {
        this.x = 1
    }
}
let KINDS = {
    'an object': { mk: () => ({ p: 1 }) },
    'an object with more keys': { mk: () => ({ p: 1, q: [1], r: 2 }) },
    'an empty object': { mk: () => ({}) },
    'an object without prototype': { mk: () => Object.assign(Object.create(null), { r: 1 }) },
    'a nested object': { mk: () => ({ p: { a: 1, b: { c: 1, d: [1, 2] } } }) },
    'a nested object with fewer keys': { mk: () => ({ p: { b: { d: [1] } } }) },
    'an array': { mk: () => [1, 2] },
    'a longer array': { mk: () => [1, 2, 5] },
    'an empty array': { mk: () => [] },
    'an array of objects': { mk: () => [{ a: 1, b: 2 }, { a: 3 }] },
    'an array of objects with fewer keys': { mk: () => [{ a: 1 }] },
    'a Date': { mk: () => new Date(1.7e12) },
    'a Buffer': { mk: () => Buffer.from([7, 8, 9]) },
    'a Uint8Array': { mk: () => new Uint8Array([4, 5]) },
    'a Float64Array': { mk: () => new Float64Array([1.5, 2.5]) },
    'a DataView': { mk: () => new DataView(new Uint8Array([1, 2]).buffer) },
    'a Map': { mk: () => new Map([['a', 1]]) },
    'a Set': { mk: () => new Set([1, 2]) },
    'a RegExp': { mk: () => /a/g },
    'a class instance': { mk: () => new Point() },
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

    //同一值置於三處: 列之欄、巢狀物件之欄(另有一個同層之鍵)、陣列之元素
    let put3 = (id, mk) => ({ id, c: mk(), n: { c: mk() }, l: [mk()] })

    describe('R-MERGETYPE-01: save replaces a given field as a whole and keeps the fields that are not given', function() {

        for (let na of Object.keys(KINDS)) {
            let nbs = Object.keys(KINDS)

            //應然值為新值單獨存入另一列後讀回者, 不取自被測之更新
            it(`stored ${na}: every kind of new value gives what it gives when saved into a new row`, async function() {
                let c = mk()
                await c.wo.insert([...nbs.map((nb, i) => ({ ...put3(`x${i}`, KINDS[na].mk), k: i })), ...nbs.map((nb, i) => put3(`y${i}`, KINDS[nb].mk))])
                let before = byId(await c.wo.select())
                let r = await c.wo.save(nbs.map((nb, i) => put3(`x${i}`, KINDS[nb].mk)))
                let after = byId(await c.raw())
                nbs.forEach((nb, i) => {
                    let w = { ...before[`y${i}`], id: `x${i}`, k: i }
                    assert.deepEqual(after[`x${i}`], w, `${na} -> ${nb}`)
                    assert.deepEqual(r[i], isDeepStrictEqual(w, before[`x${i}`]) ? SAME : MOD, `${na} -> ${nb}: result`)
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
                    await c.wo.insert({ ...put3(`y-${nb}`, KINDS[nb].mk), c: { z: 1 }, l: [[9]] })
                }
                let rows = byId(await c.raw())
                for (let nb of nbs) {
                    for (let p of ['s', 't', 'u']) {
                        assert.deepEqual({ ...rows[`${p}-${nb}`], id: '' }, { ...rows[`y-${nb}`], id: '' }, `${na} -> ${nb}: ${p}`)
                    }
                }
            })
        }

        //R-SAMESTORED-01: 每種值與其同值再存為不變更, 與其只差一處者為變更; 兩者皆以庫內實際內容核對, 預設與merge:false同
        let mkCyc = (f) => {
            f.self = f
            return f
        }
        let PAIRS = [
            ['the two sides of a Map entry', () => new Map([['a', 'b']]), () => new Map([['b', 'a']])],
            ['the order of an array in a Map', () => new Map([['k', [1, 2]]]), () => new Map([['k', [2, 1]]])],
            ['the order of an array in an object in a Map', () => ({ m: new Map([['k', { l: [1, 2] }]]) }), () => ({ m: new Map([['k', { l: [2, 1] }]]) })],
            ['a key of a Map that is an array', () => new Map([[[1, 2], 0]]), () => new Map([[[2, 1], 0]])],
            ['the order of a Set', () => new Set([1, 2]), () => new Set([2, 1])],
            ['a Set in an array', () => [new Set(['x'])], () => [new Set(['y'])]],
            ['the flags of a RegExp', () => /a/g, () => /a/i],
            ['the message of an Error', () => new RangeError('x'), () => new RangeError('y')],
            ['a field of a class instance', () => new Point(), () => Object.assign(new Point(), { x: 2 })],
            ['an object with a key __wrapped__', () => ({ __wrapped__: 1, __actions__: [] }), () => ({ __wrapped__: 2, __actions__: [] })],
            ['a minus zero', () => [-0], () => [1]],
            ['a hole of an array', () => [, 1], () => [0, 1]], // eslint-disable-line no-sparse-arrays
            ['a field whose value is a function', () => ({ a: 1, f: () => 1 }), () => ({ a: 2, f: () => 1 })],
            ['a BigInt', () => 5n, () => 2n ** 60n],
            ['an invalid Date', () => new Date(NaN), () => new Date(0)],
            ['NaN', () => NaN, () => Infinity],
        ]
        for (let [np, mk1, mk2] of PAIRS) {
            it(`${np}: the same value again is no change, a value that differs only there is`, async function() {
                for (let option of [{}, { merge: false }]) {
                    let c = mk()
                    await c.wo.insert([{ id: 'a', f: mk1(), k: 1 }, { id: 'b', f: mk2(), k: 1 }])
                    let r = []
                    for (let v of [mk1(), mk2(), mk2(), mk1()]) {
                        r.push(...await c.wo.save({ id: 'a', f: v, k: 1 }, option))
                    }
                    assert.deepEqual(r, [SAME, MOD, SAME, MOD], JSON.stringify(option))
                    let want = byId(await c.wo.select()).b.f
                    await c.wo.save({ id: 'a', f: mk2(), k: 1 }, option)
                    let rows = byId(await c.raw())
                    assert.deepEqual(rows.a.f, want)
                    assert.deepEqual(rows.b.f, want)
                }
            })
        }

        it('only the order of the keys differs: no change, the stored order stays', async function() {
            let c = mk()
            await c.wo.insert({ id: 'a', o: { p: 1, q: { r: 1, s: 2 } } })
            assert.deepEqual(await c.wo.save({ o: { q: { s: 2, r: 1 }, p: 1 }, id: 'a' }), [SAME])
            assert.equal(JSON.stringify((await c.raw())[0]), '{"id":"a","o":{"p":1,"q":{"r":1,"s":2}}}')
        })

        it('a given value that can not be encoded fails alone and the stored row stays', async function() {
            let c = mk()
            await c.wo.insert([{ id: 'a', f: 1 }, { id: 'b', f: 1 }, { id: 'c', f: 1 }])
            let r = await c.wo.save([{ id: 'a', f: mkCyc({}) }, { id: 'b', f: Symbol('s') }, { id: 'c', f: 2 }])
            assert.deepEqual(r.map((v) => v.ok), [0, 0, 1])
            assert.deepEqual(await c.raw(), [{ id: 'a', f: 1 }, { id: 'b', f: 1 }, { id: 'c', f: 2 }])
        })

        it('a shorter array, an empty array and an object with fewer keys are a change, saving them again is not', async function() {
            let c = mk()
            await c.wo.insert({ id: 'a', tags: ['a', 'b', 'c'], conf: { theme: 'dark', size: 12 }, k: 1 })
            for (let [tags, conf, v] of [
                [['a'], { theme: 'dark', size: 12 }, { tags: ['a'] }],
                [[], { theme: 'dark', size: 12 }, { tags: [] }],
                [[], { size: 12 }, { conf: { size: 12 } }],
                [[], { size: 14 }, { conf: { size: 14 } }],
                [[], {}, { conf: {} }],
            ]) {
                assert.deepEqual(await c.wo.save({ id: 'a', ...v }), [MOD], JSON.stringify(v))
                assert.deepEqual(await c.wo.save({ id: 'a', ...v }), [SAME], `${JSON.stringify(v)}: again`)
                assert.deepEqual(await c.wo.selectByPk('a'), { id: 'a', tags, conf, k: 1 })
            }
            assert.deepEqual(await c.raw(), [{ id: 'a', tags: [], conf: {}, k: 1 }])
        })

        it('to change one key of an object field: read the row and give the whole field', async function() {
            let c = mk()
            await c.wo.insert({ id: 'a', conf: { theme: 'dark', size: 12 }, k: 1 })
            let u = (await c.wo.select({ id: 'a' }))[0]
            assert.deepEqual(await c.wo.save({ id: 'a', conf: { ...u.conf, size: 14 } }), [MOD])
            assert.deepEqual(await c.raw(), [{ id: 'a', conf: { theme: 'dark', size: 14 }, k: 1 }])
        })

        it('undefined inside a given value: the same as inserting the value, the stored nested key is not kept', async function() {
            let c = mk()
            let vs = [{ x: undefined }, { x: undefined, y: { p: undefined, q: 2 } }, [undefined], [undefined, { x: undefined }, undefined], [, 1]] // eslint-disable-line no-sparse-arrays
            let old = { x: 5, y: { p: 1, r: 1 }, 0: 'z' }
            await c.wo.insert([...vs.map((v, i) => ({ id: `y${i}`, f: v })), ...vs.flatMap((v, i) => [{ id: `o${i}`, f: old }, { id: `l${i}`, f: [7, { x: 5 }, 8] }])])
            for (let i = 0; i < vs.length; i++) {
                for (let p of ['o', 'l', 'n']) {
                    assert.deepEqual(await c.wo.save({ id: `${p}${i}`, f: vs[i] }), [p === 'n' ? INS : MOD], `${p}${i}`)
                    assert.deepEqual(await c.wo.save({ id: `${p}${i}`, f: vs[i] }), [SAME], `${p}${i}: again`)
                }
            }
            let rows = byId(await c.raw())
            for (let i = 0; i < vs.length; i++) {
                for (let p of ['o', 'l', 'n']) {
                    assert.deepEqual(rows[`${p}${i}`], { ...rows[`y${i}`], id: `${p}${i}` })
                }
            }
            assert.deepEqual([rows.o0.f, rows.o1.f, rows.l2.f, rows.l3.f, rows.l4.f], [{}, { y: { q: 2 } }, [null], [null, {}, null], [null, 1]])
        })

        it('rows with one key in one call: applied in order, a field that a later row does not give stays', async function() {
            for (let first of [false, true]) {
                let c = mk()
                if (first) {
                    await c.wo.insert({ id: 'a', old: { x: 1 }, o: { z: 1 } })
                }
                let rs = await c.wo.save([{ id: 'a', o: { x: 1 }, l: [1, 2, 3], k: 1 }, { id: 'a', o: { y: 2 }, k: undefined }, { id: 'a', l: [1] }, { id: 'a', l: [1], o: { y: 2 } }])
                assert.deepEqual(rs, [first ? MOD : INS, MOD, MOD, SAME])
                assert.deepEqual(await c.raw(), [{ id: 'a', ...(first ? { old: { x: 1 } } : {}), o: { y: 2 }, l: [1], k: 1 }])
            }
        })

        it('fields on the prototype of a given row are not given: they are neither stored nor a change', async function() {
            let c = mk()
            await c.wo.insert({ id: 'a', x: 1, y: 1 })
            let make = (own) => Object.assign(Object.create({ y: 2, z: { p: 1 }, toJSON: () => ({ id: 'q' }) }), { id: 'a' }, own)
            assert.deepEqual(await c.wo.save(make({ x: 1 })), [SAME])
            assert.deepEqual(await c.wo.save(make({ x: 2 })), [MOD])
            assert.deepEqual(await c.raw(), [{ id: 'a', x: 2, y: 1 }])
        })

        //自有鍵名同Object.prototype成員者: 結果同insert同一列後讀回者, 原型不被改寫
        for (let key of ['__proto__', 'constructor', 'prototype', 'toString', 'hasOwnProperty']) {
            it(`an own key named ${key}: the same as inserting the row, no prototype is changed`, async function() {
                let c = mk()
                let own = (o, v) => Object.defineProperty(o, key, { value: v, enumerable: true, configurable: true, writable: true })
                let vs = [1, null, 's', { polluted: 1 }, [1, 2], {}, []]
                let mkRow = (id, v) => own({ id, n: own({}, v), l: [own({}, v)] }, v)
                await c.wo.insert([...vs.map((v, i) => mkRow(`y${i}`, v)), ...vs.map((v, i) => ({ id: `x${i}`, n: { a: 1 }, l: [{ a: 1 }] })), ...vs.map((v, i) => mkRow(`z${i}`, { polluted: 2, q: 1 }))])
                for (let i = 0; i < vs.length; i++) {
                    assert.deepEqual(await c.wo.save([mkRow(`x${i}`, vs[i]), mkRow(`z${i}`, vs[i])]), [MOD, MOD], `${i}`)
                }
                assert.equal({}.polluted, undefined)
                assert.equal(Object.polluted, undefined)
                let rows = byId(await c.raw())
                vs.forEach((v, i) => {
                    assert.deepEqual({ ...rows[`x${i}`], id: '' }, { ...rows[`y${i}`], id: '' }, `new key, ${JSON.stringify(v)}`)
                    assert.deepEqual({ ...rows[`z${i}`], id: '' }, { ...rows[`y${i}`], id: '' }, `stored key, ${JSON.stringify(v)}`)
                    assert.equal(Object.getPrototypeOf(rows[`x${i}`]), Object.prototype)
                })
            })
        }

        it('the given rows are not changed', async function() {
            let c = mk()
            let mkRow = () => ({ id: 'a', o: { p: 1, l: [1, 2] }, l: [{ k: 1 }], b: Buffer.from([1, 2]) })
            let v1 = mkRow()
            let v2 = { id: 'a', o: { q: 2, l: [3] }, l: [{ m: 1 }], b: [5], u: undefined }
            let s2 = JSON.stringify(v2)
            await c.wo.save([v1, v2])
            assert.deepEqual(v1, mkRow())
            assert.equal(JSON.stringify(v2), s2)
            assert.deepEqual(Object.keys(v2), ['id', 'o', 'l', 'b', 'u'])
            assert.deepEqual(await c.raw(), [{ id: 'a', o: { q: 2, l: [3] }, l: [{ m: 1 }], b: [5] }])
        })

        for (let useCache of [false, true]) {
            it(`useCache ${useCache}: changing the given objects, the objects of an event or what was read does not change what is stored`, async function() {
                let c = mk({ useCache })
                await c.wo.insert([{ id: 'a', o: { p: 1 }, l: [1] }, { id: 'b', o: { p: 1 }, l: [1] }])
                let spoil = (row) => {
                    row.o.list.push(9)
                    row.o.bad = 1
                    row.l.length = 0
                }
                let o = { p: 2, list: [1] }
                let l = [{ q: 1 }]
                let rows = [{ id: 'a', o, l }, { id: 'b', o, l }]
                let want = JSON.parse(JSON.stringify(rows))
                c.wo.on('change', (mode, data) => [...data, rows[0]].forEach(spoil)) //事件於寫入之後發出
                assert.deepEqual(await c.wo.save(rows), [MOD, MOD])
                assert.equal(o.bad, 1)
                let sort = (vs) => vs.sort((x, y) => (x.id < y.id ? -1 : 1))
                assert.deepEqual(sort(await c.wo.select()), want)
                spoil(rows[1])
                let got = await c.wo.select()
                assert.deepEqual(sort(got), want)
                got.forEach(spoil)
                assert.deepEqual(sort(await c.wo.select()), want)
                assert.deepEqual(await c.wo.save(want), [SAME, SAME])
                assert.deepEqual(await c.raw(), want)
            })
        }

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

    describe('R-VIEWBYTES-01: a typed array or a DataView is stored as its bytes and read back as a Buffer', function() {

        let isMem = (v) => v instanceof ArrayBuffer || v instanceof SharedArrayBuffer
        let bytes = (v) => (isMem(v) ? Buffer.from(v) : Buffer.from(v.buffer, v.byteOffset, v.byteLength))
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
            ['SharedArrayBuffer', () => shared()],
            ['an empty SharedArrayBuffer', () => new SharedArrayBuffer(0)],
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
            ['a field', (v) => v, (f) => f],
            ['a nested object', (v) => ({ a: { b: v } }), (f) => f.a.b],
            ['an array', (v) => [1, v], (f) => f[1]],
            ['an array of a subclass', (v) => Arr.of(1, v), (f) => f[1]],
            ['a value of a Map', (v) => new Map([['k', { b: v }]]), (f) => f.get('k').b],
            ['a key of a Map', (v) => new Map([[v, 1]]), (f) => [...f.keys()][0]],
            ['a Set', (v) => new Set([v]), (f) => f[0]],
            ['a class instance', (v) => new Pt(v), (f) => f.v],
            ['the result of toJSON', (v) => new Js(v), (f) => f.j[0]],
            ['an object whose toJSON returns itself', (v) => new Me(v), (f) => f.v],
            ['the cause of an Error', (v) => new Error('e', { cause: v }), (f) => f[2]],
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

        for (let [np, wrap, take] of PLACES) {
            for (let [nw, write] of WRITES) {

                it(`${nw}, in ${np}: every kind keeps its bytes, saving it again is no change`, async function() {
                    for (let [nv, mkv] of VIEWS) {
                        let c = mk()
                        let given = mkv()
                        await write(c.wo, wrap(given))
                        assert.deepEqual(given, mkv(), `${nv}: the given value is not changed`)
                        let got = take((await c.wo.selectByPk('a')).f)
                        assert.ok(Buffer.isBuffer(got), `${nv}: ${got?.constructor?.name}`)
                        assert.deepEqual(got, bytes(mkv()), nv)
                        for (let option of [{}, { merge: false }]) {
                            let g = nw === 'save of an existing row' ? { g: 1 } : {}
                            assert.deepEqual(await c.wo.save({ id: 'a', ...g, f: wrap(mkv()) }, option), [SAME], `${nv}: ${JSON.stringify(option)}`)
                        }
                        assert.deepEqual(await c.wo.save({ id: 'a', f: wrap(got) }), [SAME], `${nv}: what was read back`)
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
                    let mem = (isMem(given) ? new Uint8Array(given) : new Uint8Array(given.buffer, given.byteOffset, given.byteLength))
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

        it('a row whose class has toJSON: what it returns is stored, with bytes converted', async function() {
            let c = mk()
            class Row {
                constructor() {
                    this.id = 'a'
                    this.x = 1
                }

                toJSON() {
                    return { id: this.id, x: new Float64Array([1.5]) }
                }
            }
            assert.deepEqual(await c.wo.insert(new Row()), { n: 1, nInserted: 1, ok: 1 })
            assert.deepEqual(await c.wo.insertBulk(Object.assign(new Row(), { id: 'b' })), { n: 1, nInserted: 1, ok: 1 })
            await c.wo.close()
            let db = openRaw(`c${nCase}`)
            let x = bytes(new Float64Array([1.5]))
            assert.deepEqual([...db.getRange()].map(({ key, value }) => [key, value]), [['a', { id: 'a', x }], ['b', { id: 'b', x }]])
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

        //BLOBS, [名稱, 產生器]; Lazy為自帶toJSON者, 不在其列(以toJSON之結果存入)
        let BLOBS = [
            ['Blob', () => new Blob(['BLOB-TEXT'])],
            ['an empty Blob', () => new Blob([])],
            ['File', () => new File(['BLOB-TEXT'], 'BLOB-NAME.txt')],
        ]
        class Lazy extends Blob {
            toJSON() {
                return { size: this.size }
            }
        }

        //BWRITES, 寫入路徑: [名稱, 入口, 寫入, 是否先有該列]
        let BWRITES = [
            ['insert', 'insert', (wo, rows) => wo.insert(rows)],
            ['insertBulk', 'insertBulk', (wo, rows) => wo.insertBulk(rows)],
            ['save of a new row', 'save', (wo, rows) => wo.save(rows)],
            ['save of an existing row', 'save', (wo, rows) => wo.save(rows), true],
            ['save with merge false, new row', 'save', (wo, rows) => wo.save(rows, { merge: false })],
            ['save with merge false, existing row', 'save', (wo, rows) => wo.save(rows, { merge: false }), true],
            ['save with autoInsert false, no such row', 'save', (wo, rows) => wo.save(rows, { autoInsert: false })],
        ]

        for (let [nw, op, write, exist] of BWRITES) {
            it(`${nw}: a Blob at any place rejects the whole batch with its index, nothing is written, one error event`, async function() {
                for (let [np, wrap] of [...PLACES, ['a deeper array', (v) => [[[{ x: [v] }]]]]]) {
                    let c = mk()
                    if (exist) {
                        await c.wo.insert({ id: 'a', f: 1, g: 1 })
                    }
                    let before = exist ? [{ id: 'a', f: 1, g: 1 }] : []
                    c.evs.length = 0
                    let msg = `can not ${op} by data[1] which contains a Blob`
                    for (let [nb, mkb] of BLOBS) {
                        let rows = [{ id: 'n1', x: 1 }, { id: 'a', f: wrap(mkb()) }, { id: 'n2', f: mkb() }]
                        await assert.rejects(write(c.wo, rows), { message: msg }, `${np}: ${nb}`)
                        assert.deepEqual(c.evs.map((v) => [v[0], v[1], v[3]]), [['error', op, msg]], `${np}: ${nb}`)
                        c.evs.length = 0
                    }
                    assert.deepEqual(await c.raw(), before, np)
                }
            })
        }

        it('a Blob whose class has toJSON is stored as what toJSON returns', async function() {
            let c = mk()
            let f = new Lazy(['abc'])
            await c.wo.insert({ id: 'a', f })
            await c.wo.insertBulk({ id: 'b', f })
            await c.wo.save([{ id: 'c', f }, { id: 'a', f: 1 }, { id: 'a', f }])
            await c.wo.save({ id: 'b', f, g: 1 }, { merge: false })
            assert.deepEqual(await c.raw(), [{ id: 'a', f: { size: 3 } }, { id: 'b', f: { size: 3 }, g: 1 }, { id: 'c', f: { size: 3 } }])
        })

        it('save: an own toJSON function that returns a Blob rejects the whole batch, whether or not the stored row has a field named constructor; nothing is written', async function() {
            for (let cur of [null, { id: 'a', keep: 1 }, { id: 'a', constructor: 'x', keep: 1 }]) {
                for (let own of [{}, { constructor: 'z' }]) {
                    for (let out of [() => new Blob(['x']), () => ({ id: 'a', f: [new Blob(['x'])] })]) {
                        let c = mk()
                        if (cur !== null) {
                            await c.wo.insert(cur)
                        }
                        c.evs.length = 0
                        let msg = 'can not save by data[1] which contains a Blob'
                        await assert.rejects(c.wo.save([{ id: 'b', v: 1 }, { id: 'a', ...own, toJSON: out }]), { message: msg })
                        assert.deepEqual(c.evs.map((v) => [v[0], v[1], v[3]]), [['error', 'save', msg]])
                        assert.deepEqual(await c.raw(), cur === null ? [] : [cur])
                    }
                }
            }
        })

        it('control: save with merge false of a row without a field named constructor does not use its own toJSON function; one that throws fails alone', async function() {
            let c = mk()
            await c.wo.insert({ id: 'a', constructor: 'x', keep: 1 })
            let n = 0
            let toJSON = () => {
                n++
                return new Blob(['x'])
            }
            assert.deepEqual((await c.wo.save([{ id: 'b', v: 1 }, { id: 'a', v: 2, toJSON }], { merge: false })).map((v) => v.ok), [1, 1])
            assert.deepEqual([n, JSON.stringify(await c.raw())], [0, '[{"id":"a","v":2},{"id":"b","v":1}]'])

            c = mk()
            await c.wo.insert({ id: 'c', constructor: 'x' })
            let boom = () => {
                throw new Error('J')
            }
            let rs = await c.wo.save([{ id: 'b', v: 3 }, { id: 'c', toJSON: boom }])
            assert.deepEqual(rs.map((v) => [v.ok, v.err]), [[1, undefined], [0, 'J']])
        })

        it('save: rows of the same id in one batch each have their own result; a later row does not hide that an earlier one could not be encoded', async function() {
            let c = mk()
            let boom = () => {
                throw new Error('J')
            }
            let rs = await c.wo.save([{ id: 'a', constructor: 'x', toJSON: boom }, { id: 'a', toJSON: 1, v: 2 }])
            assert.deepEqual(rs.map((v) => [v.ok, v.nInserted, v.err]), [[0, 0, 'J'], [1, 1, undefined]])
            assert.deepEqual(await c.raw(), [{ id: 'a', toJSON: 1, v: 2 }])
        })

        it('save: a row that can not be encoded for another reason still fails alone', async function() {
            let c = mk()
            //Bad, 一般物件之toJSON不被編碼器呼叫, 故以類別實例拋錯
            class Bad {
                constructor(e) {
                    this.e = e
                }

                toJSON() {
                    throw this.e()
                }
            }
            //拋出者為已撤銷之Proxy: 不可對其用instanceof辨認是否為Blob
            let revoked = () => {
                let r = Proxy.revocable({}, {})
                r.revoke()
                return r.proxy
            }
            let rs = await c.wo.save([{ id: 'a', x: 1 }, { id: 'b', bad: new Bad(() => new Error('TRAP')) }, { id: 'c', bad: Symbol('x') }, { id: 'e', bad: new Bad(revoked) }, { id: 'd', x: 2 }])
            assert.deepEqual(rs.map((v) => v.ok), [1, 0, 0, 0, 1])
            assert.deepEqual(await c.raw(), [{ id: 'a', x: 1 }, { id: 'd', x: 2 }])
        })

        it('a Blob in a field on the prototype of a row given to save is not stored and does not matter', async function() {
            let c = mk()
            let row = Object.assign(Object.create({ b: new Blob(['x']) }), { id: 'a', x: 1 })
            assert.deepEqual(await c.wo.save(row), [INS])
            assert.deepEqual(await c.wo.save(row), [SAME])
            assert.deepEqual(await c.raw(), [{ id: 'a', x: 1 }])
        })

        it('viewsToBytes: a Blob throws, at any depth', function() {
            for (let v of [new Blob([]), { a: new Blob([]) }, [new File([], 'n')], new Map([[new Blob([]), 1]]), new Set([new Blob([])]), new Error('e', { cause: new Blob([]) })]) {
                assert.throws(() => viewsToBytes(v), { message: 'a Blob can not be stored' })
            }
            assert.deepEqual(viewsToBytes(new Lazy(['ab'])), { size: 2 })
        })

    })

})
