import assert from 'assert/strict'
import hasRows, { isRow } from '../src/hasRows.mjs'
import { mkStore } from './tools/mkStore.mjs'


//統一規格T5、rulebook R-ROWSHAPE-01: 是否為陣列只看Array.isArray, 自訂標籤(Symbol.toStringTag)而有欄位之物件為一列;
//  insert、insertBulk、save之整批中有不是物件之元素者, 先於任何寫入整批拒絕, error事件恰一次, 不隨autoGenPk改變; del維持逐筆ok為0; 無數據之處置不變
//  本檔與w-orm-lowdb、w-orm-level、w-orm-lmdb之同名檔內容相同


let WRITES = ['insert', 'insertBulk', 'save']

//TAGS, 自訂標籤, 含與內建型別同名者
let TAGS = ['X', 'Array', 'Map', 'Date', 'RegExp', 'Error', 'String', 'Number', 'Symbol', 'ArrayBuffer', 'Uint8Array', 'Function', 'Null']

//tagged, 帶自訂標籤之列, 三種給法: 自有屬性、類別之存取器、原型上之唯讀屬性
let tagged = {
    own: (tag, o) => ({ [Symbol.toStringTag]: tag, ...o }),
    getter: (tag, o) => {
        class Row {

            get [Symbol.toStringTag]() {
                return tag
            }

        }
        return Object.assign(new Row(), o)
    },
    proto: (tag, o) => Object.assign(Object.create({}, { [Symbol.toStringTag]: { value: tag } }), o),
}

//BADS, 不是物件之元素
let BADS = [
    ['null', () => null],
    ['undefined', () => undefined],
    ['數字', () => 5],
    ['字串', () => 'x'],
    ['布林', () => true],
    ['BigInt', () => 1n],
    ['Symbol', () => Symbol('s')],
    ['函數', () => () => 1],
    ['陣列', () => [{ id: 'z' }]],
    ['空陣列', () => []],
    ['Date', () => new Date(0)],
    ['Map', () => new Map([['id', 'z']])],
    ['Set', () => new Set([1])],
    ['RegExp', () => /x/],
    ['Error', () => new Error('e')],
    ['String包裝物件', () => Object('s')],
    ['Uint8Array', () => new Uint8Array(2)],
    ['ArrayBuffer', () => new ArrayBuffer(2)],
    ['Promise', () => Promise.resolve(1)],
    ['WeakMap', () => new WeakMap()],
    ['WeakSet', () => new WeakSet()],
    ['URL', () => new URL('http://127.0.0.1/')],
]


describe('unit-rowshape', function() {
    let store = mkStore('rowshape')
    before(store.init)
    after(store.clean)

    let rej = async (p) => {
        let r = await p.then((v) => ({ v }), (err) => ({ err }))
        assert.ok('err' in r, `應reject而實際resolve: ${JSON.stringify(r.v)}`)
        assert.ok(r.err instanceof Error)
        return r.err.message
    }

    for (let [name, mkBad] of BADS) {
        it(`元素為${name}: insert、insertBulk、save整批拒絕, 不寫入任何一筆, error事件恰一次`, async function() {
            for (let autoGenPk of [true, false]) {
                let { wo, evs } = await store.mk({ autoGenPk })
                await wo.insert({ id: 'k0', v: 0 })
                for (let fn of WRITES) {
                    for (let k of [0, 1, 2]) {
                        let rows = [{ id: 'k0', v: 1 }, { id: 'a' }]
                        rows.splice(k, 0, mkBad())
                        evs.length = 0
                        let msg = `invalid data[${k}]: must be an object`
                        assert.equal(await rej(wo[fn](rows)), msg, `${fn} ${k}`)
                        assert.deepEqual(evs.map((v) => [v[0], v[1], v[2].length, v[3]]), [['error', fn, 3, msg]])
                        assert.ok(evs[0][2] !== rows)
                    }
                }
                assert.deepEqual(await wo.select(), [{ id: 'k0', v: 0 }])
            }
        })
    }

    it('多個不是物件之元素: 以索引最小者為準; 主鍵不合格之列在前者亦同', async function() {
        let { wo } = await store.mk({ autoGenPk: false })
        for (let fn of WRITES) {
            assert.equal(await rej(wo[fn]([{ v: 1 }, { id: 5 }, null, 5])), 'invalid data[2]: must be an object')
            assert.equal(await rej(wo[fn]([null, null])), 'invalid data[0]: must be an object')
        }
        assert.deepEqual(await wo.select(), [])
    })

    it('唯一元素為不是物件之元素: 有值者整批拒絕, 無數據者([]、[null]、[\'\']、[NaN]、[[]]、非陣列之非物件)仍回空結果而不發事件', async function() {
        let { wo, evs } = await store.mk()
        for (let fn of WRITES) {
            assert.equal(await rej(wo[fn]([5])), 'invalid data[0]: must be an object')
            assert.equal(await rej(wo[fn]([new Date(0)])), 'invalid data[0]: must be an object')
        }
        evs.length = 0
        for (let v of [[], [null], [undefined], [''], [NaN], [[]], {}, null, undefined, 5, 'x', new Map([[1, 1]]), new Date(0), new Uint8Array(3), () => 1]) {
            assert.deepEqual(await wo.insert(v), { n: 0, nInserted: 0, ok: 1 })
            assert.deepEqual(await wo.insertBulk(v), { n: 0, nInserted: 0, ok: 1 })
            assert.deepEqual(await wo.save(v), [])
            assert.deepEqual(await wo.del(v), [])
        }
        assert.deepEqual([evs, await wo.select()], [[], []])
    })

    it('del: 不是物件之元素為該筆ok為0, 其餘照常', async function() {
        let { wo, evs } = await store.mk()
        await wo.insert([{ id: 'a' }, { id: 'b' }])
        evs.length = 0
        let r = await wo.del([null, { id: 'a' }, 5, 'x', [1], new Date(0)])
        let bad = (k) => ({ n: 0, nDeleted: 0, ok: 0, err: `invalid id: not a string at [data[${k}].id]` })
        assert.deepEqual(r, [bad(0), { n: 1, nDeleted: 1, ok: 1 }, bad(2), bad(3), bad(4), bad(5)])
        assert.deepEqual(evs.map((v) => [v[0], v[1]]), [...Array(5).fill(['error', 'del']), ['change', 'del']])
        assert.deepEqual(await wo.select(), [{ id: 'b' }])
    })

    for (let way of Object.keys(tagged)) {
        it(`自訂標籤之物件(${way})為一列: 單一與陣列內之結果相同, 只存入自有欄位, 不改寫呼叫端之物件`, async function() {
            for (let tag of TAGS) {
                for (let fn of WRITES) {
                    for (let wrap of [(v) => v, (v) => [v], (v) => [{ id: 'z' }, v]]) {
                        let { wo, evs } = await store.mk()
                        let row = tagged[way](tag, { id: 'a', name: 'n', o: { p: [1] } })
                        let p = wo[fn](wrap(row))
                        row.name = 'changed'
                        row.o.p.push(2)
                        await p
                        assert.deepEqual(await wo.selectByPk('a'), { id: 'a', name: 'n', o: { p: [1] } }, `${tag} ${fn}`)
                        assert.deepEqual(evs.filter((v) => v[0] === 'error'), [])

                        let noPk = tagged[way](tag, { name: 'm' })
                        await wo[fn](noPk)
                        assert.deepEqual(Object.keys(noPk), ['name'])
                        assert.equal((await wo.select({ name: 'm' })).length, 1, `${tag} ${fn}`)
                    }
                }
            }
        })
    }

    it('自訂標籤之物件: del依其主鍵刪除', async function() {
        for (let way of Object.keys(tagged)) {
            for (let tag of TAGS) {
                let { wo } = await store.mk()
                await wo.insert([{ id: 'a' }, { id: 'b' }])
                assert.deepEqual(await wo.del(tagged[way](tag, { id: 'a' })), [{ n: 1, nDeleted: 1, ok: 1 }], `${way} ${tag}`)
                assert.deepEqual(await wo.select(), [{ id: 'b' }])
            }
        }
    })

    it('帶自訂標籤之陣列與陣列之子類別仍為陣列', async function() {
        class Rows extends Array {}
        for (let rows of [Object.assign([{ id: 'a' }, { id: 'b' }], { [Symbol.toStringTag]: 'Object' }), Object.assign([{ id: 'a' }], { [Symbol.toStringTag]: 'X' }), Rows.from([{ id: 'a' }, { id: 'b' }])]) {
            for (let fn of WRITES) {
                let { wo } = await store.mk()
                await wo[fn](rows)
                assert.deepEqual((await wo.select()).map((v) => v.id), ['a', 'b'].slice(0, rows.length))
                assert.equal((await wo.del(rows)).length, rows.length)
            }
        }
    })

    it('isRow: 一般物件、類別實例、無原型物件與自訂標籤而有欄位者為一列, 其餘不是', function() {
        class Row {}
        for (let v of [{}, new Row(), Object.create(null), new Proxy({}, {}), tagged.own('X', { a: 1 }), tagged.getter('Array', { a: 1 }), tagged.proto('Map', { a: 1 })]) {
            assert.equal(isRow(v), true)
        }
        let args = (function() {
            return arguments
        }(1))
        for (let v of [...BADS.map((b) => b[1]()), Object(1), Object(1n), new DataView(new ArrayBuffer(1)), new SharedArrayBuffer(1), args, tagged.own('X', {}), new Blob(['x'])]) {
            assert.equal(isRow(v), false, Object.prototype.toString.call(v))
        }

        //內建型別之物件另掛欄位者仍不為一列
        for (let v of [new Date(0), new Map(), new Set(), /x/, new Error('x'), Object(1), new Uint8Array(1), new ArrayBuffer(1), Promise.resolve(), new WeakMap(), new WeakSet(), args]) {
            assert.equal(isRow(Object.assign(v, { id: 'a' })), false, Object.prototype.toString.call(v))
        }
    })

    it('不可讀者(標籤讀取即拋錯): isRow拋錯, hasRows回false, 各寫入函數整批拒絕而不寫入', async function() {
        let boom = () => {
            throw new Error('tag-boom')
        }
        let mks = [
            () => Object.defineProperty({ id: 'z' }, Symbol.toStringTag, { get: boom }),
            () => new Proxy({ id: 'z' }, { get: (t, k) => (k === Symbol.toStringTag ? boom() : t[k]) }),
            () => new Proxy([{ id: 'z' }], { get: (t, k) => (k === Symbol.toStringTag ? boom() : t[k]) }),
            () => [Object.defineProperty({ id: 'z' }, Symbol.toStringTag, { get: boom })],
            () => [{ id: 'y' }, Object.defineProperty({ id: 'z' }, Symbol.toStringTag, { get: boom })],
        ]
        assert.throws(() => isRow(mks[0]()), /tag-boom/)
        assert.throws(() => isRow(mks[1]()), /tag-boom/)
        assert.deepEqual(mks.slice(0, 4).map((mk) => hasRows(mk())), [false, false, false, false])
        for (let mk of mks) {
            for (let fn of [...WRITES, 'del']) {
                let { wo, evs } = await store.mk()
                await assert.rejects(wo[fn](mk()), new Error('invalid data: must be a readable value'))
                assert.deepEqual(evs, [['error', fn, null, 'invalid data: must be a readable value']])
                assert.deepEqual(await wo.select(), [])
            }
        }
    })

    it('帶自訂標籤之陣列, 其元素讀取即拋錯者: 各寫入函數整批拒絕並發出error事件, 不視為無數據', async function() {
        let boom = () => {
            throw new Error('item-boom')
        }
        for (let tag of ['X', 'Array', 'Object', 'Map']) {
            for (let [len, k] of [[1, 0], [2, 0], [2, 1]]) {
                for (let fn of [...WRITES, 'del']) {
                    let rows = [{ id: 'a' }, { id: 'b' }].slice(0, len)
                    Object.defineProperty(rows, k, { get: boom, enumerable: true, configurable: true })
                    Object.defineProperty(rows, Symbol.toStringTag, { value: tag, configurable: true })
                    let { wo, evs } = await store.mk()
                    await wo.insert({ id: 'b', v: 0 })
                    evs.length = 0
                    await assert.rejects(wo[fn](rows), new Error('invalid data: must be a readable value'), `${tag} ${len} ${k} ${fn}`)
                    assert.deepEqual(evs, [['error', fn, null, 'invalid data: must be a readable value']])
                    assert.deepEqual(await wo.select(), [{ id: 'b', v: 0 }])
                }
            }
        }
    })

    it('del: 不是物件之元素即使另掛id亦為未給, 不刪除同值之列', async function() {
        for (let v of [Object.assign(new Date(0), { id: 'a' }), Object.assign(new Map(), { id: 'a' }), Object.assign([], { id: 'a' }), Object.assign(() => {}, { id: 'a' })]) {
            let { wo } = await store.mk()
            await wo.insert([{ id: 'a' }, { id: 'b' }])
            let [ra, rb] = await wo.del([v, { id: 'b' }])
            assert.deepEqual([ra.ok, ra.nDeleted, rb.nDeleted], [0, 0, 1])
            assert.deepEqual(await wo.select(), [{ id: 'a' }])
        }
    })

    it('hasRows: 自訂標籤之物件有欄位者有列, 沒有欄位者無', function() {
        for (let way of Object.keys(tagged)) {
            for (let tag of TAGS) {
                assert.equal(hasRows(tagged[way](tag, { a: 1 })), true)
                assert.equal(hasRows(tagged[way](tag, {})), false)
            }
        }
    })

})
