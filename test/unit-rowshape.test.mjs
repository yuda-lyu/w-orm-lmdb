import assert from 'assert/strict'
import { mkStore } from './tools/mkStore.mjs'


//統一規格T5、rulebook R-ROWSHAPE-01: 是否為陣列只看Array.isArray, 自訂標籤(Symbol.toStringTag)而有欄位之物件為一列;
//  insert、insertBulk、save之整批中有不是物件之元素者, 先於任何寫入整批拒絕, error事件恰一次, 不隨autoGenPk改變; del維持逐筆ok為0; 無數據之處置不變
//  判定函數本身之行為由unit-hasrows驗之; 本檔與w-orm-lowdb、w-orm-level、w-orm-lmdb之同名檔內容相同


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
    ['另掛欄位之Error', () => Object.assign(new Error('e'), { id: 'z' })],
    ['另掛欄位之Blob', () => Object.assign(new Blob(['x']), { id: 'z' })],
    ['另掛欄位之File', () => Object.assign(new File(['x'], 'f'), { id: 'z' })],
    ['另掛欄位之URL', () => Object.assign(new URL('http://127.0.0.1/'), { id: 'z' })],
    ['標籤為Object之Map', () => Object.defineProperty(new Map(), Symbol.toStringTag, { value: 'Object' })],
    ['arguments', () => (function() {
        return arguments
    })('z')],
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

    it('error事件之data: 不是一列之元素原樣交回, 無效之Date、函數與Error亦同', async function() {
        let vs = [new Date(NaN), () => 1, new Error('e'), new Map([['k', 1]]), 5, [1]]
        for (let v of vs) {
            for (let fn of WRITES) {
                let { wo, evs } = await store.mk()
                await rej(wo[fn]([{ id: 'a' }, v]))
                assert.deepEqual([evs.length, evs[0][2].length, evs[0][2][0]], [1, 2, { id: 'a' }])
                assert.ok(evs[0][2][1] === v)
            }
        }
    })

    it('不可讀者(標籤讀取即拋錯): 各寫入函數與del整批拒絕而不寫入', async function() {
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

    it('del: 不是物件之元素帶拋錯之主鍵存取器(自有或繼承): 不讀取之, 該筆ok為0, 同批合法之列照刪', async function() {
        let boom = {
            get() {
                throw new Error('PK-TRAP')
            },
            enumerable: true,
            configurable: true,
        }
        let mks = {
            'Error': () => new Error('e'),
            '函數': () => () => 1,
            '陣列': () => [1],
            'Date': () => new Date(0),
            'Map': () => new Map(),
            'Blob': () => new Blob(['x']),
            'arguments': () => (function() {
                return arguments
            })(1),
        }
        for (let [name, mk] of Object.entries(mks)) {
            let own = Object.defineProperty(mk(), 'id', boom)
            let up = mk()
            Object.setPrototypeOf(up, Object.create(Object.getPrototypeOf(up), { id: boom }))
            for (let v of [own, up]) {
                let { wo, evs } = await store.mk()
                await wo.insert([{ id: 'a' }, { id: 'b' }, { id: 'c' }])
                evs.length = 0
                let ok = { n: 1, nDeleted: 1, ok: 1 }
                assert.deepEqual(await wo.del([{ id: 'a' }, v, { id: 'b' }]), [ok, { n: 0, nDeleted: 0, ok: 0, err: 'invalid id: not a string at [data[1].id]' }, ok], name)
                assert.deepEqual(evs.map((e) => [e[0], e[1]]), [['error', 'del'], ['change', 'del']])
                assert.deepEqual(await wo.select(), [{ id: 'c' }])
            }
        }
    })

})
