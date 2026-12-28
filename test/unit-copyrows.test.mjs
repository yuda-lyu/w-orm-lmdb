import assert from 'assert/strict'
import vm from 'vm'
import copyRows, { chkRows, hideAccessors } from '../src/copyRows.mjs'
import cloneRows from '../src/cloneRows.mjs'
import { mkStore } from './tools/mkStore.mjs'


//rulebook R-OWNDATA-01: 檢核只走訪自有可列舉之欄位, 不執行繼承而來之存取器, 檢核通過之值即寫入之值
//rulebook R-ROWUNIT-01、R-VIEWBYTES-01: 位元組值為獨立之複本; 他領域(vm)之內建值, 結果與本領域者相同; 緩衝區已分離者整批拒絕
//  本檔與w-orm-lowdb、w-orm-level、w-orm-lmdb之同名檔內容相同


let WRITES = ['insert', 'insertBulk', 'save']
let H = 'a\uD800'

//withGetter, 令o之原型帶一個存取器k, 讀取時計次並執行effect
let withGetter = (o, k, effect, enumerable = true) => {
    let cnt = { n: 0 }
    Object.setPrototypeOf(o, Object.create(Object.prototype, {
        [k]: {
            get() {
                cnt.n++
                return effect(this)
            },
            enumerable,
            configurable: true,
        },
    }))
    return cnt
}

let detached = () => {
    let v = new Uint8Array([1, 2, 3])
    structuredClone(v.buffer, { transfer: [v.buffer] })
    return v
}


describe('unit-copyrows', function() {
    let store = mkStore('copyrows')
    before(store.init)
    after(store.clean)

    let rej = async (p) => {
        let r = await p.then((v) => ({ v }), (err) => ({ err }))
        assert.ok('err' in r, `應reject而實際resolve: ${JSON.stringify(r.v)}`)
        assert.ok(r.err instanceof Error)
        return r.err.message
    }

    it('hideAccessors: 共用參照之物件只走訪一次', function() {
        let n = 0
        let v = new Proxy({ a: 1 }, {
            ownKeys(t) {
                n++
                return Reflect.ownKeys(t)
            },
        })
        hideAccessors([v, { v }, v])
        assert.equal(n, 1)
    })

    describe('原型上之存取器', function() {

        //EFFECTS, 存取器讀取時對該列之改寫
        let EFFECTS = {
            '日期改為範圍外': (self) => {
                self.d = new Date(8.64e15)
            },
            '日期就地改為範圍外': (self) => {
                self.d.setTime(8.64e15)
            },
            '主鍵改為既有之他列': (self) => {
                self.id = 'k0'
            },
            '主鍵改為數字': (self) => {
                self.id = 5
            },
            '文字改為孤立代理': (self) => {
                self.s = H
            },
            '巢狀之文字改為孤立代理': (self) => {
                self.o.s = H
            },
            '刪除欄位': (self) => {
                delete self.s
            },
            '拋錯': () => {
                throw new Error('TRAP')
            },
            '回傳孤立代理': () => H,
        }
        for (let [name, effect] of Object.entries(EFFECTS)) {
            it(`可列舉之存取器, 讀取時${name}: 呼叫0次, 寫入內容同檢核所見`, async function() {
                for (let k of ['flip', '0', 'toString', 'zz']) {
                    for (let fn of WRITES) {
                        for (let isUpdate of [false, true]) {
                            let { wo, evs } = await store.mk()
                            await wo.insert([{ id: 'k0', s: 'pre' }, ...(isUpdate && fn === 'save' ? [{ id: 'a', s: 'old' }] : [])])
                            evs.length = 0
                            let row = { id: 'a', s: 'x', d: new Date(0), o: { s: 'y' } }
                            let cnt = withGetter(row, k, effect)
                            await wo[fn]([row])
                            assert.equal(cnt.n, 0, `${fn} ${k}`)
                            let { d, ...r } = await wo.selectByPk('a')
                            assert.deepEqual(r, { id: 'a', s: 'x', o: { s: 'y' } })
                            assert.equal(new Date(d).getTime(), 0)
                            assert.deepEqual(await wo.selectByPk('k0'), { id: 'k0', s: 'pre' })
                            assert.deepEqual(evs.filter((v) => v[0] === 'error'), [])
                            assert.deepEqual(row.o, { s: 'y' })
                        }
                    }
                }
            })
        }

        it('del: 可列舉之存取器把主鍵改為他列: 呼叫0次, 只刪除給定之主鍵', async function() {
            let { wo } = await store.mk()
            await wo.insert([{ id: 'k0' }, { id: 'a' }])
            let row = { id: 'a' }
            let cnt = withGetter(row, 'flip', EFFECTS['主鍵改為既有之他列'])
            assert.deepEqual(await wo.del([row]), [{ n: 1, nDeleted: 1, ok: 1 }])
            assert.deepEqual([cnt.n, await wo.select()], [0, [{ id: 'k0' }]])
        })

        it('名為id之存取器(可列舉與不可列舉): 呼叫0次, 視為未帶主鍵', async function() {
            for (let enumerable of [true, false]) {
                for (let fn of WRITES) {
                    let { wo } = await store.mk()
                    await wo.insert({ id: 'k0' })
                    let row = { v: 1 }
                    let cnt = withGetter(row, 'id', () => 'k0', enumerable)
                    await wo[fn]([row])
                    let rs = await wo.select({ v: 1 })
                    assert.deepEqual([cnt.n, rs.length, Object.keys(row)], [0, 1, ['v']])
                    assert.ok(rs[0].id !== 'k0' && typeof rs[0].id === 'string' && rs[0].id !== '')
                    assert.deepEqual(await wo.del([row]), [{ n: 0, nDeleted: 0, ok: 0, err: 'invalid id: not a string at [data[0].id]' }])

                    let t = await store.mk({ autoGenPk: false })
                    assert.equal(await rej(t.wo[fn]([{ id: 'b' }, row])), `can not ${fn} by data[1] without valid id when autoGenPk is false`)
                    assert.equal(cnt.n, 0)
                    assert.deepEqual(await t.wo.select(), [])
                }
            }
        })

        it('序列化所讀之名稱為存取器(可列舉與不可列舉), 於列與巢狀值: 呼叫0次, 存入自有欄位', async function() {
            for (let k of ['toJSON', 'constructor', 'valueOf', 'toString', 'toISOString', Symbol.toPrimitive]) {
                for (let enumerable of [true, false]) {
                    for (let fn of WRITES) {
                        let { wo } = await store.mk()
                        let ns = { row: 0, sub: 0, arr: 0, map: 0 }
                        let mk = (name, o) => {
                            Object.setPrototypeOf(o, Object.create(Object.prototype, {
                                [k]: {
                                    get() {

                                        //複製時於原物件讀取constructor, 不計; 複製之後才讀者計入
                                        ns[name] += this === o ? 0 : 1
                                        return () => 'BAD'
                                    },
                                    enumerable,
                                },
                            }))
                            return o
                        }
                        await wo[fn]([mk('row', { id: 'a', o: mk('sub', { p: 1 }), l: [mk('arr', { q: 2 })] })])
                        assert.deepEqual(ns, { row: 0, sub: 0, arr: 0, map: 0 }, `${String(k)} ${enumerable} ${fn}`)
                        assert.deepEqual(await wo.selectByPk('a'), { id: 'a', o: { p: 1 }, l: [{ q: 2 }] })
                    }
                }
            }
        })

        it('巢狀物件、陣列元素、Map與Set之成員之原型上之存取器: 呼叫0次', async function() {
            for (let fn of WRITES) {
                let { wo } = await store.mk()
                let o = { p: 1 }
                let e = { q: 2 }
                let m = { r: 3 }
                let s = { t: 4 }
                let cs = [o, e, m, s].map((v) => withGetter(v, 'flip', () => H))
                await wo[fn]([{ id: 'a', o, l: [e], m: new Map([['k', m]]), s: new Set([s]) }])
                assert.deepEqual(cs.map((v) => v.n), [0, 0, 0, 0], fn)
                let r = await wo.selectByPk('a')
                assert.deepEqual([r.o, r.l], [{ p: 1 }, [{ q: 2 }]])
            }
        })

        it('型別標籤之存取器(回傳Object者, 其後讀取即拋錯): 複製後不再讀取, 照常存入', async function() {
            for (let fn of WRITES) {
                let { wo, evs } = await store.mk()
                let n = 0
                let mk = (o) => {
                    Object.setPrototypeOf(o, Object.create(Object.prototype, {
                        [Symbol.toStringTag]: {
                            get() {
                                if (this !== o) {
                                    n++
                                    throw new Error('TAG')
                                }
                                return 'Object'
                            },
                        },
                    }))
                    return o
                }
                await wo[fn]([mk({ id: 'a', o: mk({ p: 1 }) })])
                assert.deepEqual([n, await wo.selectByPk('a'), evs.length > 0 && evs.every((v) => v[0] === 'change')], [0, { id: 'a', o: { p: 1 } }, true])
            }
        })

        it('含undefined之欄而於寫入前重建之巢狀物件: 存取器仍為呼叫0次, 同內容再存不計為變更', async function() {
            for (let k of ['toJSON', 'constructor']) {
                let { wo } = await store.mk()
                let n = 0
                let mk = (o) => {
                    Object.setPrototypeOf(o, Object.create(Object.prototype, {
                        [k]: {
                            get() {

                                //複製時於原物件讀取constructor, 不計; 複製之後才讀者計入
                                n += this === o ? 0 : 1
                                return () => 'BAD'
                            },
                        },
                    }))
                    return o
                }
                let row = () => ({ id: 'a', o: mk({ p: 1, u: undefined, b: new Uint16Array([1]) }), l: [mk({ q: undefined })], v: mk({ b: new Uint16Array([1]) }) })
                await wo.save(row())
                assert.deepEqual([n, (await wo.save(row()))[0].nModified], [0, 0], k)
                await wo.insert({ ...row(), id: 'b' })
                let [a, b] = [await wo.selectByPk('a'), await wo.selectByPk('b')]
                assert.deepEqual([n, Object.keys(a.o), a.o.p, a.l, b.o, b.l, b.v], [0, ['p', 'b'], 1, [{}], a.o, a.l, a.v], k)
            }
        })

        it('原型鏈上有Proxy者: 複製後不再經由該Proxy讀取, 只存入自有欄位', async function() {
            for (let fn of WRITES) {
                let { wo } = await store.mk()
                let n = 0
                let row = { id: 'a', o: { p: 1 } }
                let mkProto = (o) => new Proxy({}, {
                    get(t, k, r) {
                        n += r === o || Object.hasOwn(o, k) ? 0 : 1 //自有欄位之同名鍵於複製階段賦值時讀取, 不計
                        return k === 'toJSON' ? () => 'BAD' : t[k]
                    },
                    ownKeys() {
                        throw new Error('KEYS')
                    },
                })
                Object.setPrototypeOf(row, mkProto(row))
                Object.setPrototypeOf(row.o, mkProto(row.o))
                await wo[fn]([row])
                assert.deepEqual([n, await wo.selectByPk('a')], [0, { id: 'a', o: { p: 1 } }])
                assert.equal((await wo.del(row))[0].nDeleted, 1)
            }
        })

        it('事件之data為複本: 只有自有欄位, 讀取繼承之存取器名稱得undefined, 不執行使用端之程式', async function() {
            let { wo } = await store.mk()
            let row = { id: 'a', v: 1 }
            let cnt = withGetter(row, 'flip', () => 5)
            let got = null
            wo.on('change', (mode, data) => {
                got = [Object.keys(data[0]), data[0].flip, JSON.stringify(data[0])]
            })
            await wo.insert([row])
            assert.deepEqual([got, cnt.n], [[['id', 'v'], undefined, '{"id":"a","v":1}'], 0])
        })

        it('對照: 自有之存取器只讀取一次, 存入其值; 原型上之資料屬性不存入而其字串照檢, 原型上之方法toJSON照用', async function() {
            for (let fn of WRITES) {
                let { wo } = await store.mk()
                let n = 0
                let row = Object.defineProperty({ id: 'a' }, 'v', {
                    get() {
                        n++
                        return n
                    },
                    enumerable: true,
                })
                await wo[fn]([row])
                assert.deepEqual([n, await wo.selectByPk('a')], [1, { id: 'a', v: 1 }])

                await wo[fn]([Object.assign(Object.create({ inh: 'ok' }), { id: 'b' })])
                assert.deepEqual(await wo.selectByPk('b'), { id: 'b' })
                let bad = Object.assign(Object.create({ inh: H }), { id: 'c' })
                let msg = 'invalid data: string contains lone surrogate at [data[0].inh]'
                if (fn === 'save') {
                    assert.equal((await wo.save([bad]))[0].err, msg)
                }
                else {
                    assert.equal(await rej(wo[fn]([bad])), msg)
                }

                class Sub {

                    toJSON() {
                        return { j: this.p }
                    }

                }
                await wo[fn]([{ id: 'd', o: Object.assign(new Sub(), { p: 1 }) }])
                assert.deepEqual((await wo.selectByPk('d')).o, { j: 1 })
            }
        })

        it('hideAccessors: 只以自有不可列舉之資料屬性遮蔽存取器, 不改變自有欄位與原型; 不複製之物件不改動', function() {
            let row = { a: 1 }
            withGetter(row, 'flip', () => 5)
            let r = copyRows(row)
            assert.deepEqual(Object.getOwnPropertyDescriptor(r[0], 'flip'), { value: undefined, writable: true, enumerable: false, configurable: true })
            assert.equal(Object.getPrototypeOf(r[0]), Object.getPrototypeOf(row))
            assert.deepEqual([Object.keys(r[0]), Reflect.ownKeys(row)], [['a'], ['a']])

            //plain, 沒有存取器者不增加任何屬性(__proto__不為可列舉者)
            assert.deepEqual(Reflect.ownKeys(copyRows([{ a: { b: 1 } }])[0].a), ['b'])

            //存取器之上層有資料屬性者, 取其值: 不可列舉之toJSON存取器遮蔽Date之toJSON
            let d = Object.setPrototypeOf(new Date(0), Object.create(Date.prototype, { toJSON: { get: () => () => 'BAD' } }))
            assert.equal(JSON.stringify(hideAccessors([d])), '["1970-01-01T00:00:00.000Z"]')

            //自有同名者不遮蔽
            let own = Object.defineProperty(Object.create(Object.create({}, { k: { get: () => 5, enumerable: true } })), 'k', { value: 1 })
            hideAccessors([own])
            assert.equal(own.k, 1)

            //原型鏈近處之資料屬性已遮住遠處之存取器者, 讀取時不會執行該存取器, 故不增加屬性
            let near = Object.create(Object.create(Object.create({}, { k: { get: () => 5, enumerable: true } }), { k: { value: 1 } }))
            hideAccessors([near])
            assert.deepEqual([near.k, Reflect.ownKeys(near)], [1, []])

            let e = Object.setPrototypeOf(new Error('e'), Object.create(Error.prototype, { flip: { get: () => 5, enumerable: true } }))
            let u = new URL('http://127.0.0.1/')
            let f = Object.freeze(Object.create(Object.create({}, { flip: { get: () => 5, enumerable: true } })))
            let keys = [e, u, f].map((v) => Reflect.ownKeys(v))
            let k = copyRows([{ e, u, f }])[0]
            assert.deepEqual([k.e === e, k.u === u, k.f === f], [true, true, false])
            assert.deepEqual([e, u, f].map((v) => Reflect.ownKeys(v)), keys)

            //循環與共用參照各只處理一次
            let c = { a: 1 }
            withGetter(c, 'flip', () => 5)
            c.self = c
            assert.equal(copyRows([c])[0].self.flip, undefined)
        })

    })


    describe('copyRows、chkRows', function() {

        it('單一物件與陣列皆回陣列, 各列為獨立之複本', function() {
            let o = { a: { b: 1 } }
            for (let r of [copyRows(o), copyRows([o])]) {
                assert.deepEqual(r, [o])
                assert.ok(r[0] !== o && r[0].a !== o.a)
            }
            let rs = copyRows([o, o])
            assert.ok(rs[0] !== rs[1])
        })

        it('chkRows: 皆為列者回null, 否則為索引最小者之固定訊息', function() {
            assert.equal(chkRows([{}, { a: 1 }]), null)
            assert.equal(chkRows([{}, null, 5]), 'invalid data[1]: must be an object')
            assert.equal(chkRows([5]), 'invalid data[0]: must be an object')
        })

    })


    describe('他領域之值與已分離之緩衝區', function() {

        //VALS, 於本領域與他領域以同一程式建立之值
        let VALS = {
            'ArrayBuffer': 'new Uint8Array([1, 2, 3]).buffer',
            'SharedArrayBuffer': '(() => { let b = new SharedArrayBuffer(3); new Uint8Array(b).set([1, 2, 3]); return b })()',
            'Uint8Array': 'new Uint8Array([1, 2, 3])',
            'Uint8ClampedArray': 'new Uint8ClampedArray([1, 2, 3])',
            'Int16Array': 'new Int16Array([1, -2, 3])',
            'Float64Array': 'new Float64Array([1.5, 2])',
            'Uint8Array之片段': 'new Uint8Array([0, 1, 2, 3, 4]).subarray(1, 4)',
            'DataView': 'new DataView(new Uint8Array([1, 2, 3]).buffer)',
            'Date': 'new Date(1e12)',
            'Map': 'new Map([["k", { a: 1 }]])',
            'Set': 'new Set([1, "x"])',
            'Object': '({ a: { b: [1, "x", null] } })',
            'Array': '[1, [2], { a: 3 }]',
            'Map之值為undefined者': 'new Map([["k", undefined], ["m", 1]])',
            'Set之元素為undefined者': 'new Set([undefined, 1])',
        }
        for (let [name, code] of Object.entries(VALS)) {
            it(`${name}: 他領域者之寫入結果與回傳值同本領域者, 再存一次不計為變更`, async function() {
                let get = async (fn, v) => {
                    let { wo } = await store.mk()
                    let r = [await wo[fn]({ id: 'a', v, o: { v: [v] } })]
                    r.push(await wo.save({ id: 'a', v, o: { v: [v] } }))
                    r.push(await wo.selectByPk('a'))
                    return r
                }
                for (let fn of WRITES) {
                    let local = await get(fn, vm.runInThisContext(code))
                    let other = await get(fn, vm.runInNewContext(code))
                    assert.deepEqual(other, local, fn)
                    assert.equal(local[1][0].nModified, 0)
                    assert.ok('v' in local[2])
                }
            })
        }

        it('他領域之列、整批陣列與位元組值於呼叫後改動: 寫入內容不變', async function() {
            for (let fn of WRITES) {
                let { wo } = await store.mk()
                let ctx = vm.createContext({})
                let rows = vm.runInContext('globalThis.u = new Uint8Array([1, 2, 3]); globalThis.rows = [{ id: "a", b: u, c: u.buffer, d: new Date(0), o: { p: 1 } }, { id: "b" }]; rows', ctx)
                let p = wo[fn](rows)
                vm.runInContext('u.fill(9); rows[0].d.setTime(5); rows[0].o.p = 2; rows[1].id = "z"; rows.push({ id: "c" })', ctx)
                await p
                let t = await store.mk()
                let u = new Uint8Array([1, 2, 3])
                await t.wo[fn]([{ id: 'a', b: u, c: u.buffer, d: new Date(0), o: { p: 1 } }, { id: 'b' }])
                assert.deepEqual(await wo.select(), await t.wo.select(), fn)
            }
        })

        it('緩衝區已分離之位元組值, 於任何深度: insert、insertBulk、save整批拒絕, error事件恰一次而data為null, 不寫入', async function() {
            for (let mk of [detached, () => detached().buffer]) {
                for (let wrap of [(v) => v, (v) => ({ p: [v] }), (v) => new Map([['k', v]])]) {
                    for (let fn of WRITES) {
                        let { wo, evs } = await store.mk()
                        await wo.insert({ id: 'k0', v: 1 })
                        evs.length = 0
                        assert.equal(await rej(wo[fn]([{ id: 'a' }, { id: 'k0', v: wrap(mk()) }])), 'invalid data: must be a readable value')
                        assert.deepEqual(evs, [['error', fn, null, 'invalid data: must be a readable value']])
                        assert.deepEqual(await wo.select(), [{ id: 'k0', v: 1 }])
                    }
                }
            }
            assert.throws(() => cloneRows([{ v: detached() }]))
        })

    })

})
