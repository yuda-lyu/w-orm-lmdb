import assert from 'assert/strict'
import hasRows from '../src/hasRows.mjs'
import cloneRows from '../src/cloneRows.mjs'
import dropUndefined from '../src/dropUndefined.mjs'


//三個列處理函數之行為(w-orm-*系列各套件之檔名與內容相同):
//  rulebook R-EMPTYROW-01之hasRows、R-ROWUNIT-01之cloneRows、R-UNDEF-01之dropUndefined


let revoked = () => {
    let r = Proxy.revocable({}, {})
    r.revoke()
    return r.proxy
}


describe('unit-rowfuncs', function() {


    describe('hasRows', function() {

        it('true: an object with fields, an array with rows, an array whose only element is an object of any kind', function() {
            class NoField {}
            for (let v of [{ a: 1 }, { a: undefined }, [{ a: 1 }], [{}, {}], [null, null], [1], [Object.create(null)], [new NoField()], [{ [Symbol('s')]: 1 }], [new Proxy({}, {})], [{}]]) {
                assert.equal(hasRows(v), true)
            }
        })

        it('false: everything that holds no row, unreadable values do not throw', function() {
            for (let v of [undefined, null, 5, '', 'x', {}, [], [null], [undefined], [''], [NaN], [[]], new Array(1), new Map([[1, 1]]), () => 1, revoked()]) {
                assert.equal(hasRows(v), false)
            }
            let arr = Object.defineProperty([], 0, {
                get() {
                    throw new Error('TRAP')
                },
                enumerable: true,
            })
            assert.equal(hasRows(arr), false)
        })

        it('the only element of an array is read once', function() {
            let n = 0
            let arr = Object.defineProperty([], 0, {
                get() {
                    n++
                    return {}
                },
                enumerable: true,
            })
            assert.equal(hasRows(arr), true)
            assert.equal(n, 1)
        })

    })


    describe('cloneRows', function() {

        it('every element is copied on its own, sharing inside one element is kept', function() {
            let sub = { k: 1 }
            let row = { a: sub, b: sub }
            let r = cloneRows([row, row])
            assert.deepEqual(r, [row, row])
            assert.notEqual(r[0], r[1])
            assert.notEqual(r[0], row)
            assert.notEqual(r[0].a, r[1].a)
            assert.notEqual(r[0].a, sub)
            assert.equal(r[0].a, r[0].b)
        })

        it('an object is copied as cloneDeep does, elements that cannot be copied stay as they are, a hole becomes undefined', function() {
            let v = { a: { b: [1] } }
            let r = cloneRows(v)
            assert.deepEqual(r, v)
            assert.notEqual(r.a.b, v.a.b)
            let f = () => 1
            let e = new Error('e')
            let rs = cloneRows([f, e, , null]) // eslint-disable-line no-sparse-arrays
            assert.equal(rs[0], f)
            assert.equal(rs[1], e)
            assert.deepEqual(rs.slice(2), [undefined, null])
        })

        it('typed arrays of every kind are copied, at any depth', function() {
            let kinds = [Int8Array, Uint8Array, Uint8ClampedArray, Int16Array, Uint16Array, Int32Array, Uint32Array, Float32Array, Float64Array, BigInt64Array, BigUint64Array, ...(globalThis.Float16Array ? [globalThis.Float16Array] : [])]
            for (let C of kinds) {
                let one = C.name.startsWith('Big') ? 1n : 1
                let v = new C(3).fill(one).subarray(1)
                for (let r of [cloneRows([{ f: v }])[0].f, cloneRows({ f: v }).f, cloneRows([{ a: [new Map([['k', v]])] }])[0].a[0].get('k')]) {
                    assert.deepEqual(r, v)
                    assert.equal(r.constructor, C)
                    assert.notEqual(r.buffer, v.buffer, C.name)
                }
            }
        })

        it('a SharedArrayBuffer is copied, at any depth', function() {
            let v = new SharedArrayBuffer(3)
            new Uint8Array(v).set([1, 2, 3])
            for (let r of [cloneRows([{ f: v }])[0].f, cloneRows({ f: v }).f, cloneRows([{ a: [new Map([['k', v]])] }])[0].a[0].get('k')]) {
                assert.ok(r instanceof SharedArrayBuffer)
                assert.notEqual(r, v)
                assert.deepEqual([...new Uint8Array(r)], [1, 2, 3])
            }
            assert.equal(cloneRows([{ f: new SharedArrayBuffer(0) }])[0].f.byteLength, 0)
        })

        it('unreadable values throw', function() {
            for (let v of [revoked(), [revoked()], [{ a: revoked() }], { a: revoked() }]) {
                assert.throws(() => cloneRows(v))
            }
        })

    })


    describe('dropUndefined', function() {

        it('leaves out keys whose value is undefined at any depth, keeps the order of the others, does not change the input', function() {
            let make = () => ({ z: 1, a: undefined, m: { x: undefined, y: { p: undefined } }, b: null, l: [{ k: undefined, m: 2 }] })
            let v = make()
            let r = dropUndefined(v)
            assert.deepEqual(r, { z: 1, m: { y: {} }, b: null, l: [{ m: 2 }] })
            assert.deepEqual(Object.keys(r), ['z', 'm', 'b', 'l'])
            assert.deepEqual(v, make())
        })

        it('undefined elements and holes of an array become null at the same position', function() {
            let r = dropUndefined([1, undefined, , [undefined], 0, NaN]) // eslint-disable-line no-sparse-arrays
            assert.deepEqual(r, [1, null, null, [null], 0, NaN])
            assert.equal(1 in r && 2 in r, true)
            assert.deepEqual(dropUndefined(new Array(2)), [null, null])
        })

        it('a Map leaves out the entry, a Set turns the element into null', function() {
            let m = new Map([['x', undefined], ['y', { k: undefined }], [undefined, 1]])
            assert.deepEqual(dropUndefined({ m }), { m: new Map([['y', {}], [undefined, 1]]) })
            assert.equal(m.size, 3)
            assert.deepEqual(dropUndefined(new Set([1, undefined, { k: undefined }])), new Set([1, null, {}]))
        })

        it('without undefined the same reference comes back, also for the parts that did not change', function() {
            let keep = { a: [1, null, NaN, -0], m: new Map([[1, 2]]), s: new Set([1]), d: new Date(5), u: new Uint8Array(2), e: {}, l: [] }
            assert.equal(dropUndefined(keep), keep)
            let r = dropUndefined({ keep, x: undefined })
            assert.equal(r.keep, keep)
            for (let v of [undefined, null, 0, 'x', true, Symbol.iterator, 1n]) {
                assert.equal(dropUndefined(v), v)
            }
        })

        it('built-in values are taken as a whole, also when they carry extra keys', function() {
            for (let v of [new Date(5), /a/g, new Error('e'), new Uint8Array(3), Buffer.from('ab'), new ArrayBuffer(2), Object('s'), Object(1)]) {
                v.extra = undefined
                assert.equal(dropUndefined({ v, x: undefined }).v, v)
            }
            class M extends Map {}
            let m = new M([['x', undefined]])
            assert.equal(dropUndefined({ m, x: undefined }).m, m)
        })

        it('a class instance keeps its prototype, setters and read-only properties of the prototype do not interfere', function() {
            let n = 0
            class A {
                constructor() {
                    Object.defineProperty(this, 'v', { value: 1, writable: true, enumerable: true, configurable: true })
                    this.x = undefined
                }

                get v() {
                    return 0
                }

                set v(value) {
                    n++
                }
            }
            let r = dropUndefined(new A())
            assert.ok(r instanceof A)
            assert.deepEqual(Object.entries(r), [['v', 1]])
            assert.equal(n, 0)
            let o = dropUndefined(Object.assign(Object.create(null), { a: undefined, b: 1 }))
            assert.equal(Object.getPrototypeOf(o), null)
            assert.deepEqual(Object.keys(o), ['b'])
            class T {
                constructor() {
                    this.x = undefined
                    this.y = 1
                }

                get [Symbol.toStringTag]() {
                    return 'T'
                }
            }
            assert.deepEqual(Object.keys(dropUndefined(new T())), ['y'])
        })

        it('a class instance with toJSON is left as it is, a plain object with a field of that name is not', function() {
            class J {
                constructor() {
                    this.x = undefined
                }

                toJSON() {
                    return { x: 1 }
                }
            }
            let j = new J()
            assert.equal(dropUndefined({ j, x: undefined }).j, j)
            assert.deepEqual(dropUndefined({ toJSON: 'text', x: undefined }), { toJSON: 'text' })
            class H {
                constructor() {
                    this.x = undefined
                }

                get toJSON() {
                    throw new Error('TRAP')
                }
            }
            let hostile = new H()
            assert.equal(dropUndefined({ hostile, x: undefined }).hostile, hostile)
        })

        it('an own key __proto__ stays an own key', function() {
            let r = dropUndefined(JSON.parse('{"__proto__":{"a":1},"b":2}', (k, v) => (v === 2 ? undefined : v)))
            assert.deepEqual(Object.keys(r), ['__proto__'])
            let v = Object.defineProperty({ x: undefined }, '__proto__', { value: { a: undefined }, writable: true, enumerable: true, configurable: true })
            r = dropUndefined(v)
            assert.deepEqual(Object.getOwnPropertyDescriptor(r, '__proto__').value, {})
            assert.equal(Object.getPrototypeOf(r), Object.prototype)
        })

        it('a cycle stays a cycle, a value used in several places is handled once', function() {
            let v = { x: undefined, a: 1 }
            v.self = v
            let r = dropUndefined(v)
            assert.equal('x' in r, false)
            assert.throws(() => JSON.stringify(r), /circular/)
            let sub = { x: undefined, y: 1 }
            r = dropUndefined({ a: sub, b: [sub] })
            assert.equal(r.a, r.b[0])
            assert.deepEqual(r.a, { y: 1 })
            //每層引用下層兩次, 逐次展開者為2^60次
            let deep = { x: undefined }
            for (let i = 0; i < 60; i++) {
                deep = { l: deep, r: deep }
            }
            r = dropUndefined(deep)
            assert.equal(r.l, r.r)
        })

    })

})
