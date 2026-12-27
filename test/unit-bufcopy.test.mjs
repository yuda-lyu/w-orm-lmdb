import assert from 'assert/strict'
import fs from 'fs'
import path from 'path'
import { spawnSync } from 'child_process'


//位元組值與呼叫端、快取不共用記憶體(帳本R-VIEWBYTES-01規則3), 於打包後之dist亦然:
//打包後之lodash得見exports與module, 其cloneDeep即改以buffer.slice()複製Buffer而與原值共用記憶體, 直接使用src時則不共用;
//於子行程造出相同條件, 並以cloneDeep之結果證明條件成立. 直接使用src之條件(packed為false)一併驗證
describe('bufcopy', function() {
    let root = './test/_tmp/bufcopy'

    before(function() {
        fs.rmSync(root, { recursive: true, force: true })
    })

    after(function() {
        fs.rmSync(root, { recursive: true, force: true })
    })

    //run, 於子行程執行code, 其最後一式之值以JSON回傳
    let run = (packed, name, code) => {
        let s = `
            if (${packed}) {
                globalThis.exports = {}
                globalThis.module = { exports: globalThis.exports }
            }
            let { default: cloneDeep } = await import('lodash-es/cloneDeep.js')
            let { default: WOrm } = await import(process.argv[1])
            let isShared = (() => {
                let b = Buffer.alloc(4, 1)
                let c = cloneDeep({ b }).b
                b.fill(0)
                return c[0] === 0
            })()
            let mk = (opt = {}) => WOrm({ url: process.argv[2], db: 'worm', cl: 't', ...opt })
            let hex = (v) => Buffer.from(v.buffer ?? v, v.byteOffset ?? 0, v.byteLength).toString('hex')
            let r = []
            ${code}
            console.log(JSON.stringify([isShared, r]))`
        let q = spawnSync(process.execPath, ['--input-type=module', '-e', s, new URL('../src/WOrmLmdb.mjs', import.meta.url).href, path.resolve(root, `${name}-${packed}`)], { encoding: 'utf8', timeout: 60000, windowsHide: true })
        assert.equal(q.stderr, '')
        return JSON.parse(q.stdout)
    }

    for (let packed of [false, true]) {
        let nm = packed ? 'packed' : 'src'

        it(`${nm}: changing the bytes after the call does not change what is stored`, function() {
            let r = run(packed, 'in', `
                let wo = mk()
                await wo.insert({ id: 'd', v: 0 })
                for (let [fn, id, opt] of [['insert', 'a'], ['insertBulk', 'b'], ['save', 'c'], ['save', 'd'], ['save', 'd', { merge: false }]]) {
                    let vs = [Buffer.alloc(4, 1), new Uint8Array(4).fill(1), new DataView(new ArrayBuffer(4)), new SharedArrayBuffer(4), new BigInt64Array(1), Buffer.alloc(4, 1)]
                    let p = wo[fn]({ id, x: vs.slice(0, 5), m: new Map([['k', vs[5]]]), k: fn + id + JSON.stringify(opt) }, opt)
                    vs.forEach((v) => new Uint8Array(v.buffer ?? v, v.byteOffset ?? 0, v.byteLength).fill(9))
                    await p
                    let g = await wo.selectByPk(id)
                    r.push([...g.x, g.m.get?.('k') ?? g.m.k].map(hex).join())
                }
                await wo.close()`)
            assert.deepEqual(r, [packed, Array(5).fill('01010101,01010101,00000000,00000000,0000000000000000,01010101')])
        })

        it(`${nm}: with useCache, changing the bytes of a returned row does not change later results`, function() {
            let r = run(packed, 'out', `
                let wo = mk({ useCache: true })
                await wo.insert({ id: 'a', b: Buffer.alloc(4, 1), o: { b: Buffer.alloc(4, 2) } })
                for (let i = 0; i < 3; i++) {
                    let [g] = await wo.select()
                    r.push(hex(g.b) + ',' + hex(g.o.b))
                    g.b.fill(9)
                    g.o.b.fill(9)
                }
                await wo.close()`)
            assert.deepEqual(r, [packed, Array(3).fill('01010101,02020202')])
        })
    }

})
