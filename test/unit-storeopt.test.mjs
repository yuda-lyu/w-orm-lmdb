import assert from 'assert/strict'
import fs from 'fs'
import path from 'path'
import WOrm from '../src/WOrmLmdb.mjs'
import { badVals, badOpts, locNames, runCode, rootOf } from './tools/storeOptCases.mjs'


//決定儲存位置之設定(統一規格T14, 帳本R-STOREOPT-01):
//  規則1 opt.url、opt.db、opt.cl: undefined、null為未給而取預設; 給了而不是有內容之字串者, 建構時同步拋invalid opt.<鍵>: must be a non-empty string
//  規則2 opt本身: undefined、null取全部預設; 給了而不是物件者拋invalid opt: must be an object; 類別實例、無原型物件等照收, 繼承之鍵照讀
//  規則3 先於建立任何檔案與資料夾; 訊息為固定詞彙(逐案比對全文, 故不含輸入值)
//  規則4 不可讀者與含孤立代理字元者之訊息不變; 每鍵只讀一次
//  規則5 其餘鍵給了而型別不符者仍忽略並用預設
//  規則6 opt.url、opt.db、opt.cl之任一段以點結尾者拋invalid opt.<鍵>: must not end with a dot, 段落為.或..者與結尾為空白者照收
//預設位置為相對路徑, 故無效值與取預設之案皆於子行程內執行, 其工作目錄為自建之空夾
describe('storeopt', function() {
    let root = rootOf('storeopt')
    let src = new URL('../src/WOrmLmdb.mjs', import.meta.url).href
    let nDir = 0
    let bad = null

    //mkDir, 每案一個空夾
    let mkDir = () => {
        let d = path.join(root, `c${nDir++}`)
        fs.mkdirSync(d, { recursive: true })
        return d
    }

    //names, 夾內之資料表位置<url>/<db>/<cl>
    let names = (d) => fs.readdirSync(d, { recursive: true, withFileTypes: true })
        .filter((v) => v.name === 'data.mdb')
        .map((v) => path.relative(d, v.parentPath).replaceAll('\\', '/'))
        .sort()

    before(function() {
        fs.rmSync(root, { recursive: true, force: true })
        let d = mkDir()
        bad = runCode(src, d, `r = await tryCases(WOrm, ${JSON.stringify(d)}, { url: './u', db: 'd', cl: 'c' }, ['url', 'db', 'cl'])`)
    })

    after(function() {
        fs.rmSync(root, { recursive: true, force: true })
    })

    for (let key of ['url', 'db', 'cl']) {
        for (let [nm] of badVals) {
            it(`opt.${key} is ${nm}: throws and creates nothing`, function() {
                assert.deepEqual(bad[`opt.${key} is ${nm}`], [`invalid opt.${key}: must be a non-empty string`, []])
            })
        }

        it(`opt.${key} has a lone surrogate: throws and creates nothing`, function() {
            assert.deepEqual(bad[`opt.${key} has a lone surrogate`], [`invalid opt.${key}: string contains lone surrogate`, []])
        })

        it(`opt.${key} has a NUL: not refused here, left to the file system`, async function() {
            let msg = ''
            try {
                let wo = WOrm({ url: path.join(mkDir(), 'u'), db: 'd', cl: 'c', [key]: path.join(mkDir(), 'a\u0000b') })
                await wo.close?.()
            }
            catch (err) {
                msg = err.message
            }
            assert.ok(!msg.startsWith('invalid opt'), msg)
        })

        it(`opt.${key} of whitespace only is used as given`, async function() {
            let d = mkDir()
            let loc = { url: 'u', db: 'd', cl: 'c', [key]: ' ' }
            await WOrm({ ...loc, url: path.join(d, loc.url) }).close()
            assert.deepEqual(names(d), [`${loc.url}/${loc.db}/${loc.cl}`])
        })

        it(`opt.${key} is read once`, async function() {
            let loc = { url: path.join(mkDir(), 'u'), db: 'd', cl: 'c' }
            let v = loc[key]
            let n = 0
            Object.defineProperty(loc, key, {
                get: () => {
                    n++
                    return v
                }
            })
            await WOrm(loc).close()
            assert.equal(n, 1)
        })
    }

    for (let key of ['url', 'db', 'cl']) {
        for (let [v, isBad] of locNames) {
            let nm = `opt.${key} is ${JSON.stringify(v)}`
            if (isBad) {
                it(`${nm}: throws and creates nothing`, function() {
                    assert.deepEqual(bad[nm], [`invalid opt.${key}: must not end with a dot`, []])
                })
                continue
            }
            it(`${nm}: accepted`, function() {
                assert.equal(bad[nm][0], 'constructed')
            })
        }
    }

    for (let [nm] of badOpts) {
        it(`opt is ${nm}: throws and creates nothing`, function() {
            assert.deepEqual(bad[`opt is ${nm}`], ['invalid opt: must be an object', []])
        })
    }

    it('opt is a revoked Proxy of a function: still reported as unreadable', function() {
        let { proxy, revoke } = Proxy.revocable(() => {}, {})
        revoke()
        assert.throws(() => WOrm(proxy), (err) => err.message === 'invalid opt: must be a readable value')
    })

    //照收之物件, 其url、db、cl皆須採用
    class Cfg {
        constructor(url) {
            this.u = url
        }

        get url() {
            return this.u
        }

        get db() {
            return 'd'
        }

        get cl() {
            return 'c'
        }
    }
    class Tagged extends Cfg {
        get [Symbol.toStringTag]() {
            return 'Tagged'
        }
    }
    for (let [nm, mk] of [
        ['plain object', (o) => o],
        ['object without prototype', (o) => Object.assign(Object.create(null), o)],
        ['object inheriting the keys', (o) => Object.create(o)],
        ['class instance with getters', (o) => new Cfg(o.url)],
        ['class instance with its own tag', (o) => new Tagged(o.url)],
        ['Proxy of a plain object', (o) => new Proxy(o, {})],
        ['module namespace', (o) => import(`data:text/javascript,${encodeURIComponent(`export let url = ${JSON.stringify(o.url)}, db = 'd', cl = 'c'`)}`)],
        ['object whose tag cannot be read', (o) => Object.defineProperty(o, Symbol.toStringTag, {
            get() {
                throw new Error('a')
            }
        })],
    ]) {
        it(`opt is a ${nm}: its url, db and cl are used`, async function() {
            let d = mkDir()
            await WOrm(await mk({ url: path.join(d, 'u'), db: 'd', cl: 'c' })).close()
            assert.deepEqual(names(d), ['u/d/c'])
        })
    }

    //run, 於子行程以工作目錄為空夾逐一建構, 回傳夾內之資料表位置
    let run = (code) => {
        let d = mkDir()
        runCode(src, d, `
            for (let args of ${code}) {
                await WOrm(...args).close()
            }`)
        return names(d)
    }

    it('undefined and null are not given: the defaults are used', function() {
        assert.deepEqual(run('[[], [undefined], [null], [{}], [{ url: undefined, db: undefined, cl: undefined }], [{ url: null, db: null, cl: null }]]'), ['_db/worm/test'])
        assert.deepEqual(run('[[{ db: "d", cl: "c" }], [{ url: "./u", cl: "c", db: null }], [{ url: "./u", db: "d", cl: undefined }]]'), ['_db/d/c', 'u/d/test', 'u/worm/c'])
    })

    it('opt.url is relative to the current folder of a drive (C:./k): accepted', function() {
        let isWin = process.platform === 'win32'
        let pre = isWin ? process.cwd().slice(0, 2) : 'c:'
        assert.deepEqual(run(`[[{ url: '${pre}./k', db: 'd', cl: 'c' }]]`), [`${isWin ? '' : 'c:./'}k/d/c`])
    })

    it('other options of a wrong type are still ignored', async function() {
        let wo = WOrm({ url: path.join(mkDir(), 'u'), db: 'd', cl: 'c', useCache: 'yes', autoGenPk: 0, logDetail: 1, funLog: 'f' })
        let r = await wo.insert({ v: 1 })
        await wo.close()
        assert.deepEqual(r, { n: 1, nInserted: 1, ok: 1 })
    })

})
