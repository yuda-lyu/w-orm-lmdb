import assert from 'assert/strict'
import fs from 'fs'
import path from 'path'
import WOrm from '../src/WOrmLmdb.mjs'


//rulebook R-FILEKEY-01: 同一行程內任一實例對同一資料表之寫入, 皆使各實例之快取(opt.useCache)失效, 不論資料夾以何種寫法給予
//寫入之序列化由LMDB之寫交易保證, 不需本套件之佇列


describe('unit-filekey', function() {
    let root = './test/_tmp/filekey'
    let isWin = process.platform === 'win32'
    let n = 0
    let wos = []

    before(function() {
        fs.rmSync(root, { recursive: true, force: true })
        fs.mkdirSync(root, { recursive: true })
    })
    after(async function() {
        for (let wo of wos) {
            await wo.close()
        }
        fs.rmSync(root, { recursive: true, force: true })
    })

    let mkDir = () => {
        n++
        let fd = `${root}/d${n}`
        fs.mkdirSync(fd)
        return fd
    }
    let mk = (opt) => {
        let wo = WOrm({ db: 'worm', cl: 't', ...opt })
        wos.push(wo)
        return wo
    }
    let ids = (rs) => rs.map((v) => v.id).sort()

    //SPELL, 同一資料夾之各種寫法, 第一個為基準
    let SPELL = {
        '相對路徑': (fd) => `${fd}/Db`,
        '絕對路徑': (fd) => path.resolve(fd, 'Db'),
        '含.之路徑': (fd) => `${fd}/./Db`,
        '含..之路徑': (fd) => {
            fs.mkdirSync(`${fd}/x`, { recursive: true }) //Windows以外之平台, 中間之資料夾須存在
            return `${fd}/x/../Db`
        },
        '連續之分隔字元': (fd) => `${fd}//Db`,
        '經目錄連結': (fd) => {
            let link = `${fd}-link`
            fs.symlinkSync(path.resolve(fd), link, 'junction')
            return `${link}/Db`
        },
    }
    if (isWin) {
        SPELL['大小寫不同'] = (fd) => `${fd.toUpperCase()}/dB`
        SPELL['反斜線'] = (fd) => path.normalize(`${fd}/Db`)
    }
    else {
        //目錄連結之後接..者, 由系統解析為連結目標之上層; Windows則先以字面消去, 指連結所在之資料夾
        SPELL['目錄連結之後接..'] = (fd) => {
            fs.mkdirSync(`${fd}/sub`, { recursive: true })
            fs.mkdirSync(`${fd}-lk`, { recursive: true })
            fs.symlinkSync(path.resolve(fd, 'sub'), `${fd}-lk/k`)
            return `${fd}-lk/k/../Db`
        }
    }

    for (let [name, spell] of Object.entries(SPELL)) {
        it(`${name}: 兩實例併發寫入不遺失, 且使彼此之快取失效`, async function() {
            let fd = mkDir()
            let a = mk({ url: SPELL['相對路徑'](fd), useCache: true })
            let b = mk({ url: spell(fd), useCache: true })
            assert.deepEqual(await a.select(), [])
            assert.deepEqual(await b.select(), [])
            let want = []
            let pms = []
            for (let i = 0; i < 6; i++) {
                pms.push(a.insert({ id: `a${i}` }), b.insert({ id: `b${i}` }))
                want.push(`a${i}`, `b${i}`)
            }
            await Promise.all(pms)
            want.sort()
            assert.deepEqual(ids(await a.select()), want)
            assert.deepEqual(ids(await b.select()), want)
            await b.delAll()
            assert.deepEqual(await a.select(), [])
            await a.insert({ id: 'z' })
            assert.deepEqual(await b.select(), [{ id: 'z' }])
        })
    }

    let OPS = {
        'insert': (wo) => wo.insert({ id: 'n1' }),
        'insertBulk': (wo) => wo.insertBulk([{ id: 'n1' }]),
        'save(更新)': (wo) => wo.save({ id: 'k0', v: 2 }),
        'save(插入)': (wo) => wo.save({ id: 'n1' }),
        'save(merge:false)': (wo) => wo.save({ id: 'k0' }, { merge: false }),
        'del': (wo) => wo.del({ id: 'k0' }),
        'delAll': (wo) => wo.delAll({ id: 'k1' }),
    }
    for (let [name, op] of Object.entries(OPS)) {
        it(`${name}: 由未用快取、用快取與自己之實例寫入, 其後之select皆得現行內容`, async function() {
            for (let who of ['other', 'otherCached', 'self']) {
                let url = mkDir()
                let a = mk({ url, useCache: true })
                let b = who === 'self' ? a : mk({ url, useCache: who === 'otherCached' })
                let c = mk({ url })
                await a.insert([{ id: 'k0', v: 1 }, { id: 'k1', v: 1 }])
                let before = await a.select()
                await b.select()
                await op(b)
                let now = await c.select()
                assert.notDeepEqual(now, before, who)
                assert.deepEqual(await a.select(), now, who)
                assert.deepEqual(await b.select(), now, who)
            }
        })
    }

    it('於change之監聽者內以另一實例之select讀取, 已得寫入後之內容', async function() {
        let url = mkDir()
        let a = mk({ url, useCache: true })
        let b = mk({ url })
        await a.select()
        let got = null
        b.on('change', () => {
            got = a.select()
        })
        await b.insert({ id: 'k' })
        assert.deepEqual(await got, [{ id: 'k' }])
    })

    it('未寫入時沿用快取; 其他資料表之寫入不使快取失效', async function() {
        let url = mkDir()
        let a = mk({ url, useCache: true })
        let b = mk({ url, cl: 'other' })
        await a.insert({ id: 'k', v: 1 })
        await a.select()

        //以他方直接改寫資料庫(不經本套件)觀察是否沿用快取
        let raw = (await import('lmdb')).open({ path: `${url}/worm/t`, compression: true, useVersions: true })
        try {
            await raw.put('k', { id: 'k', v: 2 })
            await b.insert({ id: 'x' })
            assert.deepEqual(await a.select(), [{ id: 'k', v: 1 }])
            await a.save({ id: 'y' })
            assert.deepEqual(await a.select(), [{ id: 'k', v: 2 }, { id: 'y' }])
        }
        finally {
            await raw.close()
        }
    })

    it('目錄連結之後接..者, 以系統之解析結果判定是否為同一資料夾', async function() {
        let orig = fs.realpathSync.native
        for (let isSame of [true, false]) {
            let fd = mkDir()
            let fd2 = mkDir()
            fs.mkdirSync(`${fd2}/lk`)
            let a = mk({ url: `${fd}/Db`, useCache: true })
            assert.deepEqual(await a.select(), [])

            //以注入重現Windows以外之平台: fd2/lk/.. 由系統解析為fd
            let b = null
            fs.realpathSync.native = (p, ...args) => {
                let s = String(p).replace(/\\/g, '/')
                return isSame && s.includes('/lk/..') ? orig(s.replace(`${fd2}/lk/..`, fd), ...args) : orig(p, ...args)
            }
            try {
                b = mk({ url: `${fd2}/lk/../Db` })
            }
            finally {
                fs.realpathSync.native = orig
            }
            let raw = (await import('lmdb')).open({ path: `${fd}/Db/worm/t`, compression: true, useVersions: true })
            try {
                await raw.put('now', { id: 'now' })
                await b.insert({ id: 'k' })
                assert.deepEqual(ids(await a.select()), isSame ? ['now'] : [])
            }
            finally {
                await raw.close()
            }
        }
    })

    it('取不到真實路徑時以絕對路徑判定: Windows不分大小寫, 其他平台大小寫不同者為不同資料夾', async function() {
        let desc = Object.getOwnPropertyDescriptor(process, 'platform')
        let orig = fs.realpathSync.native
        for (let [platform, name, isSame] of [['win32', 'dB', true], ['linux', 'dB', false], ['linux', './Db', true]]) {
            let fd = mkDir()
            let a = null
            let b = null
            Object.defineProperty(process, 'platform', { ...desc, value: platform })
            fs.realpathSync.native = () => {
                throw Object.assign(new Error('injected realpath failure'), { code: 'EPERM' })
            }
            try {
                a = mk({ url: `${fd}/Db`, useCache: true })
                b = mk({ url: `${fd}/${name}` })
            }
            finally {
                fs.realpathSync.native = orig
                Object.defineProperty(process, 'platform', desc)
            }
            assert.deepEqual(await a.select(), [])
            let raw = (await import('lmdb')).open({ path: `${fd}/Db/worm/t`, compression: true, useVersions: true })
            try {
                await raw.put('now', { id: 'now' })
                await b.insert({ id: 'k' })
                assert.equal(ids(await a.select()).includes('now'), isSame, `${platform} ${name}`)
            }
            finally {
                await raw.close()
            }
        }
    })

    it('大小寫不同者是否為同一資料夾, 以檔案系統為準而不以平台判定; 其餘寫法於各平台皆為同一個', async function() {
        let desc = Object.getOwnPropertyDescriptor(process, 'platform')
        for (let [platform, name, isSame] of [['linux', 'dB', isWin], ['linux', './Db', true], ['win32', 'dB', isWin]]) {
            let fd = mkDir()
            let a = null
            let b = null
            Object.defineProperty(process, 'platform', { ...desc, value: platform })
            try {
                a = mk({ url: `${fd}/Db`, useCache: true })
                b = mk({ url: `${fd}/${name}` })
            }
            finally {
                Object.defineProperty(process, 'platform', desc)
            }
            await a.select()
            await b.insert({ id: 'k' })
            assert.deepEqual(ids(await a.select()), isSame ? ['k'] : [], `${platform} ${name}`)
        }
    })

})
