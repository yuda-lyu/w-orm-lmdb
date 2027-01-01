import assert from 'assert'
import fs from 'fs'
import path from 'path'
import crypto from 'crypto'
import { fork, spawnSync } from 'child_process'
import w from 'wsemi'
import { open } from 'lmdb'
import WOrm from '../src/WOrmLmdb.mjs'


//一致性備份(w-orm-lmdb專屬擴充, 規則見src/WOrmLmdb.mjs之backup JSDoc、README與帳本R-BACKUP-01; 來源: Gitea issue #11)
//備份以lmdb-js之backup(mdb_env_copy)於讀交易下產生某一提交點之快照; 本檔驗證: 一致性(同程序與另一程序寫入中)、還原後逐筆相同、
//目標自建與只產出data.mdb、目標路徑之安全(不覆蓋非空目錄)、字串良構、錯誤路徑、備份進行中close()不崩潰
describe('backup', function() {
    let root = './test/_tmp/backup'

    //msgOf, 取reject值之訊息
    let msgOf = (err) => (err instanceof Error ? err.message : String(err))

    //移入data.mdb與移除暫存子資料夾失敗之reject訊息(wsemi檔案函數之失敗以chkFsResult轉為固定詞彙, R-PATHIN-01規則3; 不帶路徑與原錯誤之文字)
    let MSG_MOVE = 'can not backup, failed to move data.mdb into the target folder'
    let MSG_RM = 'can not backup, failed to remove the temp folder of the backup'

    //isRefuseWinName, 安裝之wsemi是否已於寫入時拒絕Windows保留裝置名與結尾空白之名稱(1.9.128起)
    let isRefuseWinName = (() => {
        let v = JSON.parse(fs.readFileSync('./node_modules/wsemi/package.json', 'utf8')).version.split('.').map(Number)
        return v[0] !== 1 ? v[0] > 1 : v[1] !== 9 ? v[1] > 9 : v[2] >= 128
    })()

    let seq = 0

    //mkWo, 建立來源資料表之實例(每案獨立資料夾)
    let mkWo = (extraOpt = {}) => {
        seq++
        return WOrm({ url: `${root}/src${seq}`, db: 'worm', cl: 't', ...extraOpt })
    }

    //tdir, 每案獨立之備份目標資料夾(不預先建立)
    let tdir = (name = 'tar') => {
        seq++
        return `${root}/${name}${seq}`
    }

    //rowsOf, 全部數據依id排序
    let rowsOf = async(wo) => (await wo.select()).sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0))

    //restore, 還原: 將data.mdb置於資料表資料夾(url/db/cl)內, 以WOrmLmdb開啟
    let restore = (fpData) => {
        seq++
        let url = `${root}/restore${seq}`
        let dir = path.join(url, 'worm', 't')
        fs.mkdirSync(dir, { recursive: true })
        fs.copyFileSync(fpData, path.join(dir, 'data.mdb'))
        let wr = WOrm({ url, db: 'worm', cl: 't' })
        wr.dirUrl = url
        return wr
    }

    //sha, 檔案之雜湊
    let sha = (fp) => crypto.createHash('sha256').update(fs.readFileSync(fp)).digest('hex')

    //observe, 記錄error與change事件
    let observe = (wo) => {
        let evs = []
        wo.on('error', (mode, data, err) => evs.push({ t: 'error', mode, data, err }))
        wo.on('change', (mode) => evs.push({ t: 'change', mode }))
        return evs
    }

    //shortOf, 取Windows之8.3短名(cmd之%~sf, 以/u輸出UTF-16LE, 避免非ASCII資料夾名被代碼頁解壞); 取不到回''
    let shortOf = (p) => {
        let r = spawnSync('cmd.exe', ['/d', '/u', '/s', '/c', `"for %A in ("${p}") do @echo %~sfA"`], { windowsHide: true, windowsVerbatimArguments: true, timeout: 10000 })
        return r.stdout ? r.stdout.toString('utf16le').trim() : ''
    }

    //volumeOf, 取磁碟機根之磁碟區路徑(\\?\Volume{...}\, mountvol <根> /L, 不需系統管理員); 取不到回''
    let volumeOf = (p) => {
        let r = spawnSync('mountvol.exe', [`${p.slice(0, 2)}\\`, '/L'], { windowsHide: true, timeout: 10000 })
        let m = /\\\\\?\\Volume\{[0-9a-fA-F-]+\}\\/.exec(r.stdout ? r.stdout.toString('latin1') : '')
        return m ? m[0] : ''
    }

    //uncOf, 磁碟機路徑之本機回送UNC寫法(管理分享)
    let uncOf = (p) => `\\\\localhost\\${p[0].toLowerCase()}$${p.slice(2)}`

    //guardSame, 呼叫backup前核對別名所指與夾具為同一資料夾(檔案識別ino相同), 避免別名解錯而寫到夾具以外
    let guardSame = (alias, expected) => assert.strict.equal(fs.statSync(alias, { bigint: true }).ino, fs.statSync(expected, { bigint: true }).ino, 'alias should refer to the fixture folder')

    //withSrcLong, 每案獨立之夾具: 來源資料表(2筆, 資料夾名超過8字元使8.3短名異於長名, storage為其資料表資料夾之絕對路徑)與資料表外之資料夾outside
    let withSrcLong = async(fn) => {
        seq++
        let base = path.resolve(`${root}/aliasCaseFolder${seq}`)
        let url = path.join(base, 'sourceUrlFolderName')
        let wo = WOrm({ url, db: 'databaseFolderName', cl: 'tableFolderName' })
        try {
            await wo.insertBulk(sample(2))
            let storage = path.join(url, 'databaseFolderName', 'tableFolderName')
            let outside = path.join(base, 'outsideFolderName')
            fs.mkdirSync(outside)
            let evs = observe(wo)
            await fn({ wo, base, storage, outside, evs })
        }
        finally {
            await wo.close()
        }
    }

    //sample,具代表性之數據(中文、emoji、U+FFFD、巢狀、陣列、Date、數字、布林、null)
    let sample = (n) => {
        let rs = []
        for (let i = 0; i < n; i++) {
            rs.push({
                id: `id-${i}`,
                name: `名稱${i}`,
                emoji: `a\u{1F600}${i}`,
                fffd: `x�${i}`,
                nested: { a: { b: [i, `s${i}`, { c: true }] } },
                tags: ['t1', `t${i}`],
                d: new Date(Date.UTC(2026, 9, 20, 0, 0, i)),
                num: i * 1.5,
                flag: i % 2 === 0,
                nul: null,
            })
        }
        return rs
    }

    //chkPrefix, 一致性: 備份中之批資料(id為b<n>-<i>, 每批nPer筆、批號n由0起連續)須為[批0至批m-1各完整]之前綴(提交點之快照)
    let chkPrefix = (rows, nPer, minBatch = 1) => {
        let kp = new Map()
        for (let r of rows) {
            let m = /^b(\d+)-(\d+)$/.exec(r.id)
            assert.strict.ok(m, `unexpected id ${r.id}`)
            let n = Number(m[1])
            if (!kp.has(n)) {
                kp.set(n, new Set())
            }
            kp.get(n).add(Number(m[2]))
            assert.strict.equal(r.n, n)
        }
        let ns = [...kp.keys()].sort((a, b) => a - b)
        assert.strict.ok(ns.length >= minBatch, `batches ${ns.length} < ${minBatch}`)
        ns.forEach((n, i) => {
            assert.strict.equal(n, i, `batch numbers should be consecutive from 0 but got ${n} at ${i}`)
            assert.strict.equal(kp.get(n).size, nPer, `batch ${n} should be complete`)
        })
        return ns.length
    }

    //mkWriter, 同程序之持續寫入者(以wo.insertBulk, 每批nPer筆、批號n由0起連續, 故任一提交點之資料必為[批0至批m-1各完整]之前綴):
    //nIssued為已發出之批數(下一批之批號), nBatch為已提交之批數(批依序發出與提交, 故批號小於nBatch者皆已提交);
    //每批提交即通知等候者(以事件同步, 不以延時偵測), 寫入失敗則等候者reject; stop設為true後於下一批前結束, pm於結束時resolve(寫入錯誤記於err)
    let mkWriter = (wo, nPer) => {
        let pad = 'x'.repeat(2000)
        let st = { nIssued: 0, nBatch: 0, stop: false, err: null, pm: null, waitFor: null }
        let waiters = []
        let notify = () => {
            for (let x of waiters.slice()) {
                if (st.err !== null) {
                    waiters.splice(waiters.indexOf(x), 1)
                    x.reject(st.err)
                }
                else if (x.pred()) {
                    waiters.splice(waiters.indexOf(x), 1)
                    x.resolve()
                }
            }
        }
        st.waitFor = (pred) => new Promise((resolve, reject) => {
            if (st.err !== null) {
                reject(st.err)
            }
            else if (pred()) {
                resolve()
            }
            else {
                waiters.push({ pred, resolve, reject })
            }
        })
        st.pm = (async() => {
            try {
                for (;;) {
                    if (st.stop) {
                        break
                    }
                    let n = st.nIssued++
                    let docs = []
                    for (let i = 0; i < nPer; i++) {
                        docs.push({ id: `b${n}-${i}`, n, i, pad })
                    }
                    await wo.insertBulk(docs)
                    st.nBatch++
                    notify()
                    await new Promise((resolve) => setImmediate(resolve))
                }
            }
            catch (err) {
                st.err = err
                notify()
            }
        })()
        return st
    }

    before(function() {
        w.fsDeleteFolder(root)
        fs.mkdirSync(root, { recursive: true })
    })

    after(function() {
        w.fsDeleteFolder(root)
        assert.strict.ok(!fs.existsSync(root), 'test folder should be removed')
    })

    describe('基本功能', function() {
        it('目標(含上層)不存在時自建, 完成後目標內只有data.mdb, 回傳{ok,fpData,size,compact}, 且不發出任何事件', async function() {
            let wo = mkWo()
            try {
                await wo.insertBulk(sample(300))
                let evs = observe(wo)
                let t = `${tdir('a')}/x/y`
                let r = await wo.backup(t)
                assert.strict.equal(r.ok, 1)
                assert.strict.equal(r.compact, true)
                assert.strict.equal(r.fpData, path.resolve(t, 'data.mdb'))
                assert.strict.equal(r.size, fs.statSync(r.fpData).size)
                assert.strict.ok(r.size > 0)
                assert.strict.deepStrictEqual(fs.readdirSync(t), ['data.mdb'])
                assert.strict.deepStrictEqual(evs, [])
            }
            finally {
                await wo.close()
            }
        })

        it('還原後逐筆相同: 以WOrmLmdb開啟還原之資料表, select與逐筆selectByPk皆與來源相同', async function() {
            let wo = mkWo()
            try {
                await wo.insertBulk(sample(300))
                let t = tdir()
                let r = await wo.backup(t)
                let rs = await rowsOf(wo)
                assert.strict.equal(rs.length, 300)
                let wr = restore(r.fpData)
                try {
                    assert.strict.deepStrictEqual(await rowsOf(wr), rs)
                    for (let x of rs) {
                        assert.strict.deepStrictEqual(await wr.selectByPk(x.id), x)
                    }
                }
                finally {
                    await wr.close()
                }

                //直接以lmdb開啟備份資料夾(唯讀)亦同
                let raw = open({ path: path.resolve(t), compression: true, useVersions: true, readOnly: true })
                try {
                    let n = 0
                    for (let kv of raw.getRange()) {
                        n++
                        assert.strict.deepStrictEqual(kv.value, rs.find((v) => v.id === kv.key))
                    }
                    assert.strict.equal(n, 300)
                }
                finally {
                    await raw.close()
                }
            }
            finally {
                await wo.close()
            }
        })

        it('備份不改變來源且實例照常可用: 備份後來源數據不變, 其後之insert、select、備份皆正常', async function() {
            let wo = mkWo()
            try {
                await wo.insertBulk(sample(50))
                let before = await rowsOf(wo)
                await wo.backup(tdir())
                assert.strict.deepStrictEqual(await rowsOf(wo), before)
                await wo.insert({ id: 'later', name: 'later' })
                assert.strict.equal((await wo.select()).length, 51)
                let r2 = await wo.backup(tdir())
                let wr = restore(r2.fpData)
                try {
                    assert.strict.equal((await wr.select()).length, 51)
                }
                finally {
                    await wr.close()
                }
            }
            finally {
                await wo.close()
            }
        })

        it('空資料表可備份, 還原後亦為空', async function() {
            let wo = mkWo()
            try {
                let r = await wo.backup(tdir())
                assert.strict.deepStrictEqual(fs.readdirSync(path.dirname(r.fpData)), ['data.mdb'])
                let wr = restore(r.fpData)
                try {
                    assert.strict.deepStrictEqual(await wr.select(), [])
                }
                finally {
                    await wr.close()
                }
            }
            finally {
                await wo.close()
            }
        })

        it('option.compact: 預設與僅布林true壓實, false不壓實(碎片多時較大); 非布林值視同預設', async function() {
            let wo = mkWo()
            try {
                //製造碎片: 寫入大量後刪除大部分
                let docs = []
                for (let i = 0; i < 3000; i++) {
                    docs.push({ id: `k${i}`, name: 'z'.repeat(1500), i })
                }
                await wo.insertBulk(docs)
                await wo.delAll({ i: { $gte: 100 } })
                let rs = await rowsOf(wo)
                assert.strict.equal(rs.length, 100)
                let rDef = await wo.backup(tdir())
                let rTrue = await wo.backup(tdir(), { compact: true })
                let rFalse = await wo.backup(tdir(), { compact: false })
                let rStr = await wo.backup(tdir(), { compact: 'false' })
                assert.strict.equal(rDef.compact, true)
                assert.strict.equal(rTrue.compact, true)
                assert.strict.equal(rFalse.compact, false)
                assert.strict.equal(rStr.compact, true)
                assert.strict.equal(rDef.size, rTrue.size)
                assert.strict.equal(rStr.size, rTrue.size)
                assert.strict.ok(rFalse.size > rTrue.size, `non-compact ${rFalse.size} should be larger than compact ${rTrue.size}`)

                //兩者還原後皆逐筆相同
                for (let r of [rTrue, rFalse]) {
                    let wr = restore(r.fpData)
                    try {
                        assert.strict.deepStrictEqual(await rowsOf(wr), rs)
                    }
                    finally {
                        await wr.close()
                    }
                }
            }
            finally {
                await wo.close()
            }
        })

        it('[修前紅] 以相對路徑建構後改變工作目錄: 來源仍為建構當下所指之資料夾, 其內者拒絕, 他處之同名資料夾照常備份', async function() {
            let cwd = process.cwd()
            let wo = mkWo()
            let src = path.resolve(`${root}/src${seq}/worm/t`)
            let other = path.resolve(tdir('cwd'))
            try {
                await wo.insertBulk(sample(20))
                fs.mkdirSync(other, { recursive: true })
                process.chdir(other)
                await assert.rejects(() => wo.backup(path.join(src, 'sub')), (err) => msgOf(err) === 'can not backup by target inside the source table folder')
                await assert.rejects(() => wo.backup(src), (err) => msgOf(err) === 'can not backup by target inside the source table folder')
                assert.strict.deepStrictEqual(fs.readdirSync(src).sort(), ['data.mdb', 'lock.mdb'])

                //以現行工作目錄解析建構時之相對路徑, 所得者為另一處
                let same = path.join(other, path.relative(cwd, src), 'sub')
                let r = await wo.backup(same)
                assert.strict.equal(r.fpData, path.join(same, 'data.mdb'))
            }
            finally {
                process.chdir(cwd)
                await wo.close()
            }
        })

        it('相對路徑與含中文、emoji之資料夾名皆可', async function() {
            let wo = mkWo()
            try {
                await wo.insertBulk(sample(20))
                seq++
                let t = `${root}/備份-\u{1F600}-${seq}`
                let r = await wo.backup(t)
                assert.strict.equal(path.isAbsolute(r.fpData), true)
                assert.strict.deepStrictEqual(fs.readdirSync(t), ['data.mdb'])
                let wr = restore(r.fpData)
                try {
                    assert.strict.equal((await wr.select()).length, 20)
                }
                finally {
                    await wr.close()
                }
            }
            finally {
                await wo.close()
            }
        })
    })

    describe('目標路徑之安全', function() {
        it('目標為已存在之空資料夾: 可備份, 資料夾沿用', async function() {
            let wo = mkWo()
            try {
                await wo.insertBulk(sample(10))
                let t = tdir()
                fs.mkdirSync(t, { recursive: true })
                let r = await wo.backup(t)
                assert.strict.equal(r.ok, 1)
                assert.strict.deepStrictEqual(fs.readdirSync(t), ['data.mdb'])
            }
            finally {
                await wo.close()
            }
        })

        it('目標為已存在之非空資料夾: 整批reject, 不覆蓋、不寫入任何東西, 先發出一次error事件', async function() {
            let wo = mkWo()
            try {
                await wo.insertBulk(sample(10))
                let evs = observe(wo)
                let t = tdir()
                fs.mkdirSync(t, { recursive: true })
                fs.writeFileSync(path.join(t, 'keep.txt'), 'important')

                //預先檢核即拒收: 不做任何複製工作, 連暫存子資料夾都不建立(記錄fs.mkdirSync之路徑)
                let origMkdir = fs.mkdirSync
                let made = []
                fs.mkdirSync = (p, o) => {
                    made.push(String(p))
                    return origMkdir(p, o)
                }
                let rej = null
                try {
                    await wo.backup(t)
                }
                catch (err) {
                    rej = err
                }
                finally {
                    fs.mkdirSync = origMkdir
                }
                assert.strict.deepStrictEqual(made.filter((v) => /\.backup-/.test(v)), [], 'no temp folder should be created for a non-empty target')
                assert.strict.ok(rej instanceof Error)
                assert.strict.equal(rej.message, 'can not backup by target folder which is not empty')
                assert.strict.deepStrictEqual(fs.readdirSync(t), ['keep.txt'])
                assert.strict.equal(fs.readFileSync(path.join(t, 'keep.txt'), 'utf8'), 'important')
                assert.strict.deepStrictEqual(evs, [{ t: 'error', mode: 'backup', data: null, err: rej.message }])
            }
            finally {
                await wo.close()
            }
        })

        it('目標資料夾已有data.mdb(重複備份至同一目標): reject, 前次產物位元組不變', async function() {
            let wo = mkWo()
            try {
                await wo.insertBulk(sample(30))
                let t = tdir()
                let r = await wo.backup(t)
                let h = sha(r.fpData)
                await wo.insert({ id: 'another', name: 'n' })
                await assert.rejects(() => wo.backup(t), (err) => msgOf(err) === 'can not backup by target folder which is not empty')
                assert.strict.equal(sha(r.fpData), h)
                assert.strict.deepStrictEqual(fs.readdirSync(t), ['data.mdb'])
            }
            finally {
                await wo.close()
            }
        })

        it('目標為既有檔案: reject, 檔案不變', async function() {
            let wo = mkWo()
            try {
                let t = tdir()
                fs.writeFileSync(t, 'a file')
                await assert.rejects(() => wo.backup(t), (err) => msgOf(err) === 'can not backup by target which is not a folder')
                assert.strict.equal(fs.readFileSync(t, 'utf8'), 'a file')
            }
            finally {
                await wo.close()
            }
        })

        it('Windows上目標之任一段名稱為保留裝置名或以空白結尾者: reject(移入data.mdb時拒絕), 不留下本次建立之資料夾, error事件恰一次; 含副檔名者照常', async function() {
            if (process.platform !== 'win32' || !isRefuseWinName) {
                this.skip() //其他平台為一般名稱; 較舊之wsemi不拒絕
            }
            let wo = mkWo()
            try {
                await wo.insert([{ id: 'a', v: 1 }])
                let evs = observe(wo)
                let fd = tdir('odd')
                fs.mkdirSync(fd)
                for (let n of ['CON', 'NUL', 'y ', 'CON/sub']) {
                    evs.length = 0
                    await assert.rejects(() => wo.backup(`${fd}/${n}`), (err) => msgOf(err) === MSG_MOVE)
                    assert.strict.deepEqual(fs.readdirSync(fd), [], n)
                    assert.strict.deepEqual(evs, [{ t: 'error', mode: 'backup', data: null, err: MSG_MOVE }], n)
                }
                assert.strict.equal((await wo.backup(`${fd}/con.a`)).ok, 1)
            }
            finally {
                await wo.close()
            }
        })

        it('目標為來源資料表自身之資料夾或其內: reject, 來源與資料夾不變, 不建立子資料夾', async function() {
            let wo = mkWo()
            try {
                await wo.insertBulk(sample(10))
                let storage = `${root}/src${seq}/worm/t`
                let before = fs.readdirSync(storage).sort()
                await assert.rejects(() => wo.backup(storage), (err) => msgOf(err) === 'can not backup by target inside the source table folder')
                await assert.rejects(() => wo.backup(`${storage}/sub`), (err) => msgOf(err) === 'can not backup by target inside the source table folder')
                await assert.rejects(() => wo.backup(`${storage}/../t`), (err) => msgOf(err) === 'can not backup by target inside the source table folder')
                assert.strict.deepStrictEqual(fs.readdirSync(storage).sort(), before)
                assert.strict.equal((await wo.select()).length, 10)
            }
            finally {
                await wo.close()
            }
        })

        it('目標經連接點(junction)或符號連結別名指向來源資料表資料夾或其內: 依實體路徑判定而reject, 來源不變, 不建立子資料夾', async function() {
            let wo = mkWo()
            try {
                await wo.insertBulk(sample(10))
                let storage = path.resolve(`${root}/src${seq}/worm/t`)
                let before = fs.readdirSync(storage).sort()
                seq++
                let jn = path.resolve(`${root}/jn${seq}`)
                fs.symlinkSync(storage, jn, 'junction')
                try {
                    await assert.rejects(() => wo.backup(`${jn}/sub`), (err) => msgOf(err) === 'can not backup by target inside the source table folder')
                    await assert.rejects(() => wo.backup(`${jn}/a/b`), (err) => msgOf(err) === 'can not backup by target inside the source table folder')
                    await assert.rejects(() => wo.backup(jn), (err) => msgOf(err) === 'can not backup by target inside the source table folder')
                    assert.strict.deepStrictEqual(fs.readdirSync(storage).sort(), before)
                    assert.strict.equal((await wo.select()).length, 10)
                }
                finally {
                    fs.rmSync(jn, { recursive: false, force: true })
                }

                //來源之上一層(資料庫資料夾)之別名: 其下之同層新資料夾不在來源資料夾內, 允許
                let jdb = path.resolve(`${root}/jdb${seq}`)
                fs.symlinkSync(path.dirname(storage), jdb, 'junction')
                try {
                    let r = await wo.backup(`${jdb}/sibling`)
                    assert.strict.equal(r.ok, 1)
                    assert.strict.deepStrictEqual(fs.readdirSync(path.join(path.dirname(storage), 'sibling')), ['data.mdb'])
                    fs.rmSync(path.join(path.dirname(storage), 'sibling'), { recursive: true, force: true })
                }
                finally {
                    fs.rmSync(jdb, { recursive: false, force: true })
                }
            }
            finally {
                await wo.close()
            }
        })

        it('目標之上層為檔案(不可寫): reject且訊息為can not backup, 開頭, 檔案不變, 不留任何殘餘, 先發出一次error事件', async function() {
            let wo = mkWo()
            try {
                await wo.insertBulk(sample(10))
                let evs = observe(wo)
                seq++
                let fp = `${root}/afile${seq}`
                fs.writeFileSync(fp, 'x')
                let rej = null
                try {
                    await wo.backup(`${fp}/sub/deeper`)
                }
                catch (err) {
                    rej = err
                }
                assert.strict.ok(rej instanceof Error)
                assert.strict.ok(/^can not backup, /.test(rej.message), rej.message)
                assert.strict.equal(fs.readFileSync(fp, 'utf8'), 'x')
                assert.strict.deepStrictEqual(evs, [{ t: 'error', mode: 'backup', data: null, err: rej.message }])
            }
            finally {
                await wo.close()
            }
        })

        it('失敗後不留下本次建立之資料夾與暫存子資料夾(目標之上層不存在, 其最上層為檔案之下)', async function() {
            let wo = mkWo()
            try {
                seq++
                let top = `${root}/clean${seq}`
                fs.mkdirSync(top)
                let before = fs.readdirSync(top)
                fs.writeFileSync(path.join(top, 'f'), 'x')

                //目標之父層為檔案, mkdir於建立任何東西前即失敗
                await assert.rejects(() => wo.backup(path.join(top, 'f', 'x')))
                assert.strict.deepStrictEqual(fs.readdirSync(top).sort(), [...before, 'f'].sort())
            }
            finally {
                await wo.close()
            }
        })
    })

    describe('目標在來源資料表資料夾內外之判定', function() {
        //依據: backup之JSDoc與README(Consistent backup之Target)[目標不得為本資料表自身之資料夾或其內, 以實體路徑比對, 其內名稱以..起首之資料夾亦屬其內]、
        //帳本R-BACKUP-01規則2、R-PATHIN-01規則1: 同一路徑或位於其內(單次wsemi之isPathInside(來源, 目標, { includeSelf: true }), 按路徑分段判定)判為內, 其餘判為外
        let msgIn = 'can not backup by target inside the source table folder'
        let isWin = process.platform === 'win32'

        //listAll, 資料夾下全部項目之相對路徑(遞迴, 不跟進連結)
        let listAll = (fd) => {
            let rs = []
            let walk = (rel) => {
                for (let e of fs.readdirSync(path.join(fd, rel), { withFileTypes: true })) {
                    let r = rel === '' ? e.name : `${rel}/${e.name}`
                    rs.push(r)
                    if (e.isDirectory()) {
                        walk(r)
                    }
                }
            }
            walk('')
            return rs.sort()
        }

        //withSrc, 每案獨立之來源資料表(2筆資料, storage為其資料表資料夾url/db/cl)
        let withSrc = async(fn) => {
            let wo = mkWo()
            let storage = `${root}/src${seq}/worm/t`
            try {
                await wo.insertBulk(sample(2))
                let evs = observe(wo)
                await fn({ wo, storage, evs })
            }
            finally {
                await wo.close()
            }
        }

        //chkIn, 判為內: 以固定訊息整批reject、error事件恰一次、不發change、來源資料夾內不新增任何東西、資料仍在
        let chkIn = async({ wo, storage, evs }, tar) => {
            let before = listAll(storage)
            await assert.rejects(() => wo.backup(tar), (err) => msgOf(err) === msgIn)
            assert.strict.deepStrictEqual(evs, [{ t: 'error', mode: 'backup', data: null, err: msgIn }])
            assert.strict.deepStrictEqual(listAll(storage), before)
            assert.strict.equal((await wo.select()).length, 2)
        }

        //chkOut, 判為外: 備份成功且產物在目標、不發事件、來源資料夾內不新增任何東西
        let chkOut = async({ wo, storage, evs }, tar) => {
            let before = listAll(storage)
            let r = await wo.backup(tar)
            assert.strict.equal(r.ok, 1)
            assert.strict.equal(r.fpData, path.resolve(tar, 'data.mdb'))
            assert.strict.equal(fs.statSync(r.fpData).size, r.size)
            assert.strict.deepStrictEqual(evs, [])
            assert.strict.deepStrictEqual(listAll(storage), before)
        }

        //upper, 大小寫不同之同一資料夾寫法(Windows之路徑不分大小寫)
        let upper = (s) => path.resolve(s).toUpperCase()

        //案例表: [名稱, 目標(由資料表資料夾字串組出), 僅Windows]
        let casesIn = [
            ['基準夾本身', (s) => s],
            ['基準夾本身(尾隨/.)', (s) => `${s}/.`],
            ['子項', (s) => `${s}/sub`],
            ['深層子項', (s) => `${s}/a/b`],
            ['經..繞回基準夾之子項', (s) => `${s}/../t/sub`],
            ['名稱以..起首之子項(..foo)', (s) => `${s}/..foo`],
            ['名稱以..起首之子項之下層', (s) => `${s}/..foo/day1`],
            ['名稱全為點之子項(...)', (s) => `${s}/...`],
            ['子項之下名稱以..起首', (s) => `${s}/sub/..foo`],
            ['絕對路徑寫法之..起首子項', (s) => path.resolve(s, '..foo')],
            ['大小寫不同之基準夾本身', (s) => upper(s), true],
            ['大小寫不同之子項', (s) => `${upper(s)}\\SUB`, true],
            ['大小寫不同之..起首子項', (s) => `${upper(s)}\\..Foo`, true],
        ]
        let casesOut = [
            ['同層(../x)', (s) => `${s}/../x`],
            ['同層而名稱以..起首(../..x)', (s) => `${s}/../..x`],
            ['上兩層之下(../../x)', (s) => `${s}/../../x`],
            ['名稱以基準夾名起首之同層(tx)', (s) => `${s}x`],
            ['名稱以基準夾名接..起首之同層(t..x)', (s) => `${s}..x`],
            ['絕對路徑在外', () => path.resolve(root, `outabs${seq}`)],
            ['大小寫不同之同層', (s) => `${upper(s)}\\..\\Y`, true],
        ]

        casesIn.forEach(([name, mkTar, onlyWin]) => {
            it(`判為內: ${name}`, async function() {
                if (onlyWin && !isWin) {
                    this.skip()
                }
                await withSrc((c) => chkIn(c, mkTar(c.storage)))
            })
        })

        casesOut.forEach(([name, mkTar, onlyWin]) => {
            it(`判為外: ${name}`, async function() {
                if (onlyWin && !isWin) {
                    this.skip()
                }
                await withSrc((c) => chkOut(c, mkTar(c.storage)))
            })
        })

        it('判為內: 已存在之空資料夾而名稱以..起首', async function() {
            await withSrc(async(c) => {
                fs.mkdirSync(`${c.storage}/..old`)
                await chkIn(c, `${c.storage}/..old`)
            })
        })

        it('判為內: 經連接點別名指向資料夾內名稱以..起首之子項', async function() {
            await withSrc(async(c) => {
                let jn = path.resolve(`${root}/jnIn${seq}`)
                fs.symlinkSync(path.resolve(c.storage), jn, 'junction')
                try {
                    await chkIn(c, `${jn}/..foo`)
                }
                finally {
                    fs.rmSync(jn, { recursive: false, force: true })
                }
            })
        })

        it('判為外: 資料夾內名稱以..起首之連接點指向外部者, 依實體路徑判定', async function() {
            await withSrc(async(c) => {
                let out = path.resolve(`${root}/jnTar${seq}`)
                fs.mkdirSync(out)
                let jn = path.resolve(c.storage, '..jn')
                fs.symlinkSync(out, jn, 'junction')
                try {
                    let r = await c.wo.backup(`${jn}/b`)
                    assert.strict.equal(r.ok, 1)
                    assert.strict.deepStrictEqual(fs.readdirSync(path.join(out, 'b')), ['data.mdb'])
                    assert.strict.deepStrictEqual(c.evs, [])
                }
                finally {
                    fs.rmSync(jn, { recursive: false, force: true })
                }
            })
        })

        it('判為外: 上層(..), 因目標非空而拒收', async function() {
            await withSrc(async(c) => {
                await assert.rejects(() => c.wo.backup(`${c.storage}/..`), (err) => msgOf(err) === 'can not backup by target folder which is not empty')
            })
        })

        it('判為外: 另一磁碟機上之同形路徑(通過內外判定, 於建立資料夾時失敗)', async function() {
            //取一個不存在之磁碟機代號, 不於本資料夾以外寫入任何東西
            let drive = isWin ? [...'ZYXWVUTSRQ'].find((v) => !fs.existsSync(`${v}:\\`)) : undefined
            if (drive === undefined) {
                this.skip()
            }
            await withSrc(async(c) => {
                let tar = `${drive}:${path.resolve(c.storage).slice(2)}\\sub`
                await assert.rejects(() => c.wo.backup(tar), (err) => msgOf(err).startsWith('can not backup, ENOENT'))
            })
        })

        //懸空連結(連結之目標尚不存在): 寫入會落在連結之目標處, 故依其目標判定內外; 修前視為在外, 其後因建立資料夾失敗才reject且訊息帶完整路徑
        //withDangling, 建立指向to(不存在)之連結jn, 結束先移除連結本身並確認其目標未被建立、來源資料檔完好
        let withDangling = async(c, to, fn) => {
            let jn = path.resolve(`${root}/jdang${seq}`)
            fs.symlinkSync(to, jn, 'junction')
            try {
                await fn(jn)
            }
            finally {
                fs.unlinkSync(jn)
                assert.strict.equal(fs.lstatSync(jn, { throwIfNoEntry: false }), undefined, 'link should be removed')
                assert.strict.equal(fs.existsSync(to), false, 'target of the link should not be created')
                assert.strict.equal(fs.existsSync(path.join(c.storage, 'data.mdb')), true, 'source should be intact')
            }
        }
        for (let [name, sub] of [['連結本身', ''], ['連結之下一層', 'sub']]) {
            it(`判為內: 指向資料表資料夾內尚不存在位置之懸空連結(${name})`, async function() {
                await withSrc(async(c) => {
                    await withDangling(c, path.resolve(c.storage, 'ghost'), (jn) => chkIn(c, path.join(jn, sub)))
                })
            })
        }
        it('判為外: 指向資料表資料夾外尚不存在位置之懸空連結(通過內外判定, 於建立資料夾時失敗)', async function() {
            if (!isWin) {
                this.skip()
            }
            await withSrc(async(c) => {
                await withDangling(c, path.resolve(`${root}/ghost-out${seq}`), async(jn) => {
                    await assert.rejects(() => c.wo.backup(jn), (err) => msgOf(err).startsWith('can not backup, ENOENT'))
                })
            })
        })

        //帳本R-BACKUP-01規則2[解開失敗則用原路徑]: 注入fs.realpathSync.native失敗, 兩側皆以原路徑比對, Windows之路徑不分大小寫
        it('判為內: 實體路徑解開失敗時以原路徑比對, 大小寫不同之子項仍判為內', async function() {
            if (!isWin) {
                this.skip()
            }
            await withSrc(async(c) => {
                let orig = fs.realpathSync.native
                fs.realpathSync.native = () => {
                    throw Object.assign(new Error('injected realpath failure'), { code: 'EPERM' })
                }
                try {
                    await chkIn(c, `${upper(c.storage)}\\SUB`)
                }
                finally {
                    fs.realpathSync.native = orig
                }
            })
        })

        //帳本R-PATHIN-01規則1(lm1207b): 內外判定為單次isPathInside(..., { includeSelf: true }), 取代舊式(path.relative為空字串 || isPathInside);
        //二式於win32之差異(窮舉16,853對、252處): 全為「一側帶\\?\長路徑前綴、另一側不帶」之同一路徑(舊式判為外, 新式判為內; 子項兩式皆判為內);
        //此情形僅於實體路徑解開失敗而以原路徑比對時可達(解開成功者兩側皆為不帶前綴之寫法), 故以注入fs.realpathSync.native失敗重現; 目標側帶前綴(來源側由建構之url決定, lmdb不接受帶前綴之url)
        it('判為內: 實體路徑解開失敗時, 目標帶\\\\?\\前綴之基準夾本身(同一路徑; 修前判為外而因目標非空才被另一道檢查拒收)', async function() {
            if (!isWin) {
                this.skip()
            }
            await withSrc(async(c) => {
                let orig = fs.realpathSync.native
                fs.realpathSync.native = () => {
                    throw Object.assign(new Error('injected realpath failure'), { code: 'EPERM' })
                }
                try {
                    await chkIn(c, `\\\\?\\${path.resolve(c.storage)}`)
                }
                finally {
                    fs.realpathSync.native = orig
                }
            })
        })

        it('判為內: 實體路徑解開失敗時, 目標帶\\\\?\\前綴之子項與其下層(新舊式皆判為內之邊界對照)', async function() {
            if (!isWin) {
                this.skip()
            }
            for (let sub of ['sub', '..foo\\day1']) {
                await withSrc(async(c) => {
                    let orig = fs.realpathSync.native
                    fs.realpathSync.native = () => {
                        throw Object.assign(new Error('injected realpath failure'), { code: 'EPERM' })
                    }
                    try {
                        await chkIn(c, `\\\\?\\${path.resolve(c.storage)}\\${sub}`)
                    }
                    finally {
                        fs.realpathSync.native = orig
                    }
                })
            }
        })

        //帶前綴之資料表外目標其後由lmdb之複製失敗(已知限制, R-PATHIN-01), 故判為外之邊界對照只取「因目標非空而被另一道檢查拒收」之上層
        it('判為外: 實體路徑解開失敗時, 目標帶\\\\?\\前綴之上層(新舊式皆判為外之邊界對照, 因目標非空而拒收)', async function() {
            if (!isWin) {
                this.skip()
            }
            await withSrc(async(c) => {
                let orig = fs.realpathSync.native
                fs.realpathSync.native = () => {
                    throw Object.assign(new Error('injected realpath failure'), { code: 'EPERM' })
                }
                try {
                    await assert.rejects(() => c.wo.backup(`\\\\?\\${path.resolve(c.storage, '..')}`), (err) => msgOf(err) === 'can not backup by target folder which is not empty')
                }
                finally {
                    fs.realpathSync.native = orig
                }
            })
        })

        //Windows之別名寫法: [名稱, 由欲指向之資料夾fd與本案夾具base組出{ p: 指向fd之路徑, clean: 清除函數 }, 本機取不到者回null]
        //指回本機之UNC寫法為README記載之使用限制, 不列
        let aliases = [
            ['8.3短名', (fd) => {
                let s = shortOf(fd)
                return s !== '' && s.toLowerCase() !== fd.toLowerCase() ? { p: s } : null
            }],
            ['指向磁碟區路徑之連接點', (fd, base) => {
                let v = volumeOf(fd)
                if (v === '') {
                    return null
                }
                let jn = path.join(base, 'volJn')
                fs.symlinkSync(`${v}${fd.slice(3)}`, jn, 'junction')
                //清除一律非遞迴(此類連接點lstat視為資料夾, 遞迴刪除會跟進其指向)
                return { p: jn, clean: () => fs.rmdirSync(jn) }
            }],
        ]
        let aliasPrefixed = ['\\\\?\\前綴', (fd) => ({ p: `\\\\?\\${fd}` })]

        //runAlias, 以別名指向fd, 核對為同一資料夾後執行fun
        let runAlias = async(ctx, mk, fd, base, fun) => {
            let a = mk(fd, base)
            if (a === null) {
                ctx.skip()
            }
            try {
                guardSame(a.p, fd)
                await fun(a.p)
            }
            finally {
                if (a.clean) {
                    a.clean()
                }
            }
        }

        let aliasesIn = [...aliases, aliasPrefixed]
        aliasesIn.forEach(([name, mk]) => {
            it(`判為內: 經${name}指向資料表資料夾內之子項`, async function() {
                if (!isWin) {
                    this.skip()
                }
                await withSrcLong((c) => runAlias(this, mk, c.storage, c.base, (p) => chkIn(c, `${p}\\sub`)))
            })
        })

        aliases.forEach(([name, mk]) => {
            it(`判為外: 經${name}指向資料表外之資料夾, 備份成功`, async function() {
                if (!isWin) {
                    this.skip()
                }
                await withSrcLong((c) => runAlias(this, mk, c.outside, c.base, async(p) => {
                    let r = await c.wo.backup(`${p}\\bak`)
                    assert.strict.equal(r.ok, 1)
                    assert.strict.deepStrictEqual(fs.readdirSync(path.join(c.outside, 'bak')), ['data.mdb'])
                    assert.strict.deepStrictEqual(c.evs, [])
                }))
            })
        })
    })

    describe('目標別名寫法之失敗清理(Windows)', function() {
        //依據: README(Complete or absent)與backup之JSDoc[失敗時自目標向上逐層移除本次所建立之資料夾(僅限空資料夾), 原有之資料夾不動]、帳本R-BACKUP-01規則3;
        //fs.mkdirSync(recursive)對磁碟機路徑回\\?\C:\…、對UNC路徑回\\?\UNC\…, 清理之上界須與目標以同一寫法比對
        //案例: [名稱, 以原有之空資料夾keep組出指向keep之寫法(核對用)與目標]
        let cases = [
            ['本機回送UNC', (keep) => ({ alias: uncOf(keep), tar: `${uncOf(keep)}\\new1\\new2` })],
            ['\\\\?\\UNC\\前綴(新資料夾名短)', (keep) => ({ alias: uncOf(keep), tar: `\\\\?\\UNC\\${uncOf(keep).slice(2)}\\n` })],
            ['\\\\?\\前綴(新資料夾名短)', (keep) => ({ alias: `\\\\?\\${keep}`, tar: `\\\\?\\${keep}\\n` })],
            ['\\\\?\\前綴', (keep) => ({ alias: `\\\\?\\${keep}`, tar: `\\\\?\\${keep}\\new1\\new2` })],
        ]

        cases.forEach(([name, mk]) => {
            it(`失敗清理: 目標為${name}寫法, 只移除本次建立之資料夾, 原有之空資料夾與其上層保留`, async function() {
                if (process.platform !== 'win32') {
                    this.skip()
                }
                await withSrcLong(async(c) => {
                    let parent = path.join(c.base, 'preExistingEmptyFolder')
                    let keep = path.join(parent, 'k')
                    fs.mkdirSync(keep, { recursive: true })
                    let { alias, tar } = mk(keep)

                    //本機回送分享不可用者(無管理分享)略過
                    if (!fs.existsSync(alias)) {
                        this.skip()
                    }
                    guardSame(alias, keep)

                    //注入移入時之失敗(\\?\寫法於lmdb之複製即失敗, 不及此處)
                    let orig = fs.renameSync
                    fs.renameSync = () => {
                        throw Object.assign(new Error('injected rename failure'), { code: 'EPERM' })
                    }
                    try {
                        await assert.rejects(() => c.wo.backup(tar), (err) => msgOf(err).startsWith('can not backup, '))
                    }
                    finally {
                        fs.renameSync = orig
                    }
                    assert.strict.deepStrictEqual(fs.readdirSync(parent), ['k'], 'pre-existing folders should remain')
                    assert.strict.deepStrictEqual(fs.readdirSync(keep), [], 'folders created by this call should be removed')
                })
            })
        })
    })

    describe('失敗與崩潰之殘餘', function() {
        it('複製完成後移入data.mdb失敗(注入fs.renameSync失敗): reject, 目標(本次所建立)與暫存子資料夾皆移除, error事件恰一次', async function() {
            let wo = mkWo()
            let orig = fs.renameSync
            try {
                await wo.insertBulk(sample(10))
                let evs = observe(wo)
                let t = `${tdir('inject')}/up/down`
                let top = path.dirname(path.dirname(t))
                fs.renameSync = () => {
                    throw new Error('injected rename failure')
                }
                let rej = null
                try {
                    await wo.backup(t)
                }
                catch (err) {
                    rej = err
                }
                fs.renameSync = orig
                assert.strict.ok(rej instanceof Error)
                assert.strict.equal(rej.message, MSG_MOVE)
                assert.strict.equal(fs.existsSync(path.join(top, 'up')), false, 'created folders should be removed')
                assert.strict.deepStrictEqual(evs, [{ t: 'error', mode: 'backup', data: null, err: rej.message }])

                //本次建立之上層資料夾內已有他人於其間建立之內容: 清理只移除空資料夾, 不刪非本次建立之內容
                let t1b = `${tdir('inject-sibling')}/up/down`
                let topB = path.join(path.dirname(path.dirname(t1b)), 'up')
                fs.renameSync = () => {
                    fs.writeFileSync(path.join(topB, 'sibling.txt'), 'keep')
                    throw new Error('injected rename failure')
                }
                await assert.rejects(() => wo.backup(t1b), (err) => msgOf(err) === MSG_MOVE)
                fs.renameSync = orig
                assert.strict.equal(fs.readFileSync(path.join(topB, 'sibling.txt'), 'utf8'), 'keep', 'content created by others must survive the cleanup')
                assert.strict.deepStrictEqual(fs.readdirSync(topB), ['sibling.txt'], 'the target folder created by this call and its temp folder are removed')

                //已存在之空目標: 失敗後原樣保留(仍為空), 暫存子資料夾移除
                let t2 = tdir('inject-existing')
                fs.mkdirSync(t2, { recursive: true })
                fs.renameSync = () => {
                    throw new Error('injected rename failure')
                }
                await assert.rejects(() => wo.backup(t2), (err) => msgOf(err) === MSG_MOVE)
                fs.renameSync = orig
                assert.strict.deepStrictEqual(fs.readdirSync(t2), [])

                //還原注入後同一實例照常可備份
                let r = await wo.backup(t2)
                assert.strict.deepStrictEqual(fs.readdirSync(t2), ['data.mdb'])
                assert.strict.equal(r.ok, 1)
            }
            finally {
                fs.renameSync = orig
                await wo.close()
            }
        })

        //以下三案為wsemi檔案函數(fsRenameFileSafe、fsDeleteFolderSafe)之真實失敗(檔案系統狀態改變, 非注入拋錯): 其失敗回傳{ error }而不拋錯, 須經chkFsResult轉拋而不被吞掉(R-PATHIN-01規則3);
        //以包裝fs.readdirSync(移入前之再檢查)或fs.renameSync(移入)為時序鉤子, 呼叫原函數後才改變檔案系統, 令狀態於再檢查之後、檔案函數之前改變
        it('移入前他處於目標內建立了data.mdb(真實之已存在目標): reject(不覆蓋), 該檔案原樣保留, 暫存子資料夾移除, error事件恰一次', async function() {
            let wo = mkWo()
            let origReaddir = fs.readdirSync
            try {
                await wo.insertBulk(sample(10))
                let evs = observe(wo)
                let t = tdir('race-data')
                fs.readdirSync = (p, o) => {
                    let r = origReaddir(p, o)
                    if (path.resolve(String(p)) === path.resolve(t)) {
                        //再檢查(目標內除暫存夾外別無他物)已通過後, 於移入前之空窗他處建立data.mdb
                        fs.writeFileSync(path.join(t, 'data.mdb'), 'by others')
                    }
                    return r
                }
                let rej = null
                try {
                    await wo.backup(t)
                }
                catch (err) {
                    rej = err
                }
                fs.readdirSync = origReaddir
                assert.strict.ok(rej instanceof Error, 'moving onto an existing data.mdb must reject, not overwrite it')
                assert.strict.equal(rej.message, MSG_MOVE)
                assert.strict.equal(fs.readFileSync(path.join(t, 'data.mdb'), 'utf8'), 'by others', 'content created by others must survive')
                assert.strict.deepStrictEqual(fs.readdirSync(t), ['data.mdb'], 'the temp folder of the backup is removed')
                assert.strict.deepStrictEqual(evs, [{ t: 'error', mode: 'backup', data: null, err: MSG_MOVE }])
            }
            finally {
                fs.readdirSync = origReaddir
                await wo.close()
            }
        })

        it('移入時暫存夾內之data.mdb已不存在(被他處移走): reject, 本次建立之目標與暫存子資料夾皆移除, error事件恰一次', async function() {
            let wo = mkWo()
            let origReaddir = fs.readdirSync
            try {
                await wo.insertBulk(sample(10))
                let evs = observe(wo)
                let t = tdir('race-src')
                fs.readdirSync = (p, o) => {
                    let r = origReaddir(p, o)
                    if (path.resolve(String(p)) === path.resolve(t)) {
                        //再檢查已通過後, 暫存夾內之data.mdb被他處移走
                        for (let v of r) {
                            fs.rmSync(path.join(t, v, 'data.mdb'))
                        }
                    }
                    return r
                }
                let rej = null
                try {
                    await wo.backup(t)
                }
                catch (err) {
                    rej = err
                }
                fs.readdirSync = origReaddir
                assert.strict.ok(rej instanceof Error, 'moving a missing data.mdb must reject')
                assert.strict.equal(rej.message, MSG_MOVE)
                assert.strict.equal(fs.existsSync(t), false, 'folders created by this call should be removed')
                assert.strict.deepStrictEqual(evs, [{ t: 'error', mode: 'backup', data: null, err: MSG_MOVE }])
            }
            finally {
                fs.readdirSync = origReaddir
                await wo.close()
            }
        })

        it('移入後暫存子資料夾被他處換成一般檔案(真實之檔案系統狀態), 移除暫存子資料夾失敗: reject, error事件恰一次', async function() {
            let wo = mkWo()
            let origRename = fs.renameSync
            try {
                await wo.insertBulk(sample(10))
                let evs = observe(wo)
                let t = tdir('swap-tmp')
                let tmpSwap = null
                fs.renameSync = (a, b) => {
                    origRename(a, b)
                    //移入完成後, 暫存子資料夾(已空)被換成同名之一般檔案: fsDeleteFolderSafe只刪實體資料夾, 其餘回傳error
                    let tmp = path.dirname(String(a))
                    fs.rmdirSync(tmp)
                    fs.writeFileSync(tmp, 'not a folder')
                    tmpSwap = tmp
                }
                let rej = null
                try {
                    await wo.backup(t)
                }
                catch (err) {
                    rej = err
                }
                fs.renameSync = origRename
                assert.strict.ok(rej instanceof Error, 'a failed removal of the temp folder must reject, not be swallowed')
                assert.strict.equal(rej.message, MSG_RM)
                assert.strict.deepStrictEqual(evs, [{ t: 'error', mode: 'backup', data: null, err: MSG_RM }])
                //失敗後之盡力清理(與修改前相同)移除本次所命名之暫存路徑(名稱含程序編號、時間、序號與亂數, 為本次呼叫專有), 其下已換成之一般檔案亦隨之移除;
                //已移入目標之完整data.mdb保留(README: On an error the temporary sub-folder is removed)
                assert.strict.ok(tmpSwap !== null, 'the swap hook must have run')
                assert.strict.equal(fs.existsSync(tmpSwap), false, 'the call-owned temp path is cleaned up on failure')
                assert.strict.ok(fs.statSync(path.join(t, 'data.mdb')).isFile(), 'the data.mdb already moved into the target is kept')
            }
            finally {
                fs.renameSync = origRename
                await wo.close()
            }
        })

        it('備份進行期間他處於目標內建立了檔案: 移入前再檢查, reject(不合併), 該檔案保留, 暫存子資料夾移除, 目標內無data.mdb', async function() {
            let wo = mkWo()
            let origMkdir = fs.mkdirSync
            try {
                await wo.insertBulk(sample(10))
                let t = tdir('race-file')
                fs.mkdirSync = (p, o) => {
                    let r = origMkdir(p, o)
                    if (/[\\/]\.backup-/.test(String(p))) {
                        //模擬備份進行期間他處於目標內建立檔案(於暫存夾建立之時點)
                        fs.writeFileSync(path.join(path.dirname(String(p)), 'note.txt'), 'by others')
                    }
                    return r
                }
                let rej = null
                try {
                    await wo.backup(t)
                }
                catch (err) {
                    rej = err
                }
                fs.mkdirSync = origMkdir
                assert.strict.ok(rej instanceof Error)
                assert.strict.equal(rej.message, 'can not backup by target folder which is not empty')
                assert.strict.deepStrictEqual(fs.readdirSync(t), ['note.txt'])
                assert.strict.equal(fs.readFileSync(path.join(t, 'note.txt'), 'utf8'), 'by others')
            }
            finally {
                fs.mkdirSync = origMkdir
                await wo.close()
            }
        })

        it('同一程序對同一目標並行備份: 恰一個成功且其data.mdb完整可還原, 另一個reject(非空), 無暫存殘餘', async function() {
            let wo = mkWo()
            try {
                await wo.insertBulk(sample(100))
                let rs = await rowsOf(wo)
                for (let i = 0; i < 4; i++) {
                    let t = tdir('par')

                    let rr = await Promise.allSettled([wo.backup(t), wo.backup(t)])
                    let ok = rr.filter((v) => v.status === 'fulfilled')
                    let ng = rr.filter((v) => v.status === 'rejected')
                    assert.strict.equal(ok.length, 1, `iteration ${i}: exactly one should succeed: ${JSON.stringify(rr.map((v) => v.status))}`)
                    assert.strict.equal(msgOf(ng[0].reason), 'can not backup by target folder which is not empty')
                    assert.strict.deepStrictEqual(fs.readdirSync(t), ['data.mdb'])
                    let wr = restore(ok[0].value.fpData)
                    try {
                        assert.strict.deepStrictEqual(await rowsOf(wr), rs)
                    }
                    finally {
                        await wr.close()
                    }
                }
            }
            finally {
                await wo.close()
            }
        })

        //withSecondAtMkdir, 於第一個備份將建立暫存子資料夾之時點(已通過目標為空之檢查), 對同一目標再起第二個備份, 使兩者皆走到建立暫存子資料夾;
        //回傳兩者之結果與依序嘗試建立之暫存子資料夾名稱
        let withSecondAtMkdir = async(wo, t) => {
            let origMkdir = fs.mkdirSync
            let names = []
            let second = null
            fs.mkdirSync = (p, ...rest) => {
                let name = path.basename(String(p))
                if (rest.length === 0 && name.startsWith('.backup-')) {
                    if (second === null) {
                        second = []
                        second.push(wo.backup(t))
                    }
                    names.push(name)
                }
                return origMkdir(p, ...rest)
            }
            try {
                let first = wo.backup(t)
                let rr = await Promise.allSettled([first, second?.[0]])
                return { first: rr[0], second: rr[1], names }
            }
            finally {
                fs.mkdirSync = origMkdir
            }
        }

        it('兩個備份同時於同一目標內建立暫存子資料夾: 名稱為.backup-<行程編號>.<8碼英數>而相異, 至多一個成功且完整, 無暫存殘餘', async function() {
            let wo = mkWo()
            try {
                await wo.insertBulk(sample(20))
                let rs = await rowsOf(wo)
                let t = tdir('same-time')
                let r = await withSecondAtMkdir(wo, t)

                //帳本R-BACKUP-01規則3: 名稱之形式; 並行之備份不撞名
                assert.strict.equal(r.names.length, 2)
                for (let name of r.names) {
                    assert.strict.match(name, new RegExp(`^\\.backup-${process.pid}\\.[0-9A-Za-z]{8}$`))
                }
                assert.strict.notEqual(r.names[0], r.names[1])

                //規則3: 移入前目標內另有他物(他次備份之暫存夾或成果)者拒絕, 不合併、不覆蓋
                let rr = [r.first, r.second]
                let ok = rr.filter((v) => v.status === 'fulfilled')
                assert.strict.ok(ok.length <= 1)
                for (let v of rr.filter((v) => v.status === 'rejected')) {
                    assert.strict.equal(msgOf(v.reason), 'can not backup by target folder which is not empty')
                }
                assert.strict.deepStrictEqual(fs.existsSync(t) ? fs.readdirSync(t) : [], ok.length === 1 ? ['data.mdb'] : [])
                if (ok.length === 1) {
                    let wr = restore(ok[0].value.fpData)
                    try {
                        assert.strict.deepStrictEqual(await rowsOf(wr), rs)
                    }
                    finally {
                        await wr.close()
                    }
                }
            }
            finally {
                await wo.close()
            }
        })

        it('目標內已有同名之暫存子資料夾(他次備份所建立): 後到者reject而不使用亦不刪除之, 先到者照常完成', async function() {
            let wo = mkWo()
            let origRandom = crypto.randomBytes
            try {
                await wo.insertBulk(sample(20))
                let rs = await rowsOf(wo)
                let t = tdir('same-name')

                //固定亂數, 使兩個備份取得相同之名稱
                crypto.randomBytes = (n) => Buffer.alloc(n, 1)
                let r = await withSecondAtMkdir(wo, t)
                crypto.randomBytes = origRandom
                assert.strict.equal(r.names.length, 2)
                assert.strict.equal(r.names[0], r.names[1])

                //規則3: 建立成功後才記入, 撞名者之失敗清理不刪他次備份之暫存夾
                assert.strict.equal(r.first.status, 'rejected')
                assert.strict.match(msgOf(r.first.reason), /^can not backup, EEXIST/)
                assert.strict.equal(r.second.status, 'fulfilled', msgOf(r.second.reason))
                assert.strict.deepStrictEqual(fs.readdirSync(t), ['data.mdb'])
                let wr = restore(r.second.value.fpData)
                try {
                    assert.strict.deepStrictEqual(await rowsOf(wr), rs)
                }
                finally {
                    await wr.close()
                }
            }
            finally {
                crypto.randomBytes = origRandom
                await wo.close()
            }
        })

        it('備份進行中程序被強制終止: 目標內不出現殘缺之data.mdb(出現者必完整可開啟), 殘留僅限暫存子資料夾', async function() {
            seq++
            let url = path.resolve(`${root}/kill${seq}`)
            let fpTar = path.resolve(`${root}/kill-tar${seq}`)
            let child = fork(path.resolve('./test/tools/killDuringBackup.mjs'), [url, fpTar], { stdio: ['ignore', 'ignore', 'ignore', 'ipc'] })
            let msg = await new Promise((resolve, reject) => {
                child.on('message', (m) => {
                    if (m.calling === true || m.done === true) {
                        resolve(m)
                    }
                })
                child.on('exit', () => resolve({ exited: true }))
                setTimeout(() => reject(new Error('timeout waiting for child')), 150000).unref()
            })
            assert.strict.equal(msg.calling, true, 'child should report calling backup')
            let pmExit = new Promise((resolve) => child.on('exit', resolve))
            child.kill('SIGKILL')
            await pmExit

            //結果: 目標內之data.mdb不存在, 或已完整(終止前恰好完成)
            let names = fs.readdirSync(fpTar)
            if (names.includes('data.mdb')) {
                //於子程序開啟(殘缺之檔於lmdb原生層可能引發存取違規而使程序崩潰)
                let r = spawnSync(process.execPath, [path.resolve('./test/tools/countRows.mjs'), fpTar], { encoding: 'utf8', timeout: 120000 })
                assert.strict.equal(r.status, 0, `a data.mdb that appears must be complete and openable (exit ${r.status} ${r.stderr})`)
                assert.strict.equal(JSON.parse(r.stdout.trim()).n, 40000, 'a data.mdb that appears must be complete')
            }
            else {
                assert.strict.ok(names.every((v) => /^\.backup-/.test(v)), `only temp folders may remain: ${names}`)
            }
        })
    })

    describe('字串良構(路徑參數之孤立代理與NUL)', function() {
        it('fpTar非字串、空字串、含孤立代理字元或NUL: reject(固定詞彙、不回顯值), 不建立任何東西, error事件恰一次', async function() {
            let wo = mkWo()
            try {
                let before = fs.readdirSync(root).sort()
                let cases = [
                    [undefined, 'invalid fpTar: not a string'],
                    [null, 'invalid fpTar: not a string'],
                    [123, 'invalid fpTar: not a string'],
                    [{ a: 1 }, 'invalid fpTar: not a string'],
                    [['x'], 'invalid fpTar: not a string'],
                    ['', 'invalid fpTar: string is empty'],
                    [`${root}/bad\uD800`, 'invalid fpTar: string contains lone surrogate'],
                    [`${root}/bad\uDC00x`, 'invalid fpTar: string contains lone surrogate'],
                    [`${root}/bad\uD800\uD800`, 'invalid fpTar: string contains lone surrogate'],
                    [`${root}/nul\u0000x`, 'invalid fpTar: string contains NUL'],
                ]
                for (let [arg, msg] of cases) {
                    let evs = observe(wo)
                    await assert.rejects(() => wo.backup(arg), (err) => msgOf(err) === msg, msg)
                    assert.strict.deepStrictEqual(evs.map((v) => [v.t, v.mode, v.err]), [['error', 'backup', msg]], msg)
                    wo.removeAllListeners('error')
                    wo.removeAllListeners('change')
                }
                assert.strict.deepStrictEqual(fs.readdirSync(root).sort(), before)
            }
            finally {
                await wo.close()
            }
        })

        //帳本R-PATHIN-01規則1(lm1207b): 內外判定為單次isPathInside(..., { includeSelf: true }), 該函數對空字串與含NUL之路徑一律回false(兩側相同時亦然, 與舊式之path.relative為空字串不同);
        //此二輸入於backup入口即被擋(fpTar經chkOrmStr, 儲存位址含NUL者建構時即拋錯, 空字串者建構時取預設值), 不會走到內外判定: 以未呼叫實體路徑解開(realOf為內外判定之第一步)證明
        it('fpTar為空字串或含NUL: 於內外判定之前即被擋(未解開實體路徑), isPathInside對空字串與NUL之拒收不會觸及', async function() {
            let wo = mkWo()
            let orig = fs.realpathSync.native
            let calls = 0
            fs.realpathSync.native = (...args) => {
                calls++
                return orig(...args)
            }
            try {
                for (let arg of ['', `${root}/nul\u0000x`, `${root}/\u0000`]) {
                    await assert.rejects(() => wo.backup(arg), (err) => /^invalid fpTar: (string is empty|string contains NUL)$/.test(msgOf(err)), JSON.stringify(arg))
                }
                assert.strict.equal(calls, 0, 'fs.realpathSync.native is the first step of the inside check; it must not be reached')
            }
            finally {
                fs.realpathSync.native = orig
                await wo.close()
            }
        })

        it('儲存位址(url、db、cl)含NUL: 建構時即拋錯, 含NUL之資料表資料夾不會走到內外判定', function() {
            seq++
            for (let opt of [
                { url: `${root}/nulUrl${seq}\u0000x`, db: 'worm', cl: 't' },
                { url: `${root}/nulDb${seq}`, db: 'w\u0000x', cl: 't' },
                { url: `${root}/nulCl${seq}`, db: 'worm', cl: 't\u0000x' },
            ]) {
                assert.throws(() => WOrm(opt), (err) => err.code === 'ERR_INVALID_ARG_VALUE', JSON.stringify(opt))
            }
        })

        it('良構之路徑(含emoji等成對代理、U+FFFD)照常接受', async function() {
            let wo = mkWo()
            try {
                await wo.insertBulk(sample(5))
                seq++
                let r = await wo.backup(`${root}/ok-\u{1F600}-�-${seq}`)
                assert.strict.equal(r.ok, 1)
            }
            finally {
                await wo.close()
            }
        })
    })

    describe('已關閉之實例', function() {
        it('close()後呼叫backup: 整批reject(closed訊息), 不建立目標, error事件恰一次', async function() {
            let wo = mkWo()
            await wo.insertBulk(sample(5))
            let evs = observe(wo)
            await wo.close()
            let t = tdir()
            let rej = null
            try {
                await wo.backup(t)
            }
            catch (err) {
                rej = err
            }
            assert.strict.ok(rej instanceof Error)
            assert.strict.equal(rej.message, 'can not backup by closed client, instance can not be used after close()')
            assert.strict.equal(fs.existsSync(t), false)
            assert.strict.deepStrictEqual(evs, [{ t: 'error', mode: 'backup', data: null, err: rej.message }])
        })

        it('已關閉之實例傳壞fpTar仍回closed訊息(已關閉先於檢核)', async function() {
            let wo = mkWo()
            await wo.close()
            await assert.rejects(() => wo.backup('x\uD800'), (err) => /closed client/.test(msgOf(err)))
        })
    })

    describe('一致性(備份時有寫入)', function() {
        //事件同步(不以延時或寫入總批數之門檻偵測): 對應src/WOrmLmdb.mjs之backup JSDoc「不致產生撕裂…亦不阻擋寫入。快照含呼叫前已await完成之寫入」與帳本R-BACKUP-01規則1
        //  ①一致性: 每份快照皆為[批0至批m-1各完整]之前綴, 且至少含備份呼叫前已提交之批(nBefore), 至多為備份結束時已提交之批加1批(進行中者), 先後各份之批數不減;
        //  ②不阻擋寫入: 「備份呼叫之後才發出之批, 於該備份結束(settle)之前已提交」(見證)——被阻擋(備份期間寫入須等備份結束: 同步複製令事件迴圈停擺、以鎖或佇列使寫入排於備份之後)時,
        //    該批必於備份結束之後才提交, 任何一次備份皆不會有見證; 未被阻擋時, 該批之提交與備份之複製並行, 是否於單次備份結束前完成取決於兩者之相對快慢(備份窗口與一次提交相近, 實測單份備份見證之機率約13%至83%),
        //    故以事件等待見證出現(每份備份各為一次機會, 逐份皆驗證一致性), nMax僅為防懸置上限(阻擋時永不出現見證), 不表達規格, 亦不隨負載調整;
        //    不以填充大量資料放大備份窗口(大型資料庫加持續寫入時備份耗時暴增, 見sgud經驗檔2026-11-18條)
        it('同程序持有環境且寫入進行中: 連續備份, 每份皆為[批0至批m-1各完整]之前綴, 且備份期間寫入不被阻擋(備份呼叫後才發出之批, 於該備份結束前已提交)', async function() {
            let wo = mkWo()
            let nPer = 40
            let wt = mkWriter(wo, nPer)
            try {
                //先寫入一些批(等寫入端提交第5批之事件)
                await wt.waitFor(() => wt.nBatch >= 5)

                let nMin = 5
                let nMax = 150
                let nTry = 0
                let nWitness = 0
                let sizes = []
                while (nTry < nMin || (nWitness === 0 && nTry < nMax)) {
                    nTry++

                    //備份呼叫當下: 已發出之批數nIssuedAt(批號小於此者已發出, 批號不小於此者皆為呼叫之後才發出)、已提交之批數nBefore
                    let nIssuedAt = wt.nIssued
                    let nBefore = wt.nBatch
                    let t = tdir()

                    //備份結束(settle)當下已提交之批數nAtSettle(於結束之回調內同步取得, 與寫入端之提交依事件先後排序)
                    let nAtSettle = -1
                    let r = await wo.backup(t).then((x) => {
                        nAtSettle = wt.nBatch
                        return x
                    })
                    assert.strict.equal(wt.err, null, 'writer should not fail')

                    //①一致性
                    let wr = restore(r.fpData)
                    try {
                        let m = chkPrefix(await wr.select(), nPer, nBefore)
                        assert.strict.ok(m <= nAtSettle + 1, `snapshot batches ${m} should not exceed written ${nAtSettle}`)
                        sizes.push(m)
                    }
                    finally {
                        await wr.close()
                        w.fsDeleteFolder(wr.dirUrl)
                        w.fsDeleteFolder(t)
                    }

                    //②見證: 批號nIssuedAt為備份呼叫之後才發出之第一批, 已提交(nBatch > nIssuedAt)而備份尚未結束
                    if (nAtSettle > nIssuedAt) {
                        nWitness++
                    }
                }
                wt.stop = true
                await wt.pm
                assert.strict.equal(wt.err, null, 'writer should not fail')

                assert.strict.ok(nTry >= nMin, `backups ${nTry} < ${nMin}`)
                assert.strict.ok(nWitness > 0, `writes issued after backup() was called should be committed before that backup() settles (blocked by backup?): witness 0 in ${nTry} backups, writer committed ${wt.nBatch} batches`)

                //各份之批數隨時間不減
                for (let i = 1; i < sizes.length; i++) {
                    assert.strict.ok(sizes[i] >= sizes[i - 1], `snapshots should not shrink: ${sizes.join(',')}`)
                }
            }
            finally {
                wt.stop = true
                await wt.pm
                await wo.close()
            }
        })

        it('另一程序持續寫入中(本程序僅備份): 連續備份, 每份皆為[批0至批m-1各完整]之前綴, 寫入程序之進度持續增加', async function() {
            let wo = mkWo()
            seq++
            let storage = path.resolve(`${root}/src${seq - 1}/worm/t`)
            let child = fork(path.resolve('./test/tools/batchWriter.mjs'), [storage], { stdio: ['ignore', 'ignore', 'ignore', 'ipc'] })
            let progress = 0
            let waiters = []
            child.on('message', (m) => {
                if (m.progress !== undefined) {
                    progress = m.progress
                }
                for (let x of waiters.slice()) {
                    if (x.pred(m)) {
                        waiters.splice(waiters.indexOf(x), 1)
                        x.resolve(m)
                    }
                }
            })
            let waitMsg = (pred, ms = 60000) => new Promise((resolve, reject) => {
                let x = { pred, resolve }
                waiters.push(x)
                setTimeout(() => reject(new Error('timeout waiting for child')), ms).unref()
            })
            try {
                await waitMsg((m) => m.ready === true)

                //填充4萬列, 於 compression: true 下資料庫檔實測約6MB(相同內容之 pad 可壓縮), 備份窗口不長, 故不依賴備份與寫入重疊之長短;
                //斷言之下界由事件閘門決定(見下), 鑑別力在檢出缺筆, 批不連續, 填充列不全(直接複製檔案之錯誤作法於本機未見撕裂, 見帳本R-BACKUP-01已知限制①)
                let nFill = 40000
                child.send({ cmd: 'fill', n: nFill })
                await waitMsg((m) => m.filled === true, 120000)
                child.send({ cmd: 'start' })
                await waitMsg((m) => m.progress >= 10)

                let nPer = 40
                let ms = []
                for (let k = 0; k < 4; k++) {
                    let pBefore = progress
                    let t = tdir()
                    let r = await wo.backup(t)
                    let wr = restore(r.fpData)
                    try {
                        let rows = await wr.select()
                        assert.strict.equal(rows.filter((v) => /^f\d+$/.test(v.id)).length, nFill, 'filler rows should be complete')
                        ms.push(chkPrefix(rows.filter((v) => /^b\d+-\d+$/.test(v.id)), nPer, pBefore))
                    }
                    finally {
                        await wr.close()
                        w.fsDeleteFolder(wr.dirUrl)
                        w.fsDeleteFolder(t)
                    }
                    await waitMsg((m) => m.progress > pBefore)
                }
                let pmDone = waitMsg((m) => m.done === true)
                child.send({ cmd: 'stop' })
                let done = await pmDone
                assert.strict.ok(done.nBatch > 10 + 5, `child should keep progressing, got ${done.nBatch}`)
                for (let i = 1; i < ms.length; i++) {
                    assert.strict.ok(ms[i] >= ms[i - 1], `snapshots should not shrink: ${ms.join(',')}`)
                }
                assert.strict.ok(ms[ms.length - 1] <= done.nBatch)
            }
            finally {
                if (child.exitCode === null) {
                    child.kill()
                }
                await wo.close()
            }
        })
    })

    describe('備份進行中close()', function() {
        it('備份尚未結束即呼叫close(): 不崩潰(離開碼0), 備份完成, close等候其結束, 其間與其後之操作皆reject(closed)', function() {
            seq++
            let url = path.resolve(`${root}/closerace${seq}`)
            let fpTar = path.resolve(`${root}/closerace-tar${seq}`)
            let r = spawnSync(process.execPath, [path.resolve('./test/tools/closeDuringBackup.mjs'), url, fpTar], { encoding: 'utf8', timeout: 170000 })
            assert.strict.equal(r.status, 0, `exit ${r.status} signal ${r.signal} ${r.stderr}`)
            let lines = r.stdout.trim().split('\n').map((v) => JSON.parse(v))
            let kp = Object.assign({}, ...lines)
            assert.strict.equal(kp.end, true)
            assert.strict.equal(kp.backup.ok, 1)
            assert.strict.ok(kp.backup.size > 0)
            assert.strict.ok(/closed client/.test(kp.selectDuringClose), kp.selectDuringClose)
            assert.strict.equal(kp.closed, true)
            assert.strict.ok(/closed client/.test(kp.selectAfterClose), kp.selectAfterClose)
            assert.strict.deepStrictEqual(fs.readdirSync(fpTar), ['data.mdb'])
        })
    })
})
