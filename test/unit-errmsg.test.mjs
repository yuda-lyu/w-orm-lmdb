import assert from 'assert'
import fs from 'fs'
import path from 'path'
import { fileURLToPath, pathToFileURL } from 'url'
import { Unpackr, addExtension } from 'msgpackr'
import WOrm from '../src/WOrmLmdb.mjs'


//rulebook R-ERRMSG-01: 錯誤訊息(error事件之第3引數、save與del之逐筆err、編碼失敗之訊息後綴)一律為字串, 取訊息之函數不得拋錯
//規則: 外來拋出之值(lmdb、msgpackr編碼器與解碼器、使用端回呼拋出者)可為任意值, 含無原型物件(Object.create(null))、message為非字串、message存取器拋錯者;
//  取訊息用wsemi getErrorMessage(任何輸入皆不拋錯, 回傳字串, 無訊息者回空字串), 空字串者(new Error('')、null、undefined、空字串、無訊息之物件、已撤銷之Proxy等)一律為固定詞彙'unknown error'
//  (與同系列套件一致; 2026-12-17 lm1207b起不再沿用String(err)之'Error'、'null'、'undefined'), 故訊息恆為非空字串;
//  補上之固定詞彙不經diag.mask(dspec診斷輸出與遮罩D3: 固定字串經遮罩若恰含秘密子字串即被挖空而可反推, 如密碼恰為error時變成'unknown ***'), 見本檔末之獨立群組;
//  error事件於任何拋出值皆恰發出一次, 不因取訊息拋錯而被'error handler threw'吞掉; reject值為拋出之原物件(不含憑證者原樣, R-DIAG-01規則4)
//
//接縫(皆為真實執行路徑上的外來程式, 非替換被測函數; 同unit-diagerr):
//  decode: 暫時替換msgpackr之Unpackr.prototype.decode(lmdb讀取時用以解碼), 令select、selectByPk、delAll、del、save更新走到解碼失敗之catch站點
//  encode: 以msgpackr之addExtension登記一個類別, 其編碼拋錯, 令insert、insertBulk、save走到編碼失敗之站點
//註: msgpackr為lmdb之相依套件(hoisted於node_modules); mocha以--parallel執行, 每個測試檔各自一個程序, addExtension之全域登記不外溢


let __dirname = path.dirname(fileURLToPath(import.meta.url))
let dirBase = path.join(__dirname, '_tmp', 'errmsg')
let url = path.join(dirBase, 'svc')

//curMk, 目前案例之拋出值產生器(編碼接縫之write經由它取得拋出值)
let curMk = null

//Boom, 編碼時拋出curMk()之使用端類型(addExtension為全域登記, 只有Boom之實例會觸發)
class Boom {}
addExtension({
    Class: Boom,
    type: 0x7d,
    write() {
        throw curMk()
    },
    read() {
        return null
    },
})

let nCl = 0
let ws = []

//mkW, 建立實例並記錄'error'事件與診斷輸出(funLog); Ctor為建構函數(預設為src, 獨立群組傳入變體)
let mkW = (Ctor = WOrm) => {
    let cl = `c${++nCl}`
    let logs = []
    let w = Ctor({ url, db: 'worm', cl, funLog: (label) => logs.push(label) })
    ws.push(w)
    let evs = []
    w.on('error', (mode, data, msg) => {
        evs.push({ mode, data, msg })
    })
    return { w, evs, logs }
}

//settle, 取結算(resolve值或reject值)
let settle = async(pm) => {
    try {
        return { ok: await pm }
    }
    catch (err) {
        return { err }
    }
}

//withDecodeError, 解碼接縫
let withDecodeError = async(mk, fn) => {
    let old = Unpackr.prototype.decode
    Unpackr.prototype.decode = function() {
        throw mk()
    }
    try {
        return await fn()
    }
    finally {
        Unpackr.prototype.decode = old
    }
}

//拋出值: String()會拋錯者(無原型物件、已撤銷之Proxy、toString拋錯者)與message存取器拋錯者; msg為預期之訊息字串(undefined表只驗為字串),
//  same為真者, 整批性站點之reject值須為拋出之原物件(R-DIAG-01規則4: 不含憑證者原樣);
//  isErr為真者(已撤銷之Proxy無從檢查是否含憑證, wsemi diag.err改交遮罩後之Error), reject值須為Error而非該Proxy自身,
//  整批性站點之'error'事件訊息與reject值同源(R-DIAG-01規則5), 故為遮罩後之msgWhole('***'); 逐筆與編碼站點之訊息取自拋出值本身(unknown error)
//  訊息為unknown error者(最後三種)為getErrorMessage取不到訊息, 以固定詞彙收尾(不拋錯)
let mkAccessorThrows = () => {
    return {
        get message() {
            throw new Error('inner accessor')
        },
    }
}
let mkRevoked = () => {
    let rv = Proxy.revocable({}, {})
    rv.revoke()
    return rv.proxy
}
let mkToStringThrows = () => {
    return {
        message: '',
        toString() {
            throw new Error('inner toString')
        },
    }
}
let shapesNew = [
    { name: 'null-prototype empty object', mk: () => Object.create(null), msg: '{}', same: true },
    { name: 'null-prototype object with code', mk: () => Object.assign(Object.create(null), { code: 'E1' }), msg: '{"code":"E1"}', same: true },
    { name: 'null-prototype object with non-string message', mk: () => Object.assign(Object.create(null), { message: 123 }), msg: '123', same: true },
    { name: 'object whose message accessor throws', mk: mkAccessorThrows, msg: undefined },
    { name: 'null-prototype object with empty message', mk: () => Object.assign(Object.create(null), { message: '' }), msg: 'unknown error', same: true },
    { name: 'revoked proxy', mk: mkRevoked, msg: 'unknown error', msgWhole: '***', isErr: true },
    { name: 'object with empty message and a throwing toString', mk: mkToStringThrows, msg: 'unknown error' },
]

//拋出值: 非Error之物件(有原型): 訊息由修改前之String(err)('[object Object]'、陣列為'1,2'、Date為本地時間字串)改為getErrorMessage之結果(JSON、ISO字串), reject值為原物件(R-ERRMSG-01規則2)
let shapesObj = [
    { name: 'plain object', mk: () => ({ a: 1 }), msg: '{"a":1}', same: true },
    { name: 'array', mk: () => [1, 2], msg: '[1,2]', same: true },
    { name: 'Date', mk: () => new Date(0), msg: '1970-01-01T00:00:00.000Z', same: true },
    { name: 'empty array', mk: () => [], msg: '[]', same: true },
]

//拋出值: 取不到任何訊息者(getErrorMessage回空字串): 一律為固定詞彙unknown error(R-ERRMSG-01規則1, 逐筆err不為空字串);
//  修改前(lm1207)沿用String(err): new Error('')為'Error'、null為'null'、undefined為'undefined'、{ message: '' }為'[object Object]'、自身與errors皆無訊息之AggregateError為'AggregateError', 現皆為unknown error
let shapesNoMsg = [
    { name: 'empty string', mk: () => '', msg: 'unknown error', same: true },
    { name: 'Error with empty message', mk: () => new Error(''), msg: 'unknown error' },
    { name: 'null', mk: () => null, msg: 'unknown error' },
    { name: 'undefined', mk: () => undefined, msg: 'unknown error' },
    { name: 'AggregateError without any message', mk: () => new AggregateError([new Error('')]), msg: 'unknown error' },
    { name: 'plain object with empty message', mk: () => ({ message: '' }), msg: 'unknown error', same: true },
]

//拋出值: 外層訊息為空字串(或無message)而帶cause者(Error與非Error之物件皆然): 修改前為String(err)之'Error'或'[object Object]', 改為cause之訊息
//  (wsemi getErrorMessage於外層訊息為空時取cause, 不限Error, 因該情形下無其他資訊來源; 外審lm1207b #2: README與帳本曾只記Error);
//  外層訊息非空者仍為外層訊息(帶cause亦同); cause之訊息亦為空者無任何資訊, 為固定詞彙unknown error;
//  外層訊息為空之AggregateError為errors各項之訊息, 以'; '相連(wsemi 1.9.127起; 較舊者取不到)
let shapesCause = [
    { name: 'AggregateError without message and with errors', mk: () => new AggregateError([new Error('a'), new Error('b')]), msg: 'a; b' },
    { name: 'Error with empty message and a cause', mk: () => new Error('', { cause: new Error('inner cause') }), msg: 'inner cause' },
    { name: 'Error with message and a cause', mk: () => new Error('outer boom', { cause: new Error('inner cause') }), msg: 'outer boom' },
    { name: 'Error with empty message and an empty cause', mk: () => new Error('', { cause: new Error('') }), msg: 'unknown error' },
    { name: 'plain object with empty message and a cause', mk: () => ({ message: '', cause: new Error('inner cause') }), msg: 'inner cause' },
    { name: 'plain object without message and with a cause', mk: () => ({ cause: new Error('inner cause') }), msg: 'inner cause' },
]

//拋出值: 修改前後皆同之訊息(回歸)
let shapesSame = [
    { name: 'Error with message', mk: () => new Error('plain boom'), msg: 'plain boom' },
    { name: 'string', mk: () => 'str boom', msg: 'str boom' },
    { name: 'number', mk: () => 42, msg: '42' },
]

//checkMsg, 訊息須為字串; 有預期值者須相等, 且不含存取器內之錯誤文字(原錯誤未被存取器之拋錯取代)
let checkMsg = (got, msg, prefix = '') => {
    assert.strictEqual(typeof got, 'string')
    if (msg !== undefined) {
        assert.strictEqual(got, `${prefix}${msg}`)
    }
    else {
        assert.ok(got.startsWith(prefix))
        assert.ok(got.indexOf('inner accessor') < 0, `原錯誤不得被存取器之拋錯取代: ${got}`)
    }
}


describe('errmsg', function() {

    before(function() {
        fs.rmSync(dirBase, { recursive: true, force: true })
        fs.mkdirSync(dirBase, { recursive: true })
    })

    after(async function() {
        for (let w of ws) {
            await w.close()
        }
        fs.rmSync(dirBase, { recursive: true, force: true })
    })

    for (let [group, shapes] of [
        ['thrown values that can not be converted by String()', shapesNew],
        ['thrown plain objects (message is the JSON text)', shapesObj],
        ['thrown values without any message (fixed wording unknown error)', shapesNoMsg],
        ['thrown values with a cause or a list of errors', shapesCause],
        ['thrown values converted as before', shapesSame],
    ]) {

        describe(group, function() {

            //整批性站點(讀取側): reject為拋出之原物件(R-DIAG-01規則4), 'error'事件恰一次且訊息為字串, 無'error handler threw'之診斷輸出
            for (let [site, run] of [
                ['select', (w) => w.select()],
                ['selectByPk', (w) => w.selectByPk('s')],
                ['delAll', (w) => w.delAll()],
            ]) {
                for (let s of shapes) {
                    it(`${site}(decode): ${s.name} -> 'error' event once with a string message, reject value is the thrown value`, async function() {
                        let { w, evs, logs } = mkW()
                        await w.insert({ id: 's', v: 1 })
                        let thrown
                        let r = await withDecodeError(() => {
                            thrown = s.mk()
                            return thrown
                        }, () => settle(run(w)))
                        assert.ok('err' in r, 'should reject')
                        if (s.same) {
                            assert.ok(r.err === thrown, 'reject value is the thrown object as is')
                        }
                        if (s.isErr) {
                            assert.ok(r.err instanceof Error, 'reject value is an Error')
                            assert.ok(r.err !== thrown, 'reject value is not the unreadable value itself')
                        }
                        assert.strictEqual(evs.length, 1, `error event should be emitted exactly once: ${JSON.stringify(evs.map((v) => v.msg))}`)
                        assert.strictEqual(evs[0].mode, site)
                        checkMsg(evs[0].msg, s.msgWhole !== undefined ? s.msgWhole : s.msg)
                        assert.deepStrictEqual(logs.filter((v) => v.includes('handler threw')), [], 'emitting the error event must not throw')
                    })
                }
            }

            //逐筆站點: save更新與del讀取時解碼失敗, 結果之err為字串, 事件恰一次
            for (let [site, run, ev] of [
                ['save(update)', (w) => w.save([{ id: 's', v: 2 }]), 'save'],
                ['del', (w) => w.del([{ id: 's' }]), 'del'],
            ]) {
                for (let s of shapes) {
                    it(`${site}(decode): ${s.name} -> per-item err is a string, 'error' event once`, async function() {
                        let { w, evs, logs } = mkW()
                        await w.insert({ id: 's', v: 1 })
                        let r = await withDecodeError(s.mk, () => settle(run(w)))
                        assert.ok('ok' in r, `should resolve with per-item results: ${String(r.err && r.err.message)}`)
                        assert.strictEqual(r.ok.length, 1)
                        assert.strictEqual(r.ok[0].ok, 0)
                        checkMsg(r.ok[0].err, s.msg)
                        assert.strictEqual(evs.length, 1, `error event should be emitted exactly once: ${JSON.stringify(evs.map((v) => v.msg))}`)
                        assert.strictEqual(evs[0].mode, ev)
                        assert.strictEqual(evs[0].msg, r.ok[0].err, 'event message is the per-item err')
                        assert.deepStrictEqual(logs.filter((v) => v.includes('handler threw')), [])
                    })
                }
            }

            //編碼站點: save逐筆(結果之err)與insert、insertBulk整批(reject之訊息後綴)
            for (let s of shapes) {
                it(`save(encode): ${s.name} -> per-item err is a string, 'error' event once`, async function() {
                    let { w, evs, logs } = mkW()
                    curMk = s.mk
                    let r = await settle(w.save([{ id: 'a', v: new Boom() }]))
                    assert.ok('ok' in r, `should resolve with per-item results: ${String(r.err && r.err.message)}`)
                    assert.strictEqual(r.ok[0].ok, 0)
                    checkMsg(r.ok[0].err, s.msg)
                    assert.strictEqual(evs.length, 1)
                    assert.strictEqual(evs[0].msg, r.ok[0].err)
                    assert.deepStrictEqual(logs.filter((v) => v.includes('handler threw')), [])
                })
                for (let [site, run] of [
                    ['insert', (w) => w.insert({ id: 'a', v: new Boom() })],
                    ['insertBulk', (w) => w.insertBulk([{ id: 'a', v: new Boom() }])],
                ]) {
                    it(`${site}(encode): ${s.name} -> rejects with the fixed prefix and a string suffix, 'error' event once`, async function() {
                        let { w, evs, logs } = mkW()
                        curMk = s.mk
                        let r = await settle(run(w))
                        assert.ok('err' in r, 'should reject')
                        assert.ok(r.err instanceof Error)
                        let prefix = `can not ${site} by data[0], `
                        checkMsg(r.err.message, s.msg, prefix)
                        assert.strictEqual(r.err.message.startsWith(prefix), true, `reject message should keep the fixed prefix: ${r.err.message}`)
                        assert.strictEqual(evs.length, 1)
                        assert.strictEqual(evs[0].mode, site)
                        assert.strictEqual(evs[0].msg, r.err.message)
                        assert.deepStrictEqual(logs.filter((v) => v.includes('handler threw')), [])
                    })
                }
            }

        })

    }

    //獨立群組: 補上之固定詞彙unknown error不經diag.mask(dspec診斷輸出與遮罩D3: 固定字串經遮罩若恰含秘密子字串即被挖空而可反推)
    //本套件無憑證類選項(秘密來源只有儲存路徑, 屬診斷輸出用之detail清單; 對外之reject清單恆為空, 公開介面下diag.mask('unknown error')恆原樣, 無從以密碼建實例),
    //故以src之原文產生一份變體(唯一差異: getDiagSecrets之import換為包裝, 於宣告中另加password), 模擬「宣告之密碼恰為error、unknown、unknown error」之情形;
    //outMsg、getErrMsg與全部站點皆為src原文, 變體之差異只有秘密清單(src之import恰一處, 否則本群組失敗)
    describe('the fixed wording unknown error is not masked (declared password equal to or inside the wording)', function() {

        let dirVar = path.join(dirBase, 'variant')
        let WOrmV = null

        before(async function() {
            fs.mkdirSync(dirVar, { recursive: true })
            let src = fs.readFileSync(path.join(__dirname, '..', 'src', 'WOrmLmdb.mjs'), 'utf8')
            let line = 'import getDiagSecrets from \'wsemi/src/getDiagSecrets.mjs\''
            assert.strictEqual(src.split(line).length - 1, 1, 'the import of getDiagSecrets should appear exactly once in src')
            fs.writeFileSync(path.join(dirVar, 'WOrmLmdb.mjs'), src.replace(line, () => 'import getDiagSecrets from \'./getDiagSecretsPw.mjs\''))
            for (let f of fs.readdirSync(path.join(__dirname, '..', 'src')).filter((v) => v !== 'WOrmLmdb.mjs')) {
                fs.copyFileSync(path.join(__dirname, '..', 'src', f), path.join(dirVar, f))
            }
            fs.writeFileSync(path.join(dirVar, 'getDiagSecretsPw.mjs'), [
                'import getDiagSecrets from \'wsemi/src/getDiagSecrets.mjs\'',
                'export default (src, opt) => getDiagSecrets({ ...src, password: globalThis.__errmsgPw }, opt)',
                '',
            ].join('\n'))
            WOrmV = (await import(pathToFileURL(path.join(dirVar, 'WOrmLmdb.mjs')).href)).default
        })

        //mkWv, 以宣告之密碼pw建立變體實例(getDiagSecrets於建構時呼叫一次)
        let mkWv = (pw) => {
            globalThis.__errmsgPw = pw
            try {
                return mkW(WOrmV)
            }
            finally {
                delete globalThis.__errmsgPw
            }
        }

        //withMkdirError, backup內建立暫存子資料夾(fs.mkdirSync單一引數, 名稱以.backup-起首)之外來失敗
        let withMkdirError = async(mk, fn) => {
            let orig = fs.mkdirSync
            fs.mkdirSync = function(p, ...rest) {
                if (rest.length === 0 && path.basename(String(p)).startsWith('.backup-')) {
                    throw mk()
                }
                return orig.call(this, p, ...rest)
            }
            try {
                return await fn()
            }
            finally {
                fs.mkdirSync = orig
            }
        }

        for (let pw of ['error', 'unknown', 'unknown error']) {

            describe(`declared password: ${pw}`, function() {

                //kinds: 無訊息之外來值(補上固定詞彙, 不遮) / 訊息含密碼之外來值(照常遮罩, 證明宣告生效且遮罩未被關掉)
                let kinds = [
                    { name: 'no message', mk: () => '', msg: 'unknown error' },
                    { name: 'message contains the password', mk: () => new Error(`denied for ${pw}`), msg: 'denied for ***' },
                ]

                for (let k of kinds) {

                    //逐筆站點(解碼接縫): err與'error'事件之訊息為同一字串
                    for (let [site, run, ev] of [
                        ['save(update)', (w) => w.save([{ id: 's', v: 2 }]), 'save'],
                        ['del', (w) => w.del([{ id: 's' }]), 'del'],
                    ]) {
                        it(`${site}(decode), ${k.name}: per-item err and 'error' event message are ${JSON.stringify(k.msg)}`, async function() {
                            let { w, evs } = mkWv(pw)
                            await w.insert({ id: 's', v: 1 })
                            let r = await withDecodeError(k.mk, () => settle(run(w)))
                            assert.ok('ok' in r, 'should resolve with per-item results')
                            assert.strictEqual(r.ok[0].ok, 0)
                            assert.strictEqual(r.ok[0].err, k.msg)
                            assert.strictEqual(evs.length, 1)
                            assert.strictEqual(evs[0].mode, ev)
                            assert.strictEqual(evs[0].msg, k.msg)
                        })
                    }

                    //逐筆站點(編碼接縫)
                    it(`save(encode), ${k.name}: per-item err and 'error' event message are ${JSON.stringify(k.msg)}`, async function() {
                        let { w, evs } = mkWv(pw)
                        curMk = k.mk
                        let r = await settle(w.save([{ id: 'a', v: new Boom() }]))
                        assert.ok('ok' in r, 'should resolve with per-item results')
                        assert.strictEqual(r.ok[0].err, k.msg)
                        assert.strictEqual(evs.length, 1)
                        assert.strictEqual(evs[0].msg, k.msg)
                    })

                    //整批站點(編碼接縫): 固定前綴加訊息後綴, 前綴為固定詞彙不遮, 後綴依規則
                    it(`insert(encode), ${k.name}: reject message and 'error' event message end with ${JSON.stringify(k.msg)}`, async function() {
                        let { w, evs } = mkWv(pw)
                        curMk = k.mk
                        let r = await settle(w.insert({ id: 'a', v: new Boom() }))
                        assert.ok('err' in r, 'should reject')
                        assert.strictEqual(r.err.message, `can not insert by data[0], ${k.msg}`)
                        assert.strictEqual(evs.length, 1)
                        assert.strictEqual(evs[0].msg, r.err.message)
                    })

                    //整批站點(讀取, 解碼接縫): 'error'事件之訊息取自遮罩後之錯誤值, 補上之固定詞彙不遮
                    it(`select(decode), ${k.name}: 'error' event message is ${JSON.stringify(k.msg)}`, async function() {
                        let { w, evs } = mkWv(pw)
                        await w.insert({ id: 's', v: 1 })
                        let r = await withDecodeError(k.mk, () => settle(w.select()))
                        assert.ok('err' in r, 'should reject')
                        assert.strictEqual(evs.length, 1)
                        assert.strictEqual(evs[0].msg, k.msg)
                    })

                    //backup: 暫存子資料夾建立時之外來失敗, 固定前綴加訊息後綴
                    it(`backup, ${k.name}: reject message and 'error' event message are ${JSON.stringify(`can not backup, ${k.msg}`)}`, async function() {
                        let { w, evs } = mkWv(pw)
                        let t = path.join(dirBase, `bk${++nCl}`)
                        let r = await withMkdirError(k.mk, () => settle(w.backup(t)))
                        assert.ok('err' in r, 'should reject')
                        assert.strictEqual(r.err.message, `can not backup, ${k.msg}`)
                        assert.strictEqual(evs.length, 1)
                        assert.strictEqual(evs[0].msg, r.err.message)
                        assert.strictEqual(fs.existsSync(t), false, 'the target folder created by this call is removed')
                    })

                }

            })

        }

    })

})
