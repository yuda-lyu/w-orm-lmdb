import assert from 'assert/strict'
import fs from 'fs'
import path from 'path'
import { open } from 'lmdb'
import WOrm from '../src/WOrmLmdb.mjs'


//rulebook R-ROWUNIT-01: 補主鍵以陣列之元素為單位, 同一物件於一批內出現多次而未帶主鍵者各自為一列
//rulebook R-UNDEF-01: insert、insertBulk、save之值為undefined之欄視為未給, 不存入、不計為變更; 給了之物件欄內者不存入該鍵, 陣列之元素存為null
//rulebook R-EMPTYROW-01: [{}]為一列沒有主鍵之資料, 不是無數據
//rulebook R-EMPTYOPT-01: 無數據時仍檢核選項
//rulebook R-SAMEPK-01: save同批同主鍵依輸入次序套用, 以最後一筆為準
//  每案使用全新資料庫資料夾, 寫入結果一律於關閉後以lmdb直讀資料庫驗證


let MSG_DATA = 'invalid data: must be a readable value'

//OPTIONS, 收選項之寫入入口與其選項
let OPTIONS = [['save', 'autoInsert'], ['save', 'merge'], ['insert', 'returnList']]

//save各筆之結果: 新增、更新、內容相同、未命中
let INS = { n: 1, nInserted: 1, nModified: 0, ok: 1 }
let MOD = { n: 1, nInserted: 0, nModified: 1, ok: 1 }
let SAME = { n: 1, nInserted: 0, nModified: 0, ok: 1 }
let NONE = { n: 0, nInserted: 0, nModified: 0, ok: 1 }

//reUuid, genIDSeq所產生之主鍵
let reUuid = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[0-9a-f]{4}-[0-9a-f]{12}$/

let revoked = () => {
    let r = Proxy.revocable({}, {})
    r.revoke()
    return r.proxy
}


describe('unit-rowinput', function() {
    let url = './test/_tmp/rowinput'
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

    //errs, 只取error事件之[操作別, 訊息]
    let errs = (c) => c.evs.filter((v) => v[0] === 'error').map((v) => [v[1], v[3]])

    //rej, 須reject, 回傳其錯誤訊息
    let rej = async (p) => {
        let r = await p.then((v) => ({ v }), (err) => ({ err }))
        assert.ok('err' in r, `應reject而實際resolve: ${JSON.stringify(r.v)}`)
        return r.err instanceof Error ? r.err.message : r.err
    }

    //expRows, 驗證各列之主鍵皆為自動產生且互不相同, 其餘欄位逐列相同(自動產生之主鍵依產生次序遞增, 故依主鍵排序即為輸入次序)
    let expRows = (rows, wants) => {
        assert.equal(rows.length, wants.length)
        assert.equal(new Set(rows.map((v) => v.id)).size, wants.length)
        rows.forEach((v) => assert.match(v.id, reUuid))
        assert.deepEqual(rows.map((v) => {
            let { id, ...r } = v
            return r
        }), wants)
    }


    describe('R-ROWUNIT-01: the same object several times in one batch', function() {

        //makes, 未帶主鍵之各種形態
        let makes = [
            ['no id key', () => ({ name: 'x' })],
            ['id undefined', () => ({ id: undefined, name: 'x' })],
            ['id null', () => ({ id: null, name: 'x' })],
            ['id empty string', () => ({ id: '', name: 'x' })],
            ['inherited id', () => Object.assign(Object.create({ id: 'a9' }), { name: 'x' })],
        ]

        for (let [nm, make] of makes) {

            for (let op of ['insert', 'insertBulk']) {
                it(`${op}, ${nm}: two rows, two keys`, async function() {
                    let c = mk()
                    let row = make()
                    assert.deepEqual(await c.wo[op]([row, row]), { n: 2, nInserted: 2, ok: 1 })
                    assert.deepEqual(errs(c), [])
                    assert.deepEqual(row, make()) //呼叫端之物件不被補值
                    expRows(await c.raw(), [{ name: 'x' }, { name: 'x' }])
                })
            }

            it(`save, ${nm}: both rows are inserted`, async function() {
                let c = mk()
                let row = make()
                assert.deepEqual(await c.wo.save([row, row]), [INS, INS])
                assert.deepEqual(errs(c), [])
                assert.deepEqual(row, make())
                expRows(await c.raw(), [{ name: 'x' }, { name: 'x' }])
            })

        }

        it('insert with returnList: every occurrence counts, also when other rows are in between', async function() {
            let c = mk()
            let row = { name: 'x' }
            let r = await c.wo.insert([row, { name: 'y' }, row, row], { returnList: true })
            assert.deepEqual(r.map((v) => v.nInserted), [1, 1, 1, 1])
            expRows(await c.raw(), [{ name: 'x' }, { name: 'y' }, { name: 'x' }, { name: 'x' }])
        })

        for (let op of ['insert', 'insertBulk', 'save']) {

            it(`${op}: a row that is also a nested value of another row: the nested value gets no id`, async function() {
                let c = mk()
                let row = { name: 'x' }
                await c.wo[op]([{ id: 'p', child: row }, row])
                let rows = await c.raw()
                assert.deepEqual(rows.filter((v) => v.id === 'p'), [{ id: 'p', child: { name: 'x' } }])
                expRows(rows.filter((v) => v.id !== 'p'), [{ name: 'x' }])
            })

            it(`${op}: the change event carries separate rows`, async function() {
                let c = mk()
                let row = { name: 'x' }
                await c.wo[op]([row, row])
                let data = c.evs.filter((v) => v[0] === 'change' && v[1] === op)[0][2]
                assert.equal(data.length, 2)
                assert.notEqual(data[0], data[1])
                assert.notEqual(data[0].id, data[1].id)
            })

            it(`${op}: autoGenPk false rejects the whole batch`, async function() {
                let c = mk({ autoGenPk: false })
                let row = { name: 'x' }
                let msg = `can not ${op} by data[0] without valid id when autoGenPk is false`
                assert.equal(await rej(c.wo[op]([row, row])), msg)
                assert.deepEqual(errs(c), [[op, msg]])
                assert.deepEqual(await c.raw(), [])
            })

            it(`${op}: a nested object used by two rows is stored in both`, async function() {
                let c = mk()
                let sub = { k: 1, list: [1, { m: 2 }] }
                await c.wo[op]([{ id: 'a', sub }, { id: 'b', sub }])
                assert.deepEqual(await c.raw(), [{ id: 'a', sub }, { id: 'b', sub }])
            })

        }

        it('an object with a valid id twice: insert skips the second, insertBulk rejects, save finds the content unchanged', async function() {
            let c = mk()
            let row = { id: 'a', name: 'x' }
            assert.deepEqual((await c.wo.insert([row, row], { returnList: true })).map((v) => v.nInserted), [1, 0])
            assert.equal(await rej(c.wo.insertBulk([{ id: 'b' }, row, row])), 'can not insertBulk by existed id[a]')
            let row2 = { id: 'c', name: 'y' }
            assert.deepEqual(await c.wo.save([row2, row2]), [INS, SAME])
            assert.deepEqual(await c.raw(), [{ id: 'a', name: 'x' }, { id: 'c', name: 'y' }])
        })

        it('del: the same object twice is looked up twice', async function() {
            let c = mk()
            await c.wo.insert([{ id: 'a' }, { id: 'b' }])
            let row = { id: 'a' }
            assert.deepEqual((await c.wo.del([row, row])).map((v) => [v.n, v.nDeleted, v.ok]), [[1, 1, 1], [0, 0, 1]])
            assert.deepEqual(await c.raw(), [{ id: 'b' }])
        })

    })


    describe('R-UNDEF-01: save treats a field whose value is undefined as not given', function() {

        for (let autoInsert of [true, false]) {

            it(`existing row, autoInsert ${autoInsert}: the stored value stays, the other fields are written`, async function() {
                let c = mk()
                await c.wo.insert({ id: 'a', name: 'n', value: 1 })
                let v = { id: 'a', name: undefined, other: undefined, value: 2 }
                assert.deepEqual(await c.wo.save(v, { autoInsert }), [MOD])
                assert.deepEqual(Object.keys(v), ['id', 'name', 'other', 'value']) //呼叫端之物件不被改寫
                assert.deepEqual(await c.raw(), [{ id: 'a', name: 'n', value: 2 }])
            })

            it(`existing row, autoInsert ${autoInsert}: a field the row does not have, given as undefined, is no change`, async function() {
                let c = mk()
                await c.wo.insert({ id: 'a', name: 'n', meta: { x: 1 }, list: [{ m: 1 }] })
                assert.deepEqual(await c.wo.save({ id: 'a', other: undefined }, { autoInsert }), [SAME])
                assert.deepEqual(await c.wo.save({ id: 'a', name: 'n', other: undefined }, { autoInsert }), [SAME])
                assert.deepEqual(await c.wo.save({ id: 'a', meta: { x: 1, y: undefined }, list: [{ m: 1, k: undefined }] }, { autoInsert }), [SAME])
                assert.deepEqual(await c.wo.save({ id: 'a', name: undefined, meta: undefined, list: undefined }, { autoInsert }), [SAME])
                assert.deepEqual(await c.raw(), [{ id: 'a', name: 'n', meta: { x: 1 }, list: [{ m: 1 }] }])
            })

        }

        it('a new row is stored without the key, saving the same content again is no change', async function() {
            let c = mk()
            let make = () => ({ id: 'a', name: undefined, value: 1, meta: { x: undefined, y: 1 }, list: [undefined, { k: undefined }] })
            assert.deepEqual(await c.wo.save(make()), [INS])
            assert.deepEqual(await c.wo.save(make()), [SAME])
            assert.deepEqual(await c.wo.save({ name: undefined }), [INS])
            let rows = await c.raw()
            assert.deepEqual(rows.filter((v) => v.id === 'a'), [{ id: 'a', value: 1, meta: { y: 1 }, list: [null, {}] }])
            expRows(rows.filter((v) => v.id !== 'a'), [{}])
        })

        it('within one batch the comparison is the same as in separate calls', async function() {
            let c = mk()
            let make = () => ({ id: 'a', name: undefined, value: 1, meta: { x: undefined } })
            assert.deepEqual(await c.wo.save([make(), make(), { id: 'a', value: 1 }, { id: 'a', other: undefined }, { ...make(), value: 2 }, { id: 'a', value: 2 }]), [INS, SAME, SAME, SAME, MOD, SAME])
            assert.deepEqual(await c.raw(), [{ id: 'a', value: 2, meta: {} }])
        })

        it('no such row, autoInsert false: n is 0 and nothing is written', async function() {
            let c = mk()
            assert.deepEqual(await c.wo.save({ id: 'a', name: undefined }, { autoInsert: false }), [NONE])
            assert.deepEqual(await c.raw(), [])
        })

        it('null is a value: it is written', async function() {
            let c = mk()
            await c.wo.insert({ id: 'a', name: 'n', meta: { x: 1 } })
            assert.deepEqual(await c.wo.save({ id: 'a', name: null, meta: { x: null }, other: null }), [MOD])
            assert.deepEqual(await c.raw(), [{ id: 'a', name: null, meta: { x: null }, other: null }])
        })

        it('nested: a key given as undefined is not stored and its stored value is not kept', async function() {
            let c = mk()
            await c.wo.insert({ id: 'a', meta: { x: 5, y: { p: 1 } }, keep: 1 })
            let make = () => ({ id: 'a', meta: { x: undefined, y: { p: undefined, q: 2 }, z: { r: undefined } } })
            assert.deepEqual(await c.wo.save(make()), [MOD])
            assert.deepEqual(await c.wo.save(make()), [SAME])
            assert.deepEqual(await c.raw(), [{ id: 'a', meta: { y: { q: 2 }, z: {} }, keep: 1 }])
        })

        it('an array element given as undefined is stored as null, the stored element is not kept', async function() {
            let c = mk()
            await c.wo.insert({ id: 'a', list: [1, { m: 2 }] })
            assert.deepEqual(await c.wo.save({ id: 'a', list: [undefined, { m: undefined }, undefined, 4], hole: [1, , 3] }), [MOD]) // eslint-disable-line no-sparse-arrays
            assert.deepEqual(await c.wo.save({ id: 'a', list: [undefined, {}, null, 4], hole: [1, undefined, 3] }), [SAME])
            assert.deepEqual(await c.wo.save({ id: 'a', hole: [undefined, undefined] }), [MOD])
            assert.deepEqual(await c.raw(), [{ id: 'a', list: [null, {}, null, 4], hole: [null, null] }])
        })

        it('a field of a class instance whose value is undefined is not stored, methods and inherited values do not matter', async function() {
            class Meta {
                constructor(x) {
                    this.x = x
                    this.y = 1
                }

                get z() {
                    return 'z'
                }
            }
            let c = mk()
            assert.deepEqual(await c.wo.save([{ id: 'a', meta: new Meta(undefined) }, { id: 'b', meta: { deep: [new Meta(undefined), new Meta(2)] } }]), [INS, INS])
            assert.deepEqual(await c.raw(), [{ id: 'a', meta: { y: 1 } }, { id: 'b', meta: { deep: [{ y: 1 }, { x: 2, y: 1 }] } }])
        })

        it('the rows in the change event are the input as given', async function() {
            let c = mk()
            await c.wo.save([{ id: 'a', name: undefined, value: 1 }])
            assert.deepEqual(c.evs.map((v) => [v[1], v[2]]), [['insert', [{ id: 'a', name: undefined, value: 1 }]], ['save', [{ id: 'a', name: undefined, value: 1 }]]])
        })

    })


    describe('R-UNDEF-01: insert and insertBulk do not store a field whose value is undefined', function() {

        //make, 各層皆有undefined之列; want, 儲存後之列
        let make = (id) => ({ id, name: undefined, value: 1, meta: { x: undefined, z: { p: undefined, q: 1 } }, list: [{ k: undefined, m: 2 }, undefined, 3] })
        let want = (id) => ({ id, value: 1, meta: { z: { q: 1 } }, list: [{ m: 2 }, null, 3] })

        for (let op of ['insert', 'insertBulk']) {

            for (let ids of [['a'], ['a', 'b', 'c']]) {
                it(`${op}, ${ids.length} row(s): the keys are left out at any depth, array elements stay as null`, async function() {
                    let c = mk()
                    let vs = ids.map(make)
                    assert.deepEqual(await c.wo[op](vs), { n: ids.length, nInserted: ids.length, ok: 1 })
                    assert.deepEqual(errs(c), [])
                    assert.deepEqual(vs, ids.map(make)) //呼叫端之物件不被改寫
                    assert.deepEqual(await c.wo.save(vs), ids.map(() => SAME)) //以同一內容儲存為未變更
                    assert.deepEqual(await c.raw(), ids.map(want))
                })
            }

            it(`${op}: only undefined fields: a row with nothing but the generated id`, async function() {
                let c = mk()
                assert.deepEqual(await c.wo[op]({ id: undefined, name: undefined }), { n: 1, nInserted: 1, ok: 1 })
                expRows(await c.raw(), [{}])
            })

            it(`${op}: null and values of other types are stored unchanged`, async function() {
                let c = mk()
                let vs = ['a', 'b'].map((id) => ({ id, s: '', z: 0, f: false, nul: null, o: { 'a': [], 'n': null, '': 1 }, e: {}, b: 1.5, constructor: 'c' }))
                await c.wo[op](vs)
                assert.deepEqual(await c.raw(), vs)
            })

        }

    })


    describe('R-EMPTYROW-01: an array whose only element is an object without own fields is one row without key', function() {

        class NoField {
            get name() {
                return 'n'
            }
        }

        //makes, 沒有自有可列舉欄位之物件
        let makes = [
            ['{}', () => ({})],
            ['Object.create(null)', () => Object.create(null)],
            ['class instance without fields', () => new NoField()],
            ['only a non-enumerable id', () => Object.defineProperty({}, 'id', { value: 'a9', enumerable: false })],
            ['only a Symbol key', () => ({ [Symbol('s')]: 1 })],
            ['Proxy of {}', () => new Proxy({}, {})],
        ]

        for (let [nm, make] of makes) {

            for (let op of ['insert', 'insertBulk']) {
                it(`${op}([${nm}]): one row with a generated key`, async function() {
                    let c = mk()
                    assert.deepEqual(await c.wo[op]([make()]), { n: 1, nInserted: 1, ok: 1 })
                    assert.deepEqual(errs(c), [])
                    expRows(await c.raw(), [{}])
                })
            }

            it(`save([${nm}]): one row with a generated key`, async function() {
                let c = mk()
                assert.deepEqual(await c.wo.save([make()]), [INS])
                assert.deepEqual(errs(c), [])
                expRows(await c.raw(), [{}])
            })

            for (let op of ['insert', 'insertBulk', 'save']) {
                it(`${op}([${nm}]), autoGenPk false: rejects, one error event`, async function() {
                    let c = mk({ autoGenPk: false })
                    let msg = `can not ${op} by data[0] without valid id when autoGenPk is false`
                    assert.equal(await rej(c.wo[op]([make()])), msg)
                    assert.deepEqual(errs(c), [[op, msg]])
                    assert.deepEqual(await c.raw(), [])
                })
            }

            for (let autoGenPk of [true, false]) {
                it(`del([${nm}]), autoGenPk ${autoGenPk}: that row is ok 0 with err, nothing is deleted`, async function() {
                    let c = mk({ autoGenPk })
                    await c.wo.insert({ id: 'a9' })
                    let msg = 'invalid id: not a string at [data[0].id]'
                    assert.deepEqual(await c.wo.del([make()]), [{ n: 0, nDeleted: 0, ok: 0, err: msg }])
                    assert.deepEqual(errs(c), [['del', msg]])
                    assert.deepEqual(await c.raw(), [{ id: 'a9' }])
                })
            }

        }

        it('insert([{}]) with returnList: one element', async function() {
            let c = mk()
            assert.deepEqual(await c.wo.insert([{}], { returnList: true }), [{ n: 1, nInserted: 1, ok: 1 }])
        })

        it('save([{}]) with autoInsert false: no such row', async function() {
            let c = mk()
            assert.deepEqual(await c.wo.save([{}], { autoInsert: false }), [NONE])
            assert.deepEqual(await c.raw(), [])
        })

        //nones, 仍為無數據者
        let nones = [
            ['{} not in an array', () => ({})],
            ['[]', () => []],
            ['[null]', () => [null]],
            ['[undefined]', () => [undefined]],
            ['[\'\']', () => ['']],
            ['[NaN]', () => [NaN]],
            ['[[]]', () => [[]]],
            ['[hole]', () => new Array(1)],
            ['5', () => 5],
            ['null', () => null],
            ['undefined', () => undefined],
        ]

        let aggr = { n: 0, nInserted: 0, ok: 1 }
        for (let [op, want] of [['insert', aggr], ['insertBulk', aggr], ['save', []], ['del', []]]) {

            it(`${op}: the other forms of no data keep the empty result without event`, async function() {
                for (let autoGenPk of [true, false]) {
                    let c = mk({ autoGenPk })
                    for (let [nm, make] of nones) {
                        assert.deepEqual(await c.wo[op](make()), want, nm)
                    }
                    assert.deepEqual(c.evs, [])
                    assert.deepEqual(await c.raw(), [])
                }
            })

            it(`${op}: an array whose length or only element throws while being read is unreadable, not no data`, async function() {
                let makes = [
                    () => Object.defineProperty([], 0, {
                        get() {
                            throw new Error('element TRAP')
                        },
                        enumerable: true,
                    }),
                    () => new Proxy([{}], {
                        get(t, k) {
                            if (k === 'length') {
                                throw new Error('length TRAP')
                            }
                            return t[k]
                        },
                    }),
                    () => [revoked()],
                ]
                let c = mk()
                for (let make of makes) {
                    assert.equal(await rej(c.wo[op](make())), MSG_DATA)
                }
                assert.deepEqual(c.evs, makes.map(() => ['error', op, null, MSG_DATA]))
                assert.deepEqual(await c.raw(), [])
            })

        }

    })


    describe('R-EMPTYOPT-01: the options are checked even when there is no data', function() {

        //bads, 不可讀之選項
        let bads = [
            ['option is a revoked Proxy', () => revoked(), () => 'invalid option: must be a readable value'],
            ['the option throws while being read', (key) => Object.defineProperty({}, key, {
                get() {
                    throw new Error('getter TRAP')
                },
                enumerable: true,
            }), (key) => `invalid option.${key}: must be a readable value`],
        ]

        let empties = [['[]', () => []], ['{}', () => ({})], ['[null]', () => [null]], ['5', () => 5], ['undefined', () => undefined]]

        for (let [op, key] of OPTIONS) {
            for (let [nm, make, msgOf] of bads) {
                it(`${op}, option.${key}, ${nm}: rejects as with data, one error event with null data`, async function() {
                    let c = mk()
                    let msg = msgOf(key)
                    assert.equal(await rej(c.wo[op]([{ id: 'a' }], make(key))), msg) //有數據時
                    for (let [nmE, mkE] of empties) {
                        assert.equal(await rej(c.wo[op](mkE(), make(key))), msg, nmE)
                    }
                    assert.deepEqual(c.evs, [null, ...empties].map(() => ['error', op, null, msg]))
                    assert.deepEqual(await c.raw(), [])
                })
            }
        }

        it('save with no data and readable options of any type: [] without event', async function() {
            let c = mk()
            for (let option of [undefined, null, 5, {}, { autoInsert: true }, { autoInsert: false }, { autoInsert: 'x' }, { other: revoked() }]) {
                assert.deepEqual(await c.wo.save([], option), [])
            }
            assert.deepEqual(c.evs, [])
        })

        it('save with no data that is unreadable reports the data, also when the option is unreadable', async function() {
            let c = mk()
            assert.equal(await rej(c.wo.save(revoked(), revoked())), MSG_DATA)
            assert.deepEqual(c.evs, [['error', 'save', null, MSG_DATA]])
        })

    })


    describe('R-SAMEPK-01: save with the same id several times in one batch', function() {

        it('applied in the order of the input, the last one wins and keeps the fields it does not give', async function() {
            let c = mk()
            assert.deepEqual(await c.wo.save([{ id: 'a', x: 1, y: 1 }, { id: 'b', x: 9 }, { id: 'a', x: 2 }, { id: 'a', x: 3, z: 3 }]), [INS, INS, MOD, MOD])
            assert.deepEqual(await c.raw(), [{ id: 'a', x: 3, y: 1, z: 3 }, { id: 'b', x: 9 }])
        })

        it('a later row whose field is undefined keeps what the earlier row wrote', async function() {
            let c = mk()
            assert.deepEqual(await c.wo.save([{ id: 'a', x: 1 }, { id: 'a', x: undefined, y: 2 }, { id: 'a', x: undefined, y: undefined }]), [INS, MOD, SAME])
            assert.deepEqual(await c.raw(), [{ id: 'a', x: 1, y: 2 }])
        })

    })


    describe('R-UNDEF-01: option.merge false, Map and Set, rows written by earlier versions', function() {

        let OVER = { merge: false }

        //mkOld, 先不經本套件寫入各列(舊版會存入值為undefined之欄), 再建立實例
        let mkOld = async (rows) => {
            let db = openRaw(`c${nCase + 1}`)
            for (let v of rows) {
                await db.put(v.id, v)
            }
            await db.close()
            return mk()
        }

        it('option.merge false: a field given as undefined is not kept, neither the key nor the stored value', async function() {
            let c = mk()
            await c.wo.insert({ id: 'a', name: 'n', value: 1, meta: { x: 1, y: 1 } })
            let make = () => ({ id: 'a', name: undefined, value: 2, meta: { x: undefined, y: 1 }, list: [undefined, { k: undefined }] })
            let v = make()
            assert.deepEqual(await c.wo.save(v, OVER), [MOD])
            assert.deepEqual(v, make()) //呼叫端之物件不被改寫
            assert.deepEqual(await c.wo.save(make(), OVER), [SAME])
            assert.deepEqual(await c.wo.save({ id: 'a', value: 2, meta: { y: 1 }, list: [null, {}] }, OVER), [SAME])
            assert.deepEqual(await c.raw(), [{ id: 'a', value: 2, meta: { y: 1 }, list: [null, {}] }])
        })

        it('option.merge false: removing a stored field by giving undefined is a change', async function() {
            let c = mk()
            await c.wo.insert({ id: 'a', name: 'n', value: 1 })
            assert.deepEqual(await c.wo.save({ id: 'a', name: undefined, value: 1 }, OVER), [MOD])
            assert.deepEqual(await c.raw(), [{ id: 'a', value: 1 }])
        })

        it('option.merge false: a new row is stored without the key, within one batch the comparison is the same', async function() {
            let c = mk()
            let make = () => ({ id: 'a', name: undefined, value: 1 })
            assert.deepEqual(await c.wo.save([make(), make(), { id: 'a', value: 1 }, { ...make(), value: 2 }], OVER), [INS, SAME, SAME, MOD])
            assert.deepEqual(await c.raw(), [{ id: 'a', value: 2 }])
        })

        for (let [op, opt] of [['insert'], ['insertBulk'], ['save'], ['save', OVER]]) {
            it(`${op}${opt ? ', option.merge false' : ''}: an entry of a Map whose value is undefined is not stored, an undefined value of a Set is stored as null`, async function() {
                let c = mk()
                await c.wo[op]([{ id: 'a', m: new Map([['x', undefined], ['y', 1], ['z', { p: undefined, q: 1 }]]), s: new Set([undefined, 1]) }], opt)
                assert.deepEqual(errs(c), [])
                assert.deepEqual(await c.raw(), [{ id: 'a', m: new Map([['y', 1], ['z', { q: 1 }]]), s: [null, 1] }])
            })
        }

        for (let op of ['insert', 'insertBulk']) {

            it(`${op}: the change event carries the input as given, the result of select has no such key`, async function() {
                let c = mk()
                await c.wo[op]([{ id: 'a', name: undefined, value: 1 }])
                assert.deepEqual(c.evs.map((v) => [v[1], v[2]]), [[op, [{ id: 'a', name: undefined, value: 1 }]]])
                assert.deepEqual(await c.wo.select(), [{ id: 'a', value: 1 }])
                assert.deepEqual(await c.wo.selectByPk('a'), { id: 'a', value: 1 })
            })

            it(`${op}: a row that can not be encoded still rejects the whole batch with its index`, async function() {
                let c = mk()
                let msg = await rej(c.wo[op]([{ id: 'a', x: undefined }, { id: 'b', x: undefined, big: 2n ** 70n }]))
                assert.ok(msg.startsWith(`can not ${op} by data[1], `), msg)
                assert.deepEqual(errs(c), [[op, msg]])
                assert.deepEqual(await c.raw(), [])
            })

        }

        for (let [nm, opt] of [['merge', {}], ['option.merge false', OVER]]) {

            it(`${nm}: the same row saved twice at the same time: one inserts, the other finds the same content`, async function() {
                let c = mk()
                let make = () => ({ id: 'a', x: undefined, y: 1 })
                assert.deepEqual(await Promise.all([c.wo.save(make(), opt), c.wo.save(make(), opt)]), [[INS], [SAME]])
                assert.deepEqual(await c.raw(), [{ id: 'a', y: 1 }])
            })

            it(`${nm}: a row holding an undefined field from an earlier version: same content is no change, the next real change removes the key`, async function() {
                let old = { id: 'a', x: undefined, y: 1, meta: { p: undefined, q: 1 } }
                let c = await mkOld([old, { ...old, id: 'b' }])
                assert.deepEqual(await c.wo.save([{ id: 'a', y: 1, meta: { q: 1 } }, { id: 'a', x: undefined, y: 1, meta: { q: 1 } }], opt), [SAME, SAME])
                assert.deepEqual(await c.wo.save({ id: 'b', y: 2, meta: { q: 1 } }, opt), [MOD])
                assert.deepEqual(await c.raw(), [old, { id: 'b', y: 2, meta: { q: 1 } }])
            })
        }

    })

})
