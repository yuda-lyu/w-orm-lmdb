import assert from 'assert'
import w from 'wsemi'
import WOrm from '../src/WOrmLmdb.mjs'
import withWriteLock from './tools/withWriteLock.mjs'


describe('delAll', function() {
    let rt = null
    let vans = {}
    let vget = {}

    before(async function() {

        w.fsDeleteFolder('./_db_delall')

        let url = './_db_delall'

        let wo = WOrm({ url, db: 'worm', cl: 'users' })
        await wo.insert([
            { id: 'x1', g: 'A' },
            { id: 'x2', g: 'A' },
            { id: 'x3', g: 'B' },
            { id: 'x4', g: 'B' },
            { id: 'x5', g: 'B' },
        ])

        //delAll帶find且僅部份命中, n須為實際刪除筆數而非全表筆數
        rt = null
        // vans[1] = { n: 2, nDeleted: 2, ok: 1 }
        await wo.delAll({ g: 'A' })
            .then(function(msg) {
                // console.log('delAll(find) then', msg)
                // delAll(find) then { n: 2, nDeleted: 2, ok: 1 }
                rt = msg
            })
            .catch(function(msg) {
                // console.log('delAll(find) catch', msg)
                rt = msg.toString()
            })
        vget[1] = rt

        //刪除後剩餘筆數
        vget[2] = await wo.select().then(function(msg) {
            return msg.length
        })

        //delAll帶find但無命中
        rt = null
        // vans[3] = { n: 0, nDeleted: 0, ok: 1 }
        await wo.delAll({ g: 'not-existed' })
            .then(function(msg) {
                rt = msg
            })
            .catch(function(msg) {
                rt = msg.toString()
            })
        vget[3] = rt

        //delAll不帶find, 全部刪除
        rt = null
        // vans[4] = { n: 3, nDeleted: 3, ok: 1 }
        await wo.delAll()
            .then(function(msg) {
                rt = msg
            })
            .catch(function(msg) {
                rt = msg.toString()
            })
        vget[4] = rt

        vget[5] = await wo.select().then(function(msg) {
            return msg.length
        })

        //空表再delAll
        rt = null
        // vans[6] = { n: 0, nDeleted: 0, ok: 1 }
        await wo.delAll()
            .then(function(msg) {
                rt = msg
            })
            .catch(function(msg) {
                rt = msg.toString()
            })
        vget[6] = rt

        //部份命中時, 主鍵與物件原型屬性同名(constructor、toString、__proto__)之不符條件者不得被刪除
        await wo.insert([
            { id: 'target', g: 'remove' },
            { id: 'constructor', g: 'keep' },
            { id: 'toString', g: 'keep' },
            { id: '__proto__', g: 'keep' },
            { id: 'normal', g: 'keep' },
        ])
        vget[7] = await wo.delAll({ g: 'remove' })
        vget[8] = await wo.select().then(function(msg) {
            return msg.map(function(v) {
                return v.id
            }).sort()
        })

        await wo.close()

    })

    //n為實際刪除筆數, 與nDeleted同值, 不受全表筆數影響
    vans[1] = { n: 2, nDeleted: 2, ok: 1 }
    it(`should get ${JSON.stringify(vans[1])} for delAll(find) matching 2 of 5`, async function() {
        assert.strict.deepStrictEqual(vget[1], vans[1])
    })

    vans[2] = 3
    it(`should get ${JSON.stringify(vans[2])} for records after delAll(find)`, async function() {
        assert.strict.deepStrictEqual(vget[2], vans[2])
    })

    vans[3] = { n: 0, nDeleted: 0, ok: 1 }
    it(`should get ${JSON.stringify(vans[3])} for delAll(find) matching none`, async function() {
        assert.strict.deepStrictEqual(vget[3], vans[3])
    })

    vans[4] = { n: 3, nDeleted: 3, ok: 1 }
    it(`should get ${JSON.stringify(vans[4])} for delAll without find`, async function() {
        assert.strict.deepStrictEqual(vget[4], vans[4])
    })

    vans[5] = 0
    it(`should get ${JSON.stringify(vans[5])} for records after delAll without find`, async function() {
        assert.strict.deepStrictEqual(vget[5], vans[5])
    })

    vans[6] = { n: 0, nDeleted: 0, ok: 1 }
    it(`should get ${JSON.stringify(vans[6])} for delAll on empty collection`, async function() {
        assert.strict.deepStrictEqual(vget[6], vans[6])
    })

    vans[7] = { n: 1, nDeleted: 1, ok: 1 }
    it(`should get ${JSON.stringify(vans[7])} for delAll(find) with ids same as prototype properties`, async function() {
        assert.strict.deepStrictEqual(vget[7], vans[7])
    })

    vans[8] = ['__proto__', 'constructor', 'normal', 'toString']
    it(`should get ${JSON.stringify(vans[8])} for records kept after delAll(find) with ids same as prototype properties`, async function() {
        assert.strict.deepStrictEqual(vget[8], vans[8])
    })

})


//無命中者不開寫交易(R-DELALL-01規則5): 由他程序持有寫入鎖, 無命中者於釋放前即回傳; 有命中者須等其釋放, 為寫入鎖確實被持有之對照
describe('delAll matching none', function() {
    let url = './test/_tmp/delall-none'

    before(function() {
        w.fsDeleteFolder(url)
    })

    after(function() {
        w.fsDeleteFolder(url)
    })

    it('should return before the write lock held by another process is released when matching none, and wait for it when matching one', async function() {
        let wo = WOrm({ url, db: 'worm', cl: 'hold' })
        try {
            await wo.insert([{ id: 'k1', st: 'old' }, { id: 'k2', st: 'new' }])
            await withWriteLock(`${url}/worm/hold`, async({ race, release }) => {
                let hit = null
                let pmHit = wo.delAll({ st: 'old' }).then((r) => {
                    hit = r
                })
                let none = await race(wo.delAll({ st: 'not-existed' }))
                let hitBefore = hit
                release()
                await pmHit
                assert.strict.deepStrictEqual(none, { n: 0, nDeleted: 0, ok: 1 })
                assert.strict.equal(hitBefore, null, 'delAll matching one should wait for the write lock')
                assert.strict.deepStrictEqual(hit, { n: 1, nDeleted: 1, ok: 1 })
            })
            assert.strict.deepStrictEqual(await wo.select(), [{ id: 'k2', st: 'new' }])
        }
        finally {
            await wo.close()
        }
    })

})


//同一程序內多個呼叫端交錯(R-DELALL-01): nDeleted只計入實際由該次呼叫刪除者, 他人之寫入不因先前之讀取而遺失
describe('delAll concurrency', function() {
    let url = './test/_tmp/delall-concurrency'
    let seq = 0

    before(function() {
        w.fsDeleteFolder(url)
    })

    after(function() {
        w.fsDeleteFolder(url)
    })

    //withRows, 每案(輪)獨立之資料表, 含k0至k4共5列
    let withRows = async (fn) => {
        seq++
        let wo = WOrm({ url, db: 'worm', cl: `t${seq}` })
        try {
            await wo.insert([0, 1, 2, 3, 4].map((i) => ({ id: `k${i}`, st: 'old', mk: `${seq}-${i}` })))
            await fn(wo)
        }
        finally {
            await wo.close()
        }
    }

    it('should get 5 for sum of nDeleted by 2 concurrent delAll with same find on 5 rows', async function() {
        await withRows(async(wo) => {
            let rs = await Promise.all([wo.delAll({ st: 'old' }), wo.delAll({ st: 'old' })])
            assert.strict.deepStrictEqual(rs.map((v) => v.n), rs.map((v) => v.nDeleted))
            assert.strict.equal(rs[0].nDeleted + rs[1].nDeleted, 5)
            assert.strict.deepStrictEqual(await wo.select(), [])
        })
    })

    it('should never delete a row inserted again as unmatched during delAll, 20 rounds', async function() {
        let nIns = 0
        for (let i = 0; i < 20; i++) {
            await withRows(async(wo) => {
                let again = async() => {
                    await wo.del({ id: 'k4' })
                    return wo.insert({ id: 'k4', st: 'new' })
                }
                let [, ri] = await Promise.all([wo.delAll({ st: 'old' }), again()])
                nIns += ri.nInserted
                if (ri.nInserted === 1) {
                    assert.strict.deepStrictEqual(await wo.selectByPk('k4'), { id: 'k4', st: 'new' }, `round ${i}`)
                }
            })
        }
        assert.strict.equal(nIns, 20, 'every round should insert the row again')
    })

    it('should get 1 for sum of nDeleted by concurrent del and delAll on the same row, 20 rounds', async function() {
        let sums = []
        for (let i = 0; i < 20; i++) {
            await withRows(async(wo) => {
                let [rd, ra] = await Promise.all([wo.del({ id: 'k2' }), wo.delAll({ id: 'k2' })])
                sums.push(rd[0].nDeleted + ra.nDeleted)
                assert.strict.equal(await wo.selectByPk('k2'), null)
            })
        }
        assert.strict.deepStrictEqual(sums, sums.map(() => 1))
    })

})
