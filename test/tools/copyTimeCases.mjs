import { spawnSync } from 'child_process'


//輸入於呼叫當下複製(統一規格T12)之案例, 供unit-copytime使用; w-orm系列各套件同一份
//各案以同一輸入呼叫三次: 不改動、呼叫之下一行才改動、呼叫之前即改動. 前二次之回傳值、事件與讀回之全部列須相同;
//第三次須不同, 證明該改動確會改變結果


//rowMuts, [案名, 造列(不含id), 改動該列]
let rowMuts = [
    ['a scalar field', () => ({ v: 1 }), (r) => {
        r.v = 9
    }],
    ['a nested object', () => ({ o: { p: { q: 1 } } }), (r) => {
        r.o.p.q = 9
        r.o.z = 9
    }],
    ['an array', () => ({ a: [1, [2], { q: 3 }] }), (r) => {
        r.a[1][0] = 9
        r.a[2].q = 9
        r.a.push(9)
    }],
    ['a Buffer', () => ({ b: Buffer.alloc(2, 1), o: { b: Buffer.alloc(2, 1) } }), (r) => {
        r.b.fill(9)
        r.o.b.fill(9)
    }],
    ['typed arrays', () => ({ b: [new Uint8Array(2).fill(1), new Float64Array(2).fill(1)] }), (r) => {
        r.b.forEach((v) => v.fill(9))
    }],
    ['a Date', () => ({ t: new Date(1.7e12), a: [new Date(1.7e12)] }), (r) => {
        r.t.setTime(0)
        r.a[0].setTime(0)
    }],
    ['a key added and a key deleted', () => ({ v: 1, w: 2 }), (r) => {
        r.z = 9
        delete r.w
    }],
    ['every key deleted', () => ({ v: 1 }), (r) => {
        Object.keys(r).forEach((k) => delete r[k])
    }],
    ['the id', () => ({ v: 1 }), (r) => {
        r.id = 'zz'
    }],
]


//listMuts, [案名, 改動整批之陣列]
let listMuts = [
    ['a row added to the array', (rs) => {
        rs.push({ id: 'zz', v: 9 })
    }],
    ['a row replaced in the array', (rs) => {
        rs[0] = { id: 'zz', v: 9 }
    }],
    ['the array emptied', (rs) => {
        rs.length = 0
    }],
]


//seed, 各案開始前之列
let seed = () => [{ id: 's1', v: 1, w: 1, t: new Date(1e12) }, { id: 's2', v: 2, w: 1, t: new Date(1.8e12) }, { id: 's3', v: 3 }]


//findMuts, [案名, 造條件, 改動條件]
let findMuts = [
    ['a value', () => ({ v: 1 }), (f) => {
        f.v = 2
    }],
    ['an operator', () => ({ v: { $gte: 2 } }), (f) => {
        f.v.$gte = 0
    }],
    ['the $in array', () => ({ v: { $in: [1] } }), (f) => {
        f.v.$in.push(2)
    }],
    ['a condition in $or', () => ({ $or: [{ v: 1 }, { v: 2 }] }), (f) => {
        f.$or.pop()
        f.$or[0].v = 3
    }],
    ['every key deleted', () => ({ v: 1 }), (f) => {
        delete f.v
    }],
    ['a key added to {}', () => ({}), (f) => {
        f.v = 1
    }],
]


//optMuts, [案名, 函數, 造資料, 造選項, 改動選項]
let optMuts = [
    ['insert, option.returnList', 'insert', () => [{ id: 'n1' }, { id: 's1' }], () => ({ returnList: true }), (o) => {
        o.returnList = false
    }],
    ['insert, option.returnList without rows', 'insert', () => [], () => ({ returnList: true }), (o) => {
        delete o.returnList
    }],
    ['save, option.autoInsert', 'save', () => [{ id: 'n1' }], () => ({ autoInsert: false }), (o) => {
        o.autoInsert = true
    }],
]


//cases, 各案{ name, fn, mk, mut }: mk造呼叫之引數, mut改動該等引數
export let cases = [
    ...rowMuts.flatMap(([nm, mk, mut]) => [
        ['insert', 'n1'],
        ['insertBulk', 'n1'],
        ['save', 'n1'],
        ['save', 's1'],
    ].map(([fn, id]) => ({
        name: `${fn}${id === 's1' ? ' of an existing row' : ''}, ${nm}`,
        fn,
        mk: () => [{ id, ...mk() }],
        mut: ([row]) => mut(row),
    }))),
    ...[['insert', 'n1'], ['insertBulk', 'n1'], ['save', 's1'], ['del', 's1']].flatMap(([fn, id]) => [
        ...listMuts,
        ['a row in the array', (rs) => {
            rs[1].id = 'zz'
            rs[1].v = 9
        }],
    ].map(([nm, mut]) => ({
        name: `${fn}, ${nm}`,
        fn,
        mk: () => [[{ id, v: 5 }, { id: 'n2', v: 6 }]],
        mut: ([rs]) => mut(rs),
    }))),
    {
        name: 'insert, the id given after the call',
        fn: 'insert',
        mk: () => [{ v: 1 }],
        mut: ([row]) => {
            row.id = 'zz'
        }
    },
    {
        name: 'del, the id',
        fn: 'del',
        mk: () => [{ id: 's1' }],
        mut: ([row]) => {
            row.id = 's2'
        }
    },
    {
        name: 'del, every key deleted',
        fn: 'del',
        mk: () => [{ id: 's1' }],
        mut: ([row]) => {
            delete row.id
        }
    },
    ...['select', 'delAll'].flatMap((fn) => findMuts.map(([nm, mk, mut]) => ({
        name: `${fn}, ${nm}`,
        fn,
        mk: () => [mk()],
        mut: ([f]) => mut(f),
    }))),
    ...optMuts.map(([name, fn, mk, mkOpt, mut]) => ({
        name,
        fn,
        mk: () => [mk(), mkOpt()],
        mut: ([, o]) => mut(o),
    })),
]


//norm, 自動產生之主鍵改為固定字串
let norm = (v) => JSON.stringify(v).replace(/[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[0-9a-f]{4}-[0-9a-f]{12}/g, 'gen')


//runOne, 重建資料後呼叫一次, 回傳[回傳值, 事件, 讀回之全部列]; nWait為先送出而未等待之呼叫數, when為改動輸入之時機: none、before(呼叫之前)、after(呼叫之下一行)
let runOne = async(wo, { fn, mk, mut }, nWait, when) => {
    await wo.delAll()
    await wo.insert(seed())
    let evs = []
    let onEv = (nm) => (mode, data, res) => evs.push(norm([nm, mode, data, res]))
    wo.on('change', onEv('change'))
    wo.on('error', onEv('error'))
    let pms = Array.from({ length: nWait }, (v, k) => k % 2 === 0 ? wo.insert({ id: `w${k}`, v: k }) : wo.select())
    let args = mk()
    if (when === 'before') {
        mut(args)
    }
    let p = wo[fn](...args)
    if (when === 'after') {
        mut(args)
    }
    let r = await p
    await Promise.all(pms)
    wo.removeAllListeners()
    return [norm(r), evs.sort(), norm((await wo.select()).sort((a, b) => a.id < b.id ? -1 : 1))]
}


//runCases, 逐案各執行三次, 回傳{ 案名: { none, after, before } }
export let runCases = async(wo) => {
    let rs = {}
    for (let c of cases) {
        for (let nWait of [0, 5]) {
            let r = {}
            for (let when of ['none', 'after', 'before']) {
                r[when] = await runOne(wo, c, nWait, when)
            }
            rs[`${c.name}; ${nWait} calls pending`] = r
        }
    }
    return rs
}


//runCode, 於子行程執行code, code內可用WOrm(預設匯出)、isShared與runCases, 指定給r之值以JSON回傳
//packed為true者造出打包後之dist之條件: 打包後之lodash得見exports與module, 其cloneDeep即改以buffer.slice()複製Buffer而與原值共用記憶體; isShared為是否如此
export let runCode = (src, url, packed, code) => {
    let s = `
        if (${packed}) {
            globalThis.exports = {}
            globalThis.module = { exports: globalThis.exports }
        }
        let { default: cloneDeep } = await import('lodash-es/cloneDeep.js')
        let [{ default: WOrm }, { runCases }] = await Promise.all([import(process.argv[1]), import(process.argv[2])])
        let url = process.argv[3]
        let isShared = (() => {
            let b = Buffer.alloc(4, 1)
            let c = cloneDeep({ b }).b
            b.fill(0)
            return c[0] === 0
        })()
        let r = null
        ${code}
        console.log(JSON.stringify([isShared, r]))`
    let q = spawnSync(process.execPath, ['--input-type=module', '-e', s, src, import.meta.url, url], { encoding: 'utf8', timeout: 120000, maxBuffer: 1e8, windowsHide: true })
    if (q.status !== 0 || q.stderr !== '') {
        throw new Error(`child exits with ${q.status} ${q.signal}: ${q.stderr}`)
    }
    return JSON.parse(q.stdout)
}
