//以固定種子產生隨機之操作, 供unit-interfere使用; w-orm-lowdb、w-orm-level、w-orm-lmdb之同名檔內容相同


//mkRand, 固定種子之亂數(mulberry32), 回傳取0至n-1之整數之函數
export let mkRand = (seed) => {
    let a = seed >>> 0
    return (n) => {
        a = (a + 0x6D2B79F5) >>> 0
        let t = Math.imul(a ^ (a >>> 15), a | 1)
        t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
        return Math.floor(((t ^ (t >>> 14)) >>> 0) / 4294967296 * n)
    }
}


class Sub {

    toJSON() {
        return { sub: this.p }
    }

}


//genValue, 欄位值: 純量、日期、位元組、巢狀物件與陣列、Map、Set、帶toJSON之類別實例、undefined
let genValue = (rand, depth = 0) => {
    let k = rand(depth < 3 ? 17 : 10)
    let mks = [
        () => rand(5),
        () => `s${rand(4)}`,
        () => null,
        () => undefined,
        () => rand(2) === 0,
        () => ['', '中文', '😀', '\uFFFD', 'a\u0000b'][rand(5)],
        () => [0.5, -0, NaN, Infinity][rand(4)],
        () => new Date(rand(1000) * 86400000),
        () => Buffer.from([rand(4), rand(4)]),
        () => new Uint8Array([rand(4), rand(4), 0]),
        () => new Float64Array([rand(4) / 2]),
        () => new Uint8Array([rand(4)]).buffer,
        () => genFields(rand, depth + 1),
        () => genFields(rand, depth + 1),
        () => Array.from({ length: rand(4) }, () => genValue(rand, depth + 1)),
        () => (rand(2) === 0 ? new Map([['k', genValue(rand, depth + 1)]]) : new Set([rand(3), `e${rand(3)}`])),
        () => Object.assign(new Sub(), { p: rand(3) }),
    ]
    return mks[k]()
}


let genFields = (rand, depth) => {
    let r = {}
    for (let i = rand(4); i > 0; i--) {
        r[['a', 'b', 'c', 'd', 'o'][rand(5)]] = genValue(rand, depth)
    }
    return r
}


let genId = (rand) => `k${rand(6)}`


let genRow = (rand) => ({ id: genId(rand), ...genFields(rand, 0) })


//genOp, 一次操作之名稱與引數; 每次呼叫皆為全新之物件
export let genOp = (rand) => {
    let rows = () => {
        let r = Array.from({ length: rand(5) }, () => genRow(rand))
        return rand(5) === 0 ? r[0] ?? {} : r
    }
    let mks = [
        () => ['insert', rows()],
        () => ['insert', rows(), { returnList: rand(2) === 0 }],
        () => ['insertBulk', rows()],
        () => ['save', rows()],
        () => ['save', rows()],
        () => ['save', rows(), { autoInsert: rand(2) === 0 }],
        () => ['save', rows(), { merge: rand(2) === 0 }],
        () => ['del', rows()],
        () => ['del', [{ id: genId(rand) }, { id: rand(9) }, {}]],
        () => ['delAll', [{ id: genId(rand) }, { a: rand(3) }, { id: { $in: [genId(rand), genId(rand)] } }][rand(3)]],
        () => ['select', [undefined, { a: rand(3) }, { id: genId(rand) }][rand(3)]],
        () => ['selectByPk', genId(rand)],
    ]
    return mks[rand(mks.length)]()
}


//mess, 就地改動給予之引數: 改值、刪鍵、加鍵、改位元組與日期、增減元素
export let mess = (rand, v, depth = 0) => {
    if (v === null || typeof v !== 'object' || depth > 6) {
        return
    }
    if (ArrayBuffer.isView(v)) {
        new Uint8Array(v.buffer, v.byteOffset, v.byteLength).fill(9)
        return
    }
    if (v instanceof ArrayBuffer) {
        new Uint8Array(v).fill(9)
        return
    }
    if (v instanceof Date) {
        v.setTime(1)
        return
    }
    if (v instanceof Map || v instanceof Set) {
        v.forEach((e) => mess(rand, e, depth + 1))
        v.clear()
        return
    }
    if (Array.isArray(v)) {
        v.forEach((e) => mess(rand, e, depth + 1))
        if (rand(2) === 0) {
            v.push({ id: 'messed' })
        }
        else {
            v.length = 0
        }
        return
    }
    for (let k of Object.keys(v)) {
        mess(rand, v[k], depth + 1)
        if (rand(2) === 0) {
            v[k] = 'messed'
        }
        else {
            delete v[k]
        }
    }
    v.added = 'messed'
}
