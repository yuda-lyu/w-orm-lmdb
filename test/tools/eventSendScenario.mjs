import { mkStore } from './mkStore.mjs'


//供unit-eventsend.test.mjs以子行程執行: 依引數註冊訂閱函數後, 觸發同一事件兩次, 以process.send回報結果、呼叫紀錄與未處理之拒絕數
//  引數為{ name, event, fns }: event為change、error(整批性錯誤)或rowError(逐筆失敗); fns為[註冊方式, 行為]之陣列


let { name, event, fns } = JSON.parse(process.argv[2])

let nUnhandled = 0
process.on('unhandledRejection', () => {
    nUnhandled++
})

let acts = {
    ok: () => 'ignored',
    throw: () => {
        throw new TypeError('secret of a@b.c')
    },
    reject: async () => {
        await null
        throw new TypeError('secret of a@b.c')
    },
}

let store = mkStore(name)
store.init()
let { wo } = await store.mk()
await wo.insert({ id: 'k0' })

let calls = []
fns.forEach(([way, act], i) => {
    wo[way](event === 'change' ? 'change' : 'error', (mode, data, r) => {
        calls.push([i, mode, data, r])
        return acts[act]()
    })
})

let run = {
    change: (k) => wo.insert({ id: `a${k}` }),
    error: () => wo.insertBulk({ id: 'k0' }),
    rowError: () => wo.save([{ id: 5 }]),
}[event]
let results = []
for (let k of [1, 2]) {
    results.push(await run(k).then((r) => ({ r }), (err) => ({ err: err.message })))
}

//等候已拒絕之Promise經事件迴圈後才計數
await new Promise((resolve) => setTimeout(resolve, 20))
let ids = (await wo.select()).map((v) => v.id).sort()
await store.clean()
process.send({ results, calls, nUnhandled, ids })
