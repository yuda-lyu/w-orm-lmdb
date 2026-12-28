//子程序: 以本套件開啟指定資料表, 依主程序之IPC指令{fn,args}執行該函數, 完成後回覆{res}或{err}, 供「另一程序於讀取期間寫入」之測試使用
//啟動參數為url、db、cl, 須以fork啟動; 斷線時關閉並結束
import WOrm from '../../src/WOrmLmdb.mjs'

let [, , url, db, cl] = process.argv
let wo = WOrm({ url, db, cl })

process.on('message', async (m) => {
    try {
        process.send({ res: await wo[m.fn](...m.args) ?? null })
    }
    catch (err) {
        process.send({ err: String(err?.message ?? err) })
    }
})
process.on('disconnect', async () => {
    await wo.close()
    process.exit(0)
})

process.send({ ready: true })
