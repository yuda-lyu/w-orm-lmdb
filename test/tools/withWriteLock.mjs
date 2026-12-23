//withWriteLock, 由子程序(rawLmdbWriter.mjs)持有指定資料表之寫入鎖, 於持有期間執行fn, 供驗證[某呼叫有無開寫交易]使用
//持有期間凡開寫交易者皆須等其釋放, 故於釋放前即回傳者為未開寫交易; 不可以[呼叫後立即close]代替, 空交易排在關閉之前仍會照常完成
//storage為資料表之lmdb路徑(須已存在), 標記檔建立於其旁(檔名為<storage>-hold、<storage>-release)
//fn收到{ race, release }: race(pm)回pm之結果, 5秒仍未回傳者回字串WAITING; release()釋放寫入鎖, fn結束或拋錯時亦會釋放
import fs from 'fs'
import path from 'path'
import { fork } from 'child_process'

export let WAITING = 'waiting for the write lock'

export default async function withWriteLock(storage, fn) {
    let hold = `${path.resolve(storage)}-hold`
    let fpRelease = `${path.resolve(storage)}-release`
    let release = () => {
        fs.writeFileSync(fpRelease, '')
    }
    let race = async(pm) => {
        let tm = null
        let late = new Promise((resolve) => {
            tm = setTimeout(() => resolve(WAITING), 5000)
        })
        try {
            return await Promise.race([pm, late])
        }
        finally {
            clearTimeout(tm)
        }
    }

    let child = fork(path.resolve('./test/tools/rawLmdbWriter.mjs'), [path.resolve(storage)])
    let pmExit = new Promise((resolve) => child.once('exit', resolve))
    try {
        await new Promise((resolve) => child.once('message', resolve))

        //等子程序取得寫入鎖
        child.send({ cmd: 'hold', marker: hold, release: fpRelease })
        let t0 = Date.now()
        while (!fs.existsSync(hold)) {
            if (Date.now() - t0 > 10000) {
                throw new Error('timeout for getting the write lock by another process')
            }
            await new Promise((resolve) => setTimeout(resolve, 5))
        }

        return await fn({ race, release })
    }
    finally {
        release()
        if (child.connected) {
            child.send({ cmd: 'exit' })
        }
        await pmExit
    }
}
