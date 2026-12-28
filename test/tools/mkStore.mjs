import fs from 'fs'
import WOrm from '../../src/WOrmLmdb.mjs'


//mkStore, 供w-orm-lowdb、w-orm-level、w-orm-lmdb內容相同之測試檔共用之介面, 只有本檔隨後端而異
//  name為測試之名稱, 資料庫一律建於test/_tmp/<name>; mk()每次給一個全新之資料表, 並記錄其事件; clean()先關閉全部實例再刪除
export let mkStore = (name) => {
    let root = `./test/_tmp/${name}`
    let n = 0
    let wos = []
    let init = () => {
        fs.rmSync(root, { recursive: true, force: true })
        fs.mkdirSync(root, { recursive: true })
    }
    let mk = async (opt = {}) => {
        n++
        let wo = WOrm({ url: root, db: 'worm', cl: `t${n}`, ...opt })
        wos.push(wo)

        //每個開啟中之資料庫約占數MB, 只保留最近4個, 較舊者關閉; 同時使用者不得逾4個
        if (wos.length > 4) {
            await wos.shift().close()
        }
        let evs = []
        wo.on('error', (mode, data, err) => evs.push(['error', mode, data, err]))
        wo.on('change', (mode, data, res) => evs.push(['change', mode, data, res]))
        return { wo, evs }
    }
    let clean = async () => {
        for (let wo of wos) {
            await wo.close()
        }
        fs.rmSync(root, { recursive: true, force: true })
    }
    return { init, mk, clean }
}


//isJson, 是否以JSON存放: 為true者位元組值與Map等經JSON存入後會改變
export let isJson = false
