import fs from 'fs'
import path from 'path'
import crypto from 'crypto'


//比對w-orm系列各套件之共用檔是否逐位元組相同(統一規格T15.1)
//  node test/tools/cmpShared.mjs <套件根> <套件根> …
//逐檔印出各套件之雜湊(SHA-256之前16碼), 沒有該檔者為「無」; 任一檔於各套件間不同, 或只有一個套件有該檔者, 離開碼為1


//SHARED, 各套件皆須相同之檔
let SHARED = [
    'src/hasRows.mjs',
    'src/copyBytes.mjs',
    'src/hideAccessors.mjs',
    'src/chkStoreOpt.mjs',
    'test/unit-hasrows.test.mjs',
    'test/unit-copybytes.test.mjs',
    'test/unit-hideaccessors.test.mjs',
    'test/unit-chkstoreopt.test.mjs',
    'test/tools/storeOptCases.mjs',
]


let dirs = process.argv.slice(2)
if (dirs.length < 2) {
    console.log('usage: node test/tools/cmpShared.mjs <dir> <dir> ...')
    process.exit(1)
}
let nBad = 0
for (let f of SHARED) {
    let hs = dirs.map((dir) => {
        let fp = path.join(dir, f)
        return fs.existsSync(fp) ? crypto.createHash('sha256').update(fs.readFileSync(fp)).digest('hex').slice(0, 16) : '無'
    })
    let has = hs.filter((h) => h !== '無')
    let ok = has.length > 1 && new Set(has).size === 1
    nBad += ok ? 0 : 1
    console.log(`${ok ? '同' : '異'} ${f} ${ok && has.length === hs.length ? hs[0] : hs.map((h, k) => `${path.basename(path.resolve(dirs[k]))}=${h}`).join(' ')}`)
}
console.log(`${SHARED.length} 檔, ${dirs.length} 個套件, 不同者 ${nBad}`)
process.exitCode = nBad > 0 ? 1 : 0
