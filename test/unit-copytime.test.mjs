import assert from 'assert/strict'
import fs from 'fs'
import path from 'path'
import WOrm from '../src/WOrmLmdb.mjs'
import { cases, runCode } from './tools/copyTimeCases.mjs'


//輸入於呼叫當下複製(統一規格T12, 帳本R-ORMSTR-01): 呼叫返回後改動所給之資料、條件或選項, 不影響該次呼叫之結果、事件與存入之值
//  規則1 資料、find、option皆是, 不因前面尚有未完成之呼叫而異; 逐案與不改動者比對, 並以呼叫之前即改動者證明該改動確會改變結果
//  規則2 直接使用src與打包後之dist皆是
//  規則3 呼叫端之存取器於呼叫返回前讀畢, 其後不再讀
describe('copytime', function() {
    let root = './test/_tmp/copytime'
    let nUrl = 0
    let urlOf = () => path.resolve(root, `u${nUrl++}`)

    before(function() {
        fs.rmSync(root, { recursive: true, force: true })
        fs.mkdirSync(root, { recursive: true })
    })

    after(function() {
        fs.rmSync(root, { recursive: true, force: true })
    })

    for (let packed of [false, true]) {
        describe(packed ? 'packed' : 'src', function() {
            let isShared = null
            let rs = null

            before(function() {
                [isShared, rs] = runCode(new URL('../src/WOrmLmdb.mjs', import.meta.url).href, urlOf(), packed, `
                let wo = WOrm({ url, db: 'worm', cl: 'test' })
                r = await runCases(wo)
                await wo.close()`)
            })

            it('the child runs under the intended condition', function() {
                assert.equal(isShared, packed)
            })

            for (let { name } of cases) {
                for (let nWait of [0, 5]) {
                    it(`${name}; ${nWait} calls pending`, function() {
                        let { none, after, before } = rs[`${name}; ${nWait} calls pending`]
                        assert.deepEqual(after, none)
                        assert.notDeepEqual(before, none)
                    })
                }
            }
        })
    }

    for (let nWait of [0, 3]) {
        it(`accessors of the data and of the option are read before the call returns; ${nWait} calls pending`, async function() {
            let wo = WOrm({ url: urlOf(), db: 'worm', cl: 'test' })
            let ns = []
            let end = []
            for (let [fn, key] of [['insert', 'returnList'], ['insertBulk'], ['save', 'autoInsert'], ['del']]) {
                let pms = Array.from({ length: nWait }, (v, k) => wo.insert({ id: `w${k}` }))
                let n = [0, 0]
                let args = [[{
                    get id() {
                        n[0]++
                        return fn
                    }
                }, { id: `${fn}2` }]]
                if (key) {
                    args.push({
                        get [key]() {
                            n[1]++
                            return true
                        }
                    })
                }
                let p = wo[fn](...args)
                ns.push([...n])
                await Promise.all([p, ...pms])
                end.push(n)
            }
            await wo.close()
            assert.deepEqual(ns, [[1, 1], [1, 0], [1, 1], [1, 0]])
            assert.deepEqual(end, ns)
        })
    }

})
