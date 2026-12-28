//分段讀取之名額(帳本R-READ-01規則3): 進行中者各持有一個讀交易而占一個讀取槽(每一資料庫環境預設126個, 跨行程共用), 故同一行程之各實例合計不得超過nMax
//不用wsemi之pmQueue: 其任務一律延後起跑, 無從同步得知有無名額, 而已讀完第一段者須於同一次同步執行內決定續用其讀交易或歸還


//nextTurn, 讓出主執行緒, 令I/O與計時器得以執行; 載入時即取得setImmediate, 使用端其後換上假計時器者不受影響
let later = setImmediate
export let nextTurn = () => {
    return new Promise((resolve) => {
        later(resolve)
    })
}


//nMax, 同時進行之分段讀取數上限
let nMax = 4

//n, 進行中之數; waits, 依先後排隊者
let n = 0
let waits = []


//takeSeg, 有名額即取得並回傳true, 否則回傳false; 有人排隊時名額必已滿, 故不會插隊
export let takeSeg = () => {
    if (n >= nMax) {
        return false
    }
    n++
    return true
}


//waitSeg, 排隊至取得名額
export let waitSeg = () => {
    return new Promise((resolve) => {
        waits.push(resolve)
    })
}


//giveSeg, 歸還名額, 有人排隊者直接轉交給最先者
export let giveSeg = () => {
    if (waits.length > 0) {
        waits.shift()()
    }
    else {
        n--
    }
}
