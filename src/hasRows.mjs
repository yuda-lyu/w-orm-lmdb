import isarr from 'wsemi/src/isarr.mjs'
import isobj from 'wsemi/src/isobj.mjs'
import iseobj from 'wsemi/src/iseobj.mjs'
import isearr from 'wsemi/src/isearr.mjs'


//hasRows, 寫入入口之data是否有列(帳本R-EMPTYROW-01): 有效物件(至少一個欄位)、有效陣列, 或唯一元素為物件之陣列
//唯一元素為沒有自有可列舉字串鍵之物件者([{}]), isearr視為空而回false, 惟其為一列沒有主鍵之資料, 不是無數據;
//{}(非陣列)、[]、[null]、['']、[NaN]、[[]]與非物件者為無數據; 不可讀者回false而不拋錯, 由呼叫端另以可讀性檢核區分
let hasRows = (data) => {
    if (iseobj(data) || isearr(data)) {
        return true
    }
    try {
        return isarr(data) && data.length === 1 && isobj(data[0])
    }
    catch (err) {
        return false
    }
}


export default hasRows
