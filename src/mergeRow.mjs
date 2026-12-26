import merge from 'lodash-es/merge.js'
import mergeWith from 'lodash-es/mergeWith.js'
import isPlainObject from 'lodash-es/isPlainObject.js'


//isInward, 是否往內合併: 只有兩者皆為陣列, 或兩者皆為一般物件(原型為Object.prototype或null)
let isInward = (a, b) => {
    return Array.isArray(a) ? Array.isArray(b) : isPlainObject(a) && isPlainObject(b)
}


//mergeRow, 將輸入之列vIn合併進庫內之列vv(帳本R-MERGETYPE-01), 回傳新物件, 不改寫vv與vIn
//  vIn之值為undefined者: 保留vv之值
//  兩者皆為陣列(依索引), 或兩者皆為一般物件(依鍵): 往內合併
//  其餘(兩者不是同一類, 或為Date、Buffer、Map、類別實例等): 以vIn之值整個取代
//why: lodash之merge於庫內為陣列、Date、Buffer、Map等而新值為一般物件時, 把新值之鍵加在舊值上, 該等鍵不會存入; 庫內為陣列而新值為Buffer或型別陣列時逐元素混入舊陣列
//vv先自行複製: 往內合併會改寫目標, 而同批內之vv可為呼叫端持有之物件
let mergeRow = (vv, vIn) => {
    return mergeWith(merge({}, vv), vIn, (a, b) => {
        return isInward(a, b) ? undefined : b //回傳undefined者由mergeWith往內合併
    })
}


export default mergeRow
