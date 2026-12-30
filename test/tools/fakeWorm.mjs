//記憶體之假WOrm, 供測試以解析掛鉤取代w-orm-mongodb/src/WOrmMongodb.mjs(見fakeDbHook.mjs), 使伺服端之派送與訂閱測試不依賴MongoDB
//介面只含WRunqwsServer所用之insert、save、delAll、select, 回傳值之形狀仿w-orm-mongodb(僅供不被讀取之結果)
//每個(url, db, cl)各有獨立之資料表, 測試以唯一之cl區分; 各函數之呼叫次數記於calls, 供斷言「不寫入」
//failNext為測試注入之失敗: 設定後下一次對應函數reject該值並自動清除
//hold為測試扣住寫入之閘門: 設為一個Promise時, insert於該Promise落定後才完成
//beforeSave為測試注入之掛鉤: save比對資料前同步呼叫, 供重現讀取與寫入之間資料被他方刪除之情形; save之option.autoInsert為false時查無資料即不插入(n為0)
//onOp為測試注入之掛鉤: select與delAll於執行前以條件呼叫並等待其完成, 供記錄條件、量測同時進行數或令某一次失敗
//resultNext為測試注入之寫入結果(不reject而表示未寫入者): 各函數一個佇列, 每次呼叫取走一項, 該項非undefined者原樣回傳且不改動資料


let stores = new Map()

//created, 各次建立時收到之設定
let created = []


//getStore
function getStore(url, db, cl) {
    let key = `${url}|${db}|${cl}`
    let st = stores.get(key)
    if (!st) {
        st = {
            rows: [],
            calls: { insert: 0, save: 0, delAll: 0, select: 0 },
            failNext: {},
            resultNext: {},
        }
        stores.set(key, st)
    }
    return st
}


//matchValue, 單一欄位之比對, 規則同MongoDB: 純量為全等, 唯null亦命中缺該欄位者; { $in: 陣列 }為命中其一
function matchValue(v, cond) {
    if (cond !== null && typeof cond === 'object') {
        return cond.$in.some((c) => matchValue(v, c))
    }
    return v === cond || (cond === null && v === undefined)
}


//match, 以各鍵之條件篩選(AND), 僅支援純量與$in(測試所需)
function match(row, find) {
    if (find === null || typeof find !== 'object') {
        return true
    }
    return Object.keys(find).every((k) => matchValue(row[k], find[k]))
}


//takeFail
function takeFail(st, name) {
    if (Object.prototype.hasOwnProperty.call(st.failNext, name)) {
        let v = st.failNext[name]
        delete st.failNext[name]
        return { fail: true, v }
    }
    return { fail: false }
}


//takeResult, 取走resultNext佇列之次一項, 無注入者回undefined
function takeResult(st, name) {
    let q = st.resultNext[name]
    return q && q.length > 0 ? q.shift() : undefined
}


/**
 * 假WOrm
 *
 * @param {Object} opt 輸入{ url, db, cl }
 * @returns {Object} 回傳{ insert, save, delAll, select }
 */
function WOrm(opt) {
    let st = getStore(opt.url, opt.db, opt.cl)
    created.push(opt)

    return {

        insert: async function(data) {
            st.calls.insert++
            if (st.hold) {
                await st.hold
            }
            let f = takeFail(st, 'insert')
            if (f.fail) {
                throw f.v
            }
            let res = takeResult(st, 'insert')
            if (res !== undefined) {
                return res
            }
            st.rows.push({ ...data })
            return { n: 1, nInserted: 1, ok: 1 }
        },

        save: async function(data, option = {}) {
            st.calls.save++
            if (st.beforeSave) {
                st.beforeSave()
            }
            let f = takeFail(st, 'save')
            if (f.fail) {
                throw f.v
            }
            let res = takeResult(st, 'save')
            if (res !== undefined) {
                return res
            }
            let row = st.rows.find((r) => r.id === data.id)
            if (row) {
                Object.assign(row, data)
            }
            else if (option.autoInsert === false) {
                return [{ n: 0, nInserted: 0, nModified: 0, ok: 1 }]
            }
            else {
                st.rows.push({ ...data })
            }
            return [{ n: 1, nModified: 1, ok: 1 }]
        },

        delAll: async function(find) {
            st.calls.delAll++
            if (st.onOp) {
                await st.onOp(find)
            }
            let f = takeFail(st, 'delAll')
            if (f.fail) {
                throw f.v
            }
            let res = takeResult(st, 'delAll')
            if (res !== undefined) {
                return res
            }
            let n0 = st.rows.length
            st.rows = st.rows.filter((r) => !match(r, find))
            return { n: n0 - st.rows.length, nDeleted: n0 - st.rows.length, ok: 1 }
        },

        select: async function(find) {
            st.calls.select++
            if (st.onOp) {
                await st.onOp(find)
            }
            let f = takeFail(st, 'select')
            if (f.fail) {
                throw f.v
            }
            return st.rows.filter((r) => match(r, find)).map((r) => ({ ...r }))
        },

    }
}


export { getStore, created }
export default WOrm
