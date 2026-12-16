//記憶體之假WOrm, 供測試以解析掛鉤取代w-orm-mongodb/src/WOrmMongodb.mjs(見fakeDbHook.mjs), 使伺服端之派送與訂閱測試不依賴MongoDB
//介面只含WRunqwsServer所用之insert、save、delAll、select, 回傳值之形狀仿w-orm-mongodb(僅供不被讀取之結果)
//每個(url, db, cl)各有獨立之資料表, 測試以唯一之cl區分; 各函數之呼叫次數記於calls, 供斷言「不寫入」
//failNext為測試注入之失敗: 設定後下一次對應函數reject該值並自動清除
//hold為測試扣住寫入之閘門: 設為一個Promise時, insert於該Promise落定後才完成


let stores = new Map()


//getStore
function getStore(url, db, cl) {
    let key = `${url}|${db}|${cl}`
    let st = stores.get(key)
    if (!st) {
        st = {
            rows: [],
            calls: { insert: 0, save: 0, delAll: 0, select: 0 },
            failNext: {},
        }
        stores.set(key, st)
    }
    return st
}


//match, 以鍵值全等篩選, 僅支援純量條件(測試所需)
function match(row, find) {
    if (find === null || typeof find !== 'object') {
        return true
    }
    for (let k of Object.keys(find)) {
        if (row[k] !== find[k]) {
            return false
        }
    }
    return true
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


/**
 * 假WOrm
 *
 * @param {Object} opt 輸入{ url, db, cl }
 * @returns {Object} 回傳{ insert, save, delAll, select }
 */
function WOrm(opt) {
    let st = getStore(opt.url, opt.db, opt.cl)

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
            st.rows.push({ ...data })
            return { n: 1, nInserted: 1, ok: 1 }
        },

        save: async function(data) {
            st.calls.save++
            let f = takeFail(st, 'save')
            if (f.fail) {
                throw f.v
            }
            let row = st.rows.find((r) => r.id === data.id)
            if (row) {
                Object.assign(row, data)
            }
            else {
                st.rows.push({ ...data })
            }
            return [{ n: 1, nModified: 1, ok: 1 }]
        },

        delAll: async function(find) {
            st.calls.delAll++
            let f = takeFail(st, 'delAll')
            if (f.fail) {
                throw f.v
            }
            let n0 = st.rows.length
            st.rows = st.rows.filter((r) => !match(r, find))
            return { n: n0 - st.rows.length, nDeleted: n0 - st.rows.length, ok: 1 }
        },

        select: async function(find) {
            st.calls.select++
            let f = takeFail(st, 'select')
            if (f.fail) {
                throw f.v
            }
            return st.rows.filter((r) => match(r, find)).map((r) => ({ ...r }))
        },

    }
}


export { getStore }
export default WOrm
