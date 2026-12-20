//伺服端測試夾具: 以系統配發之埠(port: 0)起WRunqwsServer, 收集error事件與在線連線id, 提供連線、收尾之輔助
import { connect, waitUntil } from './rawClient.mjs'


/**
 * 起伺服器
 *
 * @param {Function} WRunqwsServer 輸入伺服端建構函數(經importServer載入之假資料庫版,或真實版)
 * @param {Object} [opt={}] 輸入{ mongoUrl, mongoDb, mongoCl, server }, server為併入伺服器設定之其他鍵(如verifyConn、maxInflightPerConn)
 * @returns {Promise} resolve為harness
 */
async function startServer(WRunqwsServer, opt = {}) {

    let listening = null //funLog之'listening'事件所帶{ port, host }
    let logs = [] //傳輸層之診斷

    let wcs = new WRunqwsServer({
        port: 0,
        mongoUrl: opt.mongoUrl || 'mongodb://fake',
        mongoDb: opt.mongoDb || 'wrunqws_test',
        mongoCl: opt.mongoCl || 'queues',
        funLog: (label, safe) => {
            if (label === 'listening') {
                listening = safe
            }
            else {
                logs.push([label, safe])
            }
        },
        ...(opt.server || {}),
    })

    let errors = [] //伺服器之error事件(傳輸層者為字串, 本套件發出者為{ msg, err })
    let latest = [] //最近一次connChange之連線id陣列

    wcs.on('error', (e) => {
        errors.push(e)
    })
    wcs.on('connChange', (ids) => {
        if (!Array.isArray(ids)) { //測試亦會以非陣列之合成事件驗證登記表之容錯
            return
        }
        latest = ids
    })

    let ok = await wcs.ready
    if (ok !== true) {
        throw new Error(`can not start server: ${JSON.stringify(errors)}`)
    }

    let port = listening.port
    let clientsAll = []

    let h = {
        wcs,
        port,
        host: listening.host,
        errors,
        logs,
        ids: () => latest,

        //connect, 連線並找出該連線於伺服端之clientId
        connect: async (copt) => {
            let known = new Set(latest)
            let c = await connect(port, copt)
            await waitUntil(() => latest.some((id) => !known.has(id)), 5000, 'server connChange timeout')
            c.clientId = latest.find((id) => !known.has(id))
            clientsAll.push(c)
            return c
        },

        //flush, 確認先前已送出之派送皆已到達各用戶端: 令pusher對每個用戶端專屬之哨兵主題推一筆, 待各用戶端收到;
        //同一連線上之訊息依序抵達, 故收到哨兵即表示其前之派送皆已到達, 否定斷言以此為界, 不以固定延時觀察
        flush: async (pusher, clients) => {
            for (let c of clients) {
                if (!c.flushTopic) {
                    c.flushTopic = `__flush__${Math.random().toString(36).slice(2)}`
                    let r = await c.exec('subTopic', { topic: c.flushTopic })
                    if (r !== 'success') {
                        throw new Error('flush: can not subscribe')
                    }
                }
                //只數哨兵主題之派送(不數其他在途之派送: 數總數時, 先到之其他派送會使屏障提早放行)
                let nFlush = () => c.deliveries.filter((d) => d && d.topic === c.flushTopic).length
                let n0 = nFlush()
                let r = await pusher.exec('pushQueue', { topic: c.flushTopic, input: 'flush' })
                if (r !== 'success') {
                    throw new Error('flush: can not push')
                }
                await waitUntil(() => nFlush() > n0, 5000, 'flush timeout')
            }
        },

        //waitGone, 等該連線自伺服器之在線清單移除(登記表於同一次connChange內先於本夾具之監聽處理)
        waitGone: async (c) => {
            await waitUntil(() => !latest.includes(c.clientId), 5000, 'server connChange(close) timeout')
        },

        //stop, 關閉全部用戶端與伺服器
        stop: async () => {
            for (let c of clientsAll) {
                await c.close()
            }
            await wcs.stop()
        },
    }

    return h
}


//emitExec, 以execute事件直接驅動伺服端(與w-conver-ws交給監聽者之參數同形), resolve為pm落定之值
function emitExec(wcs, func, input, ctx) {
    return new Promise((resolve, reject) => {
        wcs.emit('execute', func, input, { resolve, reject }, ctx)
    })
}


/**
 * 攔截wcs.pushTo: 記錄呼叫; intercept回傳非undefined者(或拋錯者)以其代替原呼叫, 其餘交給原函數
 *
 * @param {Object} wcs 輸入伺服器
 * @param {Function} [intercept] 輸入(clientId, data)=>Promise或undefined
 * @returns {Object} 回傳{ calls, of(clientId), restore }
 */
function spyPushTo(wcs, intercept) {
    let orig = wcs.pushTo
    let calls = []
    wcs.pushTo = (clientId, data, cbProgress) => {
        calls.push({ clientId, data })
        let r = intercept ? intercept(clientId, data) : undefined
        return r !== undefined ? r : orig(clientId, data, cbProgress)
    }
    return {
        calls,
        of: (clientId) => calls.filter((x) => x.clientId === clientId),
        restore: () => {
            wcs.pushTo = orig
        },
    }
}


export { startServer, emitExec, spyPushTo }
