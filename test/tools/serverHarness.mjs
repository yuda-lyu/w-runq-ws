//伺服端測試夾具: 於作業系統配發之空閒埠起WRunqwsServer, 收集error事件與伺服端之連線, 提供連線、收尾之輔助
//WConverwsServer不提供關閉函數, 收尾時由伺服端之連線取其底層http伺服器關閉(僅測試使用, 讀ws之_socket)
import net from 'net'
import { connect, delay, waitUntil } from './rawClient.mjs'


//getFreePort, 由作業系統配發空閒埠(WConverwsServer視port為0者為未給而改用8080, 故不能直接傳0)
function getFreePort() {
    return new Promise((resolve, reject) => {
        let srv = net.createServer()
        srv.on('error', reject)
        srv.listen(0, '127.0.0.1', () => {
            let port = srv.address().port
            srv.close(() => {
                resolve(port)
            })
        })
    })
}


/**
 * 起伺服器
 *
 * @param {Function} WRunqwsServer 輸入伺服端建構函數(經importServer載入之假資料庫版,或真實版)
 * @param {Object} [opt={}] 輸入{ mongoUrl, mongoDb, mongoCl }
 * @returns {Promise} resolve為harness
 */
async function startServer(WRunqwsServer, opt = {}) {

    let nTry = 10
    for (let i = 0; i < nTry; i++) {

        let port = await getFreePort()

        let wcs = new WRunqwsServer({
            port,
            mongoUrl: opt.mongoUrl || 'mongodb://fake',
            mongoDb: opt.mongoDb || 'wrunqws_test',
            mongoCl: opt.mongoCl || 'queues',
        })

        let errors = [] //伺服器之error事件(含w-converws與本庫發出者)
        let latest = [] //最近一次clientChange之連線陣列
        let sockets = new Set() //曾出現之伺服端連線
        let state = { opened: false, listenFailed: false }

        wcs.on('error', (e) => {
            errors.push(e)
            if (e && e.msg === 'can not create websocket') {
                state.listenFailed = true
            }
        })
        wcs.on('open', () => {
            state.opened = true
        })
        wcs.on('clientChange', (clients) => {
            if (!Array.isArray(clients)) { //測試亦會以非陣列之合成事件驗證登記表之容錯
                return
            }
            latest = clients
            for (let s of clients) {
                sockets.add(s)
            }
        })

        //等開啟或監聽失敗(埠於釋放後被他行程占用時改取新埠重試)
        await waitUntil(() => state.opened || state.listenFailed, 10000, 'server open timeout')
        if (state.listenFailed) {
            continue
        }

        let clientsAll = []

        let h = {
            wcs,
            port,
            errors,
            sockets: () => latest,

            //connect, 連線並找出該連線對應之伺服端連線物件(serverSocket)
            connect: async () => {
                let known = new Set(latest)
                let c = await connect(port)
                await waitUntil(() => latest.some((s) => !known.has(s)), 5000, 'server clientChange timeout')
                c.serverSocket = latest.find((s) => !known.has(s))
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

            //stop, 關閉全部用戶端與監聽(經伺服端連線取底層http伺服器)
            stop: async () => {
                let ss = [...sockets]
                if (ss.length === 0) {
                    let c = await connect(port)
                    await waitUntil(() => latest.length > 0, 5000, 'stop: clientChange timeout')
                    ss = [...latest]
                    clientsAll.push(c)
                }
                let httpServer = null
                for (let s of ss) {
                    let hs = s && s._socket && s._socket.server
                    if (hs) {
                        httpServer = hs
                        break
                    }
                }
                for (let c of clientsAll) {
                    c.ws.terminate()
                }
                for (let s of ss) {
                    if (s && typeof s.terminate === 'function') {
                        s.terminate()
                    }
                }
                if (httpServer) {
                    await new Promise((resolve) => {
                        httpServer.close(() => {
                            resolve()
                        })
                        if (typeof httpServer.closeAllConnections === 'function') {
                            httpServer.closeAllConnections()
                        }
                    })
                }
                await delay(5)
            },
        }

        return h
    }

    throw new Error('can not start server')
}


export { startServer, getFreePort }
