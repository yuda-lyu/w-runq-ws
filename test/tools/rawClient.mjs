//w-conver-ws公開用戶端之薄包裝, 供伺服端測試精確控制每一條連線(不經WRunqwsClient之佇列, 且不自動重連)
//可送execute取回結果, 依ctx.mode分別記錄收到之派送(deliver)與廣播(broadcast), 可主動關閉連線
import WConverwsClient from 'w-conver-ws/src/WConverwsClient.mjs'


let delay = (ms) => {
    return new Promise((resolve) => {
        setTimeout(resolve, ms)
    })
}


//waitUntil, 以輪詢等待條件成立, 逾時拋錯(僅用於等「必然會發生」之事, 否定斷言見serverHarness之flush)
async function waitUntil(fn, ms = 5000, msg = 'waitUntil timeout') {
    let t0 = Date.now()
    while (!fn()) {
        if (Date.now() - t0 > ms) {
            throw new Error(msg)
        }
        await delay(2)
    }
}


/**
 * 連線至伺服器
 *
 * @param {Integer} port 輸入伺服器埠
 * @param {Object} [opt={}] 輸入WConverwsClient之設定(如getToken)
 * @returns {Promise} 回傳Promise, 握手通過時resolve為{ wo, deliveries, broadcasts, errors, exec, close, closed }, 通過前即關閉則reject
 */
function connect(port, opt = {}) {
    return new Promise((resolve, reject) => {

        let wo = new WConverwsClient({ url: `ws://127.0.0.1:${port}`, reconnection: false, ...opt })

        let c = {
            wo,
            deliveries: [], //收到之派送(serverPush且ctx.mode為deliver)之資料
            broadcasts: [], //收到之廣播(serverPush且ctx.mode為broadcast)之資料
            errors: [],
            closed: false,

            //exec, 送execute並等回覆(結果可為任意值, 含{ err }), 傳輸層失敗時reject
            exec: (func, input, ms = 5000) => {
                let t = null
                let timeout = new Promise((resolve, reject) => {
                    t = setTimeout(() => {
                        reject(new Error(`exec timeout: ${func}`))
                    }, ms)
                })
                return Promise.race([wo.execute(func, input), timeout])
                    .finally(() => {
                        clearTimeout(t)
                    })
            },

            //close, 由用戶端關閉連線
            close: () => {
                return wo.close()
            },

        }

        wo.on('serverPush', (data, ctx) => {
            if (ctx.mode === 'deliver') {
                c.deliveries.push(data)
            }
            else {
                c.broadcasts.push(data)
            }
        })
        wo.on('error', (msg) => {
            c.errors.push(msg)
        })
        wo.on('connOpen', () => {
            resolve(c)
        })
        wo.on('connClose', (reason) => {
            c.closed = true
            reject(new Error(`client closed: ${reason}`)) //已resolve者為空操作
        })

    })
}


export { connect, delay, waitUntil }
