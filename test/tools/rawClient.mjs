//純ws用戶端, 依w-converws之線上格式(`pkid|pki|pkn|JSON`)直接收發, 供伺服端測試精確控制每一條連線(不經WRunqwsClient之自動重連與佇列)
//可送execute並以_id取回結果, 記錄收到之deliver與broadcast, 可主動關閉連線
import WebSocket from 'ws'
import genID from 'wsemi/src/genID.mjs'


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


//parsePacket, `pkid|pki|pkn|str`
function parsePacket(s) {
    let i1 = s.indexOf('|')
    let i2 = s.indexOf('|', i1 + 1)
    let i3 = s.indexOf('|', i2 + 1)
    return {
        pkid: s.slice(0, i1),
        pki: Number(s.slice(i1 + 1, i2)),
        pkn: Number(s.slice(i2 + 1, i3)),
        str: s.slice(i3 + 1),
    }
}


/**
 * 連線至伺服器
 *
 * @param {Integer} port 輸入伺服器埠
 * @returns {Promise} 回傳Promise, resolve為{ ws, deliveries, broadcasts, dupReplies, exec, close, closed }
 */
function connect(port) {
    return new Promise((resolve, reject) => {

        let ws = new WebSocket(`ws://127.0.0.1:${port}`)

        let c = {
            ws,
            deliveries: [], //收到之deliver之data(即伺服器派送之佇列資料)
            broadcasts: [],
            dupReplies: 0, //收到無對應待回覆者之execute回覆之次數
            closed: false,
            exec: null,
            close: null,
        }

        //pendings, _id -> resolve
        let pendings = new Map()

        //pieces, pkid -> [str]
        let pieces = new Map()

        ws.on('message', (raw) => {
            let p = parsePacket(String(raw))
            let strAll = p.str
            if (p.pkn > 1) {
                let arr = pieces.get(p.pkid) || []
                arr.push(p.str)
                pieces.set(p.pkid, arr)
                if (arr.length < p.pkn) {
                    return
                }
                pieces.delete(p.pkid)
                strAll = arr.join('')
            }
            let data = JSON.parse(strAll)
            if (data._mode === 'execute') {
                let rs = pendings.get(data._id)
                if (rs) {
                    pendings.delete(data._id)
                    rs(data.output)
                }
                else {
                    c.dupReplies++ //無對應之待回覆者(同一請求之重複回覆, 或逾時後才到之回覆), 供斷言伺服端對每個請求恰回覆一次
                }
            }
            else if (data._mode === 'deliver') {
                c.deliveries.push(data.data)
            }
            else if (data._mode === 'broadcast') {
                c.broadcasts.push(data.data)
            }
        })

        ws.on('close', () => {
            c.closed = true
        })

        ws.on('error', (err) => {
            reject(err)
        })

        //exec, 送execute並等回覆(結果可為任意值, 含{ err })
        c.exec = (func, input, ms = 5000) => {
            return new Promise((resolve, reject) => {
                let _id = genID()
                let t = setTimeout(() => {
                    pendings.delete(_id)
                    reject(new Error(`exec timeout: ${func}`))
                }, ms)
                pendings.set(_id, (output) => {
                    clearTimeout(t)
                    resolve(output)
                })
                let msg = JSON.stringify({ _mode: 'execute', _id, func, input })
                ws.send(`${genID()}|0|1|${msg}`)
            })
        }

        //close, 由用戶端關閉連線, 等到雙方皆關閉
        c.close = () => {
            return new Promise((resolve) => {
                if (c.closed) {
                    resolve()
                    return
                }
                ws.once('close', () => {
                    resolve()
                })
                ws.close()
            })
        }

        ws.on('open', () => {
            resolve(c)
        })

    })
}


export { connect, delay, waitUntil }
