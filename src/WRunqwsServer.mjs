import get from 'lodash-es/get.js'
import genID from 'wsemi/src/genID.mjs'
import evEmit from 'wsemi/src/evEmit.mjs'
import isestr from 'wsemi/src/isestr.mjs'
import isstr from 'wsemi/src/isstr.mjs'
import isnbr from 'wsemi/src/isnbr.mjs'
import isbol from 'wsemi/src/isbol.mjs'
import isarr from 'wsemi/src/isarr.mjs'
import isPlainObj from 'wsemi/src/isPlainObj.mjs'
import chkOrmStr from 'wsemi/src/chkOrmStr.mjs'
import delay from 'wsemi/src/delay.mjs'
import getOptReader from 'wsemi/src/getOptReader.mjs'
import getDiagBriefErr from 'wsemi/src/getDiagBriefErr.mjs'
import getDiagSecrets from 'wsemi/src/getDiagSecrets.mjs'
import maskDiagErr from 'wsemi/src/maskDiagErr.mjs'
import WConverwsServer from 'w-conver-ws/src/WConverwsServer.mjs' //rollup編譯時得剔除http與ws
import WOrm from 'w-orm-mongodb/src/WOrmMongodb.mjs' //rollup編譯時得剔除mongodb與stream


//用戶端傳入之值會成為資料庫之查詢、刪除、寫入條件, 伺服端是唯一之檢查邊界(物件型之值可含查詢運算子而擴大命中);
//各函數須帶之值與其形態如下, 不合者回固定詞彙之{ err }(不回顯值), 先於任何查詢、寫入與登記
const FUNCS_WITH_TOPIC = new Set(['pushQueue', 'modifyQueue', 'subTopic', 'unsubTopic', 'getQueueByTopic', 'delQueueByTopic']) //topic須為非空字串
const FUNCS_WITH_ID = new Set(['modifyQueue', 'getQueueByID', 'delQueueByID']) //id須為非空字串
const FUNCS_WITH_STATE = new Set(['modifyQueue']) //state須為非空字串
const FUNCS_WITH_IDS = new Set(['getQueueByIDs', 'delQueueByIDs']) //ids須為非空字串之陣列(空陣列為無作為)
const FUNCS_WITH_FIND = new Set(['getQueueByMatches', 'delQueueByMatches']) //find須為佇列欄位與原始值之一般物件且至少一鍵
//上列各字串另不得含NUL與孤立代理碼元: 資料庫之條件檢核不收(見chkOrmStr), 寫入後即無從以該值查詢或刪除

//FIND_KEYS, find可用之鍵: 佇列資料之欄位(pushQueue寫入者)
const FIND_KEYS = new Set(['topic', 'id', 'input', 'output', 'transData', 'timeStart', 'timeExp', 'timeTakeStart', 'timeTakeExp', 'state'])

const ERR_IDS = 'invalid ids: must be an array of non-empty strings'
const ERR_IDS_CHAR = 'invalid ids: must not contain NUL or lone surrogates'
const ERR_FIND_OBJ = 'invalid find: must be a plain object'
const ERR_FIND_EMPTY = 'invalid find: must have at least one key'
const ERR_FIND_KEY = 'invalid find: keys must be queue fields'
const ERR_FIND_VALUE = 'invalid find: values must be string, number, boolean or null'
const ERR_FIND_CHAR = 'invalid find: values must not contain NUL or lone surrogates'
const ERR_NOT_FOUND = 'can not find id'
const ERR_TOPIC_MISMATCH = 'topic does not match id'
const ERR_CONN = 'can not find connection'

//資料庫操作失敗時各站回給用戶端之固定詞彙(不派送): 以例外回報者, 或寫入呼叫resolve而結果表示未寫入者(w-orm-mongodb之save逐筆ok:0、insert因主鍵已存在而nInserted:0)
const ERR_PUSH = 'can not push queue'
const ERR_MODIFY = 'can not modify queue'
const ERR_DEL_TOPIC = 'can not delete queue by topic'
const ERR_DEL_ID = 'can not delete queue by id'
const ERR_DEL_IDS = 'can not delete queue by ids'
const ERR_DEL_MATCHES = 'can not delete queue by matches'
const ERR_GET_TOPIC = 'can not get queue by topic'
const ERR_GET_ID = 'can not get queue by id'
const ERR_GET_IDS = 'can not get queue by ids'
const ERR_GET_MATCHES = 'can not get queue by matches'

//ERR_NOT_WRITTEN, 寫入結果表示未寫入而未附原因(err)者, error事件之err
const ERR_NOT_WRITTEN = 'not written'

//N_IDS_BATCH, 依ids查詢與刪除時每批之id數上限, 各批依序執行(同時只有一個資料庫操作)
const N_IDS_BATCH = 500

//KEYS_MONGO, 連線與寫入目標之鍵
const KEYS_MONGO = ['mongoUrl', 'mongoDb', 'mongoCl']

//交給WConverwsServer之鍵, 僅傳輸相關(位址、身分驗證、上限、診斷); 其餘鍵(mongoUrl等)不轉傳.
//strSplitLength、maxPending、maxPayload為新版已移除之鍵, 照轉使給值者於建構時拋錯, 不靜默忽略
const KEYS_TRANSPORT = [
    'port', 'host', 'heartbeatMs', 'verifyConn', 'maxConns',
    'chunkBytes', 'maxMessageBytes', 'maxPendingPerConn', 'maxPendingBytesPerConn', 'maxPendingBytesTotal', 'maxInflightPerConn', 'window', 'ackTimeoutMs', 'partialTtlMs',
    'onTrace', 'funLog', 'logDetail', 'debug',
    'strSplitLength', 'maxPending', 'maxPayload',
]

//ERRS_CAPACITY, 傳輸層因容量上限而暫拒之值: 本端外送數達上限('server busy')、對端組裝中之訊息數或位元組達上限('too many pending'), 稍後重送可成功
const ERRS_CAPACITY = new Set(['server busy', 'too many pending'])

//MS_BUSY_RETRY, 容量類暫拒後重送之首次等待毫秒數, 連續暫拒者逐次加倍至MS_BUSY_RETRY_MAX(大筆資料每次被拒皆已耗傳輸量)
const MS_BUSY_RETRY = 20
const MS_BUSY_RETRY_MAX = 1000


//isGoodStr, 是否為非空且不含NUL與孤立代理碼元之字串
function isGoodStr(v) {
    return isestr(v) && chkOrmStr(v) === null
}


//isMongoUrl, 是否為資料庫驅動可接受開頭之連線字串(驅動區分大小寫)
function isMongoUrl(v) {
    return isGoodStr(v) && /^mongodb(\+srv)?:\/\//.test(v)
}


//isUnackedUrl, 連線字串是否令寫入不確認(w=0): 判讀規則同資料庫驅動(查詢為?至#之段並經解碼, 鍵不分大小寫, 值以數值計); 主機可有多個, 故不以URL解析
//同一鍵重複給者驅動拒絕連線, 各次資料庫操作皆失敗, 本函數取何者皆不影響
function isUnackedUrl(url) {
    let q = url.split('#')[0].split('?').slice(1).join('?')
    for (let [k, v] of new URLSearchParams(q)) {
        if (k.toLowerCase() === 'w') {
            return Number(v) === 0
        }
    }
    return false
}


//chkStr, 檢查名為name之字串, 不合者回固定詞彙, 合格回null
function chkStr(name, v) {
    if (!isestr(v)) {
        return `invalid ${name}: must be a non-empty string`
    }
    if (chkOrmStr(v) !== null) {
        return `invalid ${name}: must not contain NUL or lone surrogates`
    }
    return null
}


//chkFind, 查詢與刪除條件: 只收佇列欄位之鍵與原始值; 運算子(如$ne、$where)、巢狀物件與陣列皆不收, 空條件等同全部資料亦不收
function chkFind(find) {
    if (!isPlainObj(find)) {
        return ERR_FIND_OBJ
    }
    let keys = Object.keys(find)
    if (keys.length === 0) {
        return ERR_FIND_EMPTY
    }
    for (let k of keys) {
        if (!FIND_KEYS.has(k)) {
            return ERR_FIND_KEY
        }
        let v = find[k]
        if (!isstr(v) && !isnbr(v) && !isbol(v) && v !== null) {
            return ERR_FIND_VALUE
        }
        if (isstr(v) && chkOrmStr(v) !== null) {
            return ERR_FIND_CHAR
        }
    }
    return null
}


//chkInput, 檢查該函數所需之傳入值, 不合者回固定詞彙, 合格回null
function chkInput(func, _intput) {
    for (let [name, funcs] of [['topic', FUNCS_WITH_TOPIC], ['id', FUNCS_WITH_ID], ['state', FUNCS_WITH_STATE]]) {
        let err = funcs.has(func) ? chkStr(name, get(_intput, name, null)) : null
        if (err !== null) {
            return err
        }
    }
    if (FUNCS_WITH_IDS.has(func)) {
        let ids = get(_intput, 'ids', null)
        if (!isarr(ids) || ids.findIndex((id) => !isestr(id)) >= 0) {
            return ERR_IDS
        }
        if (ids.findIndex((id) => !isGoodStr(id)) >= 0) {
            return ERR_IDS_CHAR
        }
    }
    if (FUNCS_WITH_FIND.has(func)) {
        return chkFind(get(_intput, 'find', null))
    }
    return null
}


//eachBatch, 將ids去重後分批, 依序以fn處理各批(前批完成才執行下一批); fn回傳false者即停止並回false, 全部完成回true
async function eachBatch(ids, fn) {
    let uids = Array.from(new Set(ids))
    for (let i = 0; i < uids.length; i += N_IDS_BATCH) {
        if (!await fn(uids.slice(i, i + N_IDS_BATCH))) {
            return false
        }
    }
    return true
}


/**
 * 建立任務佇列伺服器(以w-conver-ws之WebSocket傳輸, 以MongoDB保存)
 *
 * Inherit: {@link https://yuda-lyu.github.io/w-conver-ws/WConverwsServer.html WConverwsServer}
 *
 * 只把傳輸相關鍵(port、host、heartbeatMs、verifyConn、上限類、onTrace、funLog、logDetail、debug)交給WConverwsServer，其餘鍵(如mongoUrl)不轉傳；綁定位址預設只限本機(127.0.0.1)。
 *
 * 主題(topic)須為非空字串，任何非空字串(含'error'、'execute'、'connChange'、'clientPush'、'__proto__'等)皆只是一般主題，不會觸發或借用本物件之同名事件；
 * subTopic、unsubTopic、pushQueue、modifyQueue、getQueueByTopic、delQueueByTopic收到無效之topic時回{ err: 'invalid topic: must be a non-empty string' }(不回顯值)，不查詢、不寫入、不登記。
 *
 * 用戶端傳入之值皆為查詢、刪除與寫入之條件，本物件為唯一之檢查邊界，不合者回固定詞彙之{ err }(不回顯值)，不呼叫資料庫：
 * modifyQueue、getQueueByID、delQueueByID之id須為非空字串('invalid id: ...')，modifyQueue之state亦須為非空字串('invalid state: ...')；
 * 上述topic、id、state、ids之元素與find之字串值另不得含NUL與孤立代理碼元('invalid topic: must not contain NUL or lone surrogates'等)，因資料庫層之查詢條件不收此類字串；
 * getQueueByIDs、delQueueByIDs之ids須為非空字串之陣列('invalid ids: ...')，空陣列為無作為(查詢回[]、刪除回'success')；每500個id為一批依序執行，任一批失敗即停止並回{ err }(刪除無交易，先前各批已刪)；
 * getQueueByMatches、delQueueByMatches之find須為一般物件且至少一鍵('invalid find: ...')，鍵只收佇列欄位(topic、id、input、output、transData、timeStart、timeExp、timeTakeStart、timeTakeExp、state)，值只收字串、數字、布林、null(不收物件、陣列與運算子)。
 *
 * modifyQueue先以id讀出既有紀錄：不存在回{ err: 'can not find id' }、所給topic與紀錄不符回{ err: 'topic does not match id' }，兩者皆不寫入、不派送；寫入成功後派送之主題與input取紀錄值，output(未給者為null)與state為本次寫入值。
 *
 * 資料庫失敗(以例外回報，或寫入結果表示未寫入)者回固定詞彙之{ err }且不派送：pushQueue為'can not push queue'、modifyQueue為'can not modify queue'、
 * delQueueByTopic、delQueueByID、delQueueByIDs、delQueueByMatches依序為'can not delete queue by topic'、'... by id'、'... by ids'、'... by matches'，
 * getQueueByTopic、getQueueByID、getQueueByIDs、getQueueByMatches依序為'can not get queue by topic'、'... by id'、'... by ids'、'... by matches'；
 * 兩者皆另以本物件之error事件{ msg, err }通報，msg為同一詞彙，err為原錯誤或寫入結果所附之原因(未附者為'not written'；mongoUrl之帳密已遮除，其訊息可能含資料值)。
 *
 * 訂閱由本物件自有之登記表以「連線(clientId)×主題」為單位管理：同一連線重複訂閱同一主題為冪等，退訂只移除該連線對該主題之登記(未訂閱者退訂為成功之空操作)，連線關閉即移除其全部登記。
 * pushQueue與modifyQueue於寫入成功後，對訂閱該主題之每條連線以pushTo送出佇列資料{ topic, id, input, output, state }，用戶端由'serverPush'事件(ctx.mode為'deliver')收到；
 * 派送不影響寫入結果與回傳('success')，任一連線送出失敗不影響其他連線。容量類暫拒(本端外送數達上限'server busy'、用戶端組裝中訊息數或位元組達上限'too many pending')者暫存於該連線之待送列依序重送(不丟棄)，其他失敗(如斷線、逾時、超過訊息上限)以本物件之error事件{ msg: 'can not deliver queue', err }通報，err僅含錯誤類型與代碼之安全摘要，不含酬載。
 *
 * 呼叫stop()當下即清空全部訂閱登記與待送列(待送者各以error事件通報後捨棄)，其後不再派送、重送與登記訂閱；用戶端尚未得到回覆之呼叫reject 'disconnected by server'，而已收到之寫入仍會執行。
 *
 * opt未給或為null者全部取預設，其餘非一般物件於建構時拋錯；mongoUrl、mongoDb、mongoCl、port、host未給(含null)取預設，給了而無效者於建構時同步拋錯(固定詞彙，不含給定值)。
 *
 * @see {@link https://yuda-lyu.github.io/w-conver-ws/WConverwsServer.html WConverwsServer}
 *
 * @class
 * @param {Object} [opt={}] 輸入設定物件，預設{}
 * @param {String} [opt.mongoUrl='mongodb://127.0.0.1:27017'] 輸入連接資料庫字串，須以mongodb://或mongodb+srv://起首，預設'mongodb://127.0.0.1:27017'
 * @param {String} [opt.mongoDb='wqws'] 輸入使用資料庫名稱字串，預設'wqws'
 * @param {String} [opt.mongoCl='queues'] 輸入使用資料表名稱字串，預設'queues'
 * @param {Integer} [opt.port=8080] 輸入WebSocket伺服器所在port，須為0至65535之整數，0為系統配發(實際之埠見funLog之'listening'事件)，預設8080
 * @param {String} [opt.host='127.0.0.1'] 輸入綁定位址，預設'127.0.0.1'(只接受本機連線)，需對外服務者明給'0.0.0.0'
 * @param {Function} [opt.verifyConn] 輸入身分驗證函數(sync或async)，以({ apiType, authorization, query, headers, address })呼叫，回傳(或resolve)嚴格等於true才放行；未給則全部放行。身分驗證責任：本套件不驗證token，只呼叫使用方注入之verifyConn，使用方須自行完整驗證(token有效、使用者存在且啟用、部署方授權)
 * @returns {Object} 回傳通訊物件(WConverwsServer實例)，具ready(Promise恆resolve布林值)、stop()、pushAll()、pushTo()，事件execute、clientPush、connChange、error
 * @example
 *
 * import WRunqwsServer from 'w-runq-ws/dist/w-runqws-server.umd.js'
 *
 * let opt = {
 *     mongoUrl: 'mongodb://username:password@127.0.0.1:27017',
 *     mongoDb: 'wqws',
 *     mongoCl: 'queues',
 *     port: 8080,
 *     //host: '0.0.0.0', //需對外服務者明給, 預設只綁127.0.0.1
 *     verifyConn: async function({ authorization }) {
 *         //使用authorization驗證使用者身份, 須嚴格回傳true才放行
 *         return authorization === 'Bearer my-token'
 *     },
 * }
 *
 * //new
 * let wo = new WRunqwsServer(opt)
 *
 * wo.ready.then(function(ok) {
 *     console.log(ok ? `Server running at: ws://127.0.0.1:${opt.port}` : 'server failed to start')
 *
 *     // //pushAll
 *     // wo.pushAll('server: hi')
 *
 * })
 * wo.on('error', function(msg) {
 *     console.log(`Server[port:${opt.port}]: error`, msg)
 * })
 * wo.on('connChange', function(clientIds) {
 *     console.log(`Server[port:${opt.port}]: now clients: ${clientIds.length}`)
 * })
 * wo.on('execute', function(func, input, pm, ctx) {
 *     console.log(`Server[port:${opt.port}]: execute`, func, input, ctx.clientId)
 *
 *     // if (func === 'add') {
 *     //     pm.resolve(input.p1 + input.p2)
 *     // }
 *
 * })
 * wo.on('clientPush', function(data, ctx) {
 *     console.log(`Server[port:${opt.port}]: clientPush`, ctx.mode, data)
 * })
 *
 */
function WRunqwsServer(opt = {}) {


    //rd, opt須為一般物件(未給者取預設)
    let rd = getOptReader('w-runq-ws WRunqwsServer', opt, { known: [...KEYS_MONGO, ...KEYS_TRANSPORT] }).assertOpt()


    //連線與寫入目標: 給了而無效者拋錯, 不改用預設之目標
    let mongoUrl = rd.strict('mongoUrl', 'mongodb://127.0.0.1:27017', isMongoUrl, 'a mongodb: or mongodb+srv: connection string')
    let mongoDb = rd.strict('mongoDb', 'wqws', isGoodStr, 'a non-empty string without NUL or lone surrogates')
    let mongoCl = rd.strict('mongoCl', 'queues', isGoodStr, 'a non-empty string without NUL or lone surrogates')


    //optTransport, 只轉傳傳輸相關鍵, 其預設與無效值由w-conver-ws判定; 先檢測再建立資料庫物件, 無效而拋錯時不留下未關閉者
    let optTransport = rd.pick(KEYS_TRANSPORT)
    WConverwsServer.parseOpt(optTransport)


    //worm
    let worm = WOrm({
        url: mongoUrl,
        db: mongoDb,
        cl: mongoCl,
    })


    //secrets, 資料庫錯誤訊息須遮除之連線憑證
    let secrets = getDiagSecrets({ urls: [mongoUrl] })


    //bAck, 寫入有無確認; mongoUrl帶w=0者驅動不回報寫入結果(insert之nInserted、save之n恆為0), 不得據以判失敗
    let bAck = !isUnackedUrl(mongoUrl)


    //new
    let wcs = new WConverwsServer(optTransport)


    //stopped, 是否已呼叫stop
    let stopped = false


    //subs, 訂閱登記表(主題 -> 訂閱該主題之clientId集合);
    //主題為任意遠端字串, 故以Map與Set為表, 不使用一般物件亦不借用wcs之事件命名空間(不使用wcs.on、wcs.off、wcs.emit於主題)
    let subs = new Map()


    //backlogs, 各連線之待送列(clientId -> { list: 佇列資料陣列, sending: 首筆是否送出中 }), 僅於該連線回容量類暫拒期間存在
    let backlogs = new Map()


    //subscribe, 登記連線對主題之訂閱, 同一連線重複訂閱為冪等
    function subscribe(topic, clientId) {
        let cids = subs.get(topic)
        if (cids === undefined) {
            cids = new Set()
            subs.set(topic, cids)
        }
        cids.add(clientId)
    }


    //unsubscribe, 只移除該連線對該主題之登記, 未訂閱者為空操作
    function unsubscribe(topic, clientId) {
        let cids = subs.get(topic)
        if (cids === undefined) {
            return
        }
        cids.delete(clientId)
        if (cids.size === 0) {
            subs.delete(topic)
        }
    }


    //connChange, 連線上下線時移除已不在連線清單內者之全部登記
    wcs.on('connChange', function(clientIds) {

        //check, 非陣列者無從判定在線連線, 維持現有登記(已關閉連線之pushTo回'disconnected')
        if (!Array.isArray(clientIds)) {
            return
        }

        //live
        let live = new Set(clientIds)

        //remove
        for (let [topic, cids] of subs) {
            for (let cid of cids) {
                if (!live.has(cid)) {
                    cids.delete(cid)
                }
            }
            if (cids.size === 0) {
                subs.delete(topic)
            }
        }

    })


    //reportDeliverError, 派送失敗經error事件通報安全摘要(不含酬載)
    function reportDeliverError(err) {
        evEmit(wcs, 'error', [{ msg: 'can not deliver queue', err: getDiagBriefErr(err) }], { tag: 'w-runq-ws' })
    }


    //failDb, 資料庫以例外回報之失敗: 用戶端只得固定詞彙, 原錯誤(遮除連線憑證)經error事件交伺服端操作者
    function failDb(msg, err) {
        evEmit(wcs, 'error', [{ msg, err: maskDiagErr(err, secrets) }], { tag: 'w-runq-ws' })
        return { err: msg }
    }


    //failWrite, 寫入呼叫resolve而結果表示未寫入者: 回覆與通報同failDb, 原因取該結果之err
    function failWrite(msg, res) {
        return failDb(msg, get(res, 'err') ?? ERR_NOT_WRITTEN)
    }


    //isBusy, 是否為可重送之容量類暫拒; 停止後不再重送
    function isBusy(err) {
        return !stopped && ERRS_CAPACITY.has(err)
    }


    //drain, 依序重送該連線之待送者; 容量類暫拒則稍候重試同一筆, 其他失敗(含連線已關閉)通報後略過該筆; 清空即回到直接送出
    async function drain(clientId, backlog) {
        let list = backlog.list
        let ms = MS_BUSY_RETRY
        while (list.length > 0) {
            backlog.sending = true
            try {
                await wcs.pushTo(clientId, list[0])
            }
            catch (err) {
                if (isBusy(err)) {
                    backlog.sending = false
                    await delay(ms)
                    ms = Math.min(ms * 2, MS_BUSY_RETRY_MAX)
                    continue
                }
                reportDeliverError(err)
            }
            ms = MS_BUSY_RETRY
            list.shift()
        }
        backlogs.delete(clientId)
    }


    //deliverTo, 對一條連線送出一筆佇列資料; 平時直接送出(送出順序即呼叫順序), 該連線回容量類暫拒時改入待送列依序重送
    function deliverTo(clientId, queue) {

        //backlog
        let backlog = backlogs.get(clientId)
        if (backlog !== undefined) {
            backlog.list.push(queue)
            return
        }

        //pushTo, 於Promise建構函數內呼叫: 呼叫當下即送出(先於本請求之回覆), 其同步拋錯亦轉為reject, 不影響寫入結果與其他連線
        new Promise(function(resolve) {
            resolve(wcs.pushTo(clientId, queue))
        })
            .catch(function(err) {

                //check
                if (!isBusy(err)) {
                    reportDeliverError(err)
                    return
                }

                //同批稍早遭拒者已建待送列則併入, 否則建列並重送
                let b = backlogs.get(clientId)
                if (b !== undefined) {
                    b.list.push(queue)
                    return
                }
                b = { list: [queue], sending: false }
                backlogs.set(clientId, b)
                drain(clientId, b)

            })

    }


    //deliver, 對訂閱該主題之每條連線送出佇列資料, 任一連線失敗不影響其他連線
    function deliver(topic, queue) {

        //cids
        let cids = subs.get(topic)
        if (cids === undefined) {
            return
        }

        //以快照逐一送出
        for (let clientId of Array.from(cids)) {
            deliverTo(clientId, queue)
        }

    }


    //stop, 停止時清空訂閱登記與待送列, 其後不再登記與重送; 待送者各通報一則後捨棄, 送出中之首筆由其自身之結果通報
    let stopTransport = wcs.stop
    wcs.stop = function() {
        stopped = true
        subs.clear()
        for (let { list, sending } of backlogs.values()) {
            for (let i = list.splice(sending ? 1 : 0).length; i > 0; i--) {
                reportDeliverError('disconnected')
            }
        }
        return stopTransport()
    }


    //execute, 以pm.resolve回覆(含{ err }者亦同); 非本套件之func不落定, 由使用端自行掛execute監聽處理
    wcs.on('execute', async function(func, _intput, pm, ctx) {
        //console.log('execute', func, _intput)


        //topic
        let topic = get(_intput, 'topic', null)


        //check input, 先於任何查詢、寫入與登記
        let errInput = chkInput(func, _intput)
        if (errInput !== null) {
            pm.resolve({ err: errInput })
            return
        }


        //_output
        let _output


        //func
        if (func === 'pushQueue') {

            //id
            let id = genID()

            //input
            let input = get(_intput, 'input', null)

            //option
            let option = get(_intput, 'option')

            //r
            let r = {
                topic,
                id,
                input,
                output: null,
                transData: get(option, 'transData', null),
                timeStart: get(option, 'timeStart', null),
                timeExp: get(option, 'timeExp', null),
                timeTakeStart: get(option, 'timeTakeStart', null),
                timeTakeExp: get(option, 'timeTakeExp', null),
                state: 'ready',
            }

            //bWrite
            let bWrite = false

            //insert queue
            await worm.insert(r)
                .then(function(msg) {
                    //console.log('pushQueue then', msg)

                    //check, 未插入者(如唯一索引衝突)
                    if (get(msg, 'ok') !== 1 || (bAck && get(msg, 'nInserted') !== 1)) {
                        _output = failWrite(ERR_PUSH, msg)
                        return
                    }

                    //bWrite
                    bWrite = true

                    //_output
                    _output = 'success'

                })
                .catch(function(msg) {
                    //console.log('pushQueue catch', msg)

                    //_output, 含唯一索引衝突
                    _output = failDb(ERR_PUSH, msg)

                })

            //deliver, 寫入成功後才派送, 位於then與catch之外, 派送失敗不影響寫入結果
            if (bWrite) {
                deliver(topic, {
                    topic,
                    id,
                    input: r.input,
                    output: r.output,
                    state: r.state,
                })
            }

            //resolve
            pm.resolve(_output)

        }
        else if (func === 'modifyQueue') {

            //id
            let id = get(_intput, 'id', null)

            //output
            let output = get(_intput, 'output', null)

            //state
            let state = get(_intput, 'state', null)

            //row, 既有紀錄; 讀取失敗者bRead維持false
            let row = null
            let bRead = false

            //select queue
            await worm.select({ id })
                .then(function(msg) {
                    //console.log('modifyQueue select then', msg)

                    //row
                    row = get(msg, 0, null)
                    bRead = true

                })
                .catch(function(msg) {
                    //console.log('modifyQueue select catch', msg)

                    //_output
                    _output = failDb(ERR_MODIFY, msg)

                })

            //check, 紀錄須存在且其主題與用戶端所給者相符, 否則不寫入亦不派送
            if (!bRead) {
                //_output已為讀取錯誤
            }
            else if (row === null) {

                //_output
                _output = { err: ERR_NOT_FOUND }

            }
            else if (row.topic !== topic) {

                //_output
                _output = { err: ERR_TOPIC_MISMATCH }

            }
            else {

                //bWrite
                let bWrite = false

                //save queue, 不開autoInsert: 讀取後被他方刪除者不得新增無主題之列
                await worm.save({ id, output, state }, { autoInsert: false })
                    .then(function(msg) {
                        //console.log('modifyQueue then', msg)

                        //check, 本筆寫入失敗(ok:0, 不reject)
                        if (get(msg, '0.ok') !== 1) {
                            _output = failWrite(ERR_MODIFY, get(msg, 0))
                            return
                        }

                        //check, 無命中之紀錄(讀取後被他方刪除)
                        if (bAck && get(msg, '0.n') === 0) {
                            _output = { err: ERR_NOT_FOUND }
                            return
                        }

                        //bWrite
                        bWrite = true

                        //_output
                        _output = 'success'

                    })
                    .catch(function(msg) {
                        //console.log('modifyQueue catch', msg)

                        //_output
                        _output = failDb(ERR_MODIFY, msg)

                    })

                //deliver, 寫入成功後才派送, 位於then與catch之外, 派送失敗不影響寫入結果; 主題與input取資料庫之紀錄
                if (bWrite) {
                    deliver(row.topic, {
                        topic: row.topic,
                        id,
                        input: get(row, 'input', null),
                        output,
                        state,
                    })
                }

            }

            //resolve
            pm.resolve(_output)

        }
        else if (func === 'subTopic') {

            //check, 連線以其clientId代表; 已停止者無連線可登記
            let clientId = get(ctx, 'clientId', null)
            if (!isestr(clientId) || stopped) {

                //_output
                _output = { err: ERR_CONN }

            }
            else {

                //subscribe, 同一連線重複訂閱為冪等
                subscribe(topic, clientId)

                //_output
                _output = 'success'

            }

            //resolve
            pm.resolve(_output)

        }
        else if (func === 'unsubTopic') {

            //unsubscribe, 只移除該連線對該主題之登記, 未訂閱者為空操作
            unsubscribe(topic, get(ctx, 'clientId', null))

            //_output
            _output = 'success'

            //resolve
            pm.resolve(_output)

        }
        else if (func === 'delQueueByTopic') {

            //del queue by topic
            await worm.delAll({ topic })
                .then(function(msg) {
                    //console.log('delQueueByTopic then', msg)

                    //_output
                    _output = get(msg, 'ok') === 1 ? 'success' : failWrite(ERR_DEL_TOPIC, msg)

                })
                .catch(function(msg) {
                    //console.log('delQueueByTopic catch', msg)

                    //_output
                    _output = failDb(ERR_DEL_TOPIC, msg)

                })

            //resolve
            pm.resolve(_output)

        }
        else if (func === 'delQueueByID') {

            //id
            let id = get(_intput, 'id', null)

            //del queue by id
            await worm.delAll({ id })
                .then(function(msg) {
                    //console.log('delQueueByID then', msg)

                    //_output
                    _output = get(msg, 'ok') === 1 ? 'success' : failWrite(ERR_DEL_ID, msg)

                })
                .catch(function(msg) {
                    //console.log('delQueueByID catch', msg)

                    //_output
                    _output = failDb(ERR_DEL_ID, msg)

                })

            //resolve
            pm.resolve(_output)

        }
        else if (func === 'delQueueByIDs') {

            //ids
            let ids = get(_intput, 'ids', null)

            //del queue by ids, 任一批失敗即回錯並停止(無交易: 先前各批已刪, 失敗之批可能已刪一部分, 其後各批未執行)
            await eachBatch(ids, async function(batch) {
                let msg = await worm.delAll({ id: { $in: batch } })
                let ok = get(msg, 'ok') === 1
                _output = ok ? 'success' : failWrite(ERR_DEL_IDS, msg)
                return ok
            })
                .then(function() {
                    //console.log('delQueueByIDs then', _output)

                    //_output, 空陣列未執行任何一批
                    _output = _output ?? 'success'

                })
                .catch(function(msg) {
                    //console.log('delQueueByIDs catch', msg)

                    //_output
                    _output = failDb(ERR_DEL_IDS, msg)

                })

            //resolve
            pm.resolve(_output)

        }
        else if (func === 'delQueueByMatches') {

            //find
            let find = get(_intput, 'find', null)

            //del queue by find
            await worm.delAll(find)
                .then(function(msg) {
                    //console.log('delQueueByMatches then', msg)

                    //_output
                    _output = get(msg, 'ok') === 1 ? 'success' : failWrite(ERR_DEL_MATCHES, msg)

                })
                .catch(function(msg) {
                    //console.log('delQueueByMatches catch', msg)

                    //_output
                    _output = failDb(ERR_DEL_MATCHES, msg)

                })

            //resolve
            pm.resolve(_output)

        }
        else if (func === 'getQueueByTopic') {

            //get queue by topic
            await worm.select({ topic })
                .then(function(msg) {
                    //console.log('getQueueByTopic then', msg)

                    //_output
                    _output = msg

                })
                .catch(function(msg) {
                    //console.log('getQueueByTopic catch', msg)

                    //_output
                    _output = failDb(ERR_GET_TOPIC, msg)

                })

            //resolve
            pm.resolve(_output)

        }
        else if (func === 'getQueueByID') {

            //id
            let id = get(_intput, 'id', null)

            //get queue by id
            await worm.select({ id })
                .then(function(msg) {
                    //console.log('getQueueByID then', msg)

                    //_output
                    _output = msg

                })
                .catch(function(msg) {
                    //console.log('getQueueByID catch', msg)

                    //_output
                    _output = failDb(ERR_GET_ID, msg)

                })

            //resolve
            pm.resolve(_output)

        }
        else if (func === 'getQueueByIDs') {

            //ids
            let ids = get(_intput, 'ids', null)

            //kp, 各id之佇列(id -> 佇列陣列)
            let kp = new Map(ids.map((id) => [id, []]))

            //get queue by ids
            await eachBatch(ids, async function(batch) {
                for (let r of await worm.select({ id: { $in: batch } })) {
                    kp.get(r.id)?.push(r)
                }
                return true
            })
                .then(function() {
                    //console.log('getQueueByIDs then', kp)

                    //_output, 依ids逐一對應, 重複之id亦同
                    _output = ids.map((id) => kp.get(id))

                })
                .catch(function(msg) {
                    //console.log('getQueueByIDs catch', msg)

                    //_output
                    _output = failDb(ERR_GET_IDS, msg)

                })

            //resolve
            pm.resolve(_output)

        }
        else if (func === 'getQueueByMatches') {

            //find
            let find = get(_intput, 'find', null)

            //get queue by find
            await worm.select(find)
                .then(function(msg) {
                    //console.log('getQueueByMatches then', msg)

                    //_output
                    _output = msg

                })
                .catch(function(msg) {
                    //console.log('getQueueByMatches catch', msg)

                    //_output
                    _output = failDb(ERR_GET_MATCHES, msg)

                })

            //resolve
            pm.resolve(_output)

        }
        else {
            //其他執行函數
        }


    })


    return wcs
}


export default WRunqwsServer
