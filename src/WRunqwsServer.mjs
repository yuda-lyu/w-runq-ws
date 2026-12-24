import cloneDeep from 'lodash-es/cloneDeep.js'
import get from 'lodash-es/get.js'
import map from 'lodash-es/map.js'
import pick from 'lodash-es/pick.js'
import genID from 'wsemi/src/genID.mjs'
import evEmit from 'wsemi/src/evEmit.mjs'
import isestr from 'wsemi/src/isestr.mjs'
import isstr from 'wsemi/src/isstr.mjs'
import isnbr from 'wsemi/src/isnbr.mjs'
import isbol from 'wsemi/src/isbol.mjs'
import isarr from 'wsemi/src/isarr.mjs'
import isPlainObj from 'wsemi/src/isPlainObj.mjs'
import delay from 'wsemi/src/delay.mjs'
import getDiagBriefErr from 'wsemi/src/getDiagBriefErr.mjs'
import WConverwsServer from 'w-conver-ws/src/WConverwsServer.mjs' //rollup編譯時得剔除http與ws
import WOrm from 'w-orm-mongodb/src/WOrmMongodb.mjs' //rollup編譯時得剔除mongodb與stream


//用戶端傳入之值會成為資料庫之查詢、刪除、寫入條件, 伺服端是唯一之檢查邊界(物件型之值可含查詢運算子而擴大命中);
//各函數須帶之值與其形態如下, 不合者回固定詞彙之{ err }(不回顯值), 先於任何查詢、寫入與登記
const FUNCS_WITH_TOPIC = new Set(['pushQueue', 'modifyQueue', 'subTopic', 'unsubTopic', 'getQueueByTopic', 'delQueueByTopic']) //topic須為非空字串
const FUNCS_WITH_ID = new Set(['modifyQueue', 'getQueueByID', 'delQueueByID']) //id須為非空字串
const FUNCS_WITH_IDS = new Set(['getQueueByIDs', 'delQueueByIDs']) //ids須為非空字串之陣列(空陣列為無作為)
const FUNCS_WITH_FIND = new Set(['getQueueByMatches', 'delQueueByMatches']) //find須為佇列欄位與原始值之一般物件且至少一鍵

//FIND_KEYS, find可用之鍵: 佇列資料之欄位(pushQueue寫入者)
const FIND_KEYS = new Set(['topic', 'id', 'input', 'output', 'transData', 'timeStart', 'timeExp', 'timeTakeStart', 'timeTakeExp', 'state'])

const ERR_TOPIC = 'invalid topic: must be a non-empty string'
const ERR_ID = 'invalid id: must be a non-empty string'
const ERR_IDS = 'invalid ids: must be an array of non-empty strings'
const ERR_FIND_OBJ = 'invalid find: must be a plain object'
const ERR_FIND_EMPTY = 'invalid find: must have at least one key'
const ERR_FIND_KEY = 'invalid find: keys must be queue fields'
const ERR_FIND_VALUE = 'invalid find: values must be string, number, boolean or null'
const ERR_NOT_FOUND = 'can not find id'
const ERR_TOPIC_MISMATCH = 'topic does not match id'
const ERR_CONN = 'can not find connection'

//寫入呼叫resolve而結果表示未寫入者(w-orm-mongodb之save逐筆ok:0、insert因主鍵已存在而nInserted:0), 各站回固定詞彙, 不派送
const ERR_PUSH = 'can not push queue'
const ERR_MODIFY = 'can not modify queue'
const ERR_DEL_TOPIC = 'can not delete queue by topic'
const ERR_DEL_ID = 'can not delete queue by id'
const ERR_DEL_IDS = 'can not delete queue by ids'
const ERR_DEL_MATCHES = 'can not delete queue by matches'

//交給WConverwsServer之鍵, 僅傳輸相關(位址、身分驗證、上限、診斷); 其餘鍵(mongoUrl等)不轉傳.
//strSplitLength、maxPending、maxPayload為新版已移除之鍵, 照轉使給值者於建構時拋錯, 不靜默忽略
const KEYS_TRANSPORT = [
    'port', 'host', 'heartbeatMs', 'verifyConn',
    'chunkBytes', 'maxMessageBytes', 'maxPendingPerConn', 'maxPendingBytesPerConn', 'maxPendingBytesTotal', 'maxInflightPerConn', 'window', 'ackTimeoutMs', 'partialTtlMs',
    'onTrace', 'funLog', 'logDetail', 'debug',
    'strSplitLength', 'maxPending', 'maxPayload',
]

//ERRS_CAPACITY, 傳輸層因容量上限而暫拒之值: 本端外送數達上限('server busy')、對端組裝中之訊息數或位元組達上限('too many pending'), 稍後重送可成功
const ERRS_CAPACITY = new Set(['server busy', 'too many pending'])

//MS_BUSY_RETRY, 容量類暫拒後重送之首次等待毫秒數, 連續暫拒者逐次加倍至MS_BUSY_RETRY_MAX(大筆資料每次被拒皆已耗傳輸量)
const MS_BUSY_RETRY = 20
const MS_BUSY_RETRY_MAX = 1000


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
    }
    return null
}


//chkInput, 檢查該函數所需之傳入值, 不合者回固定詞彙, 合格回null
function chkInput(func, _intput) {
    if (FUNCS_WITH_TOPIC.has(func) && !isestr(get(_intput, 'topic', null))) {
        return ERR_TOPIC
    }
    if (FUNCS_WITH_ID.has(func) && !isestr(get(_intput, 'id', null))) {
        return ERR_ID
    }
    if (FUNCS_WITH_IDS.has(func)) {
        let ids = get(_intput, 'ids', null)
        if (!isarr(ids) || ids.findIndex((id) => !isestr(id)) >= 0) {
            return ERR_IDS
        }
    }
    if (FUNCS_WITH_FIND.has(func)) {
        return chkFind(get(_intput, 'find', null))
    }
    return null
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
 * modifyQueue、getQueueByID、delQueueByID之id須為非空字串('invalid id: ...')；
 * getQueueByIDs、delQueueByIDs之ids須為非空字串之陣列('invalid ids: ...')，空陣列為無作為(查詢回[]、刪除回'success')；
 * getQueueByMatches、delQueueByMatches之find須為一般物件且至少一鍵('invalid find: ...')，鍵只收佇列欄位(topic、id、input、output、transData、timeStart、timeExp、timeTakeStart、timeTakeExp、state)，值只收字串、數字、布林、null(不收物件、陣列與運算子)。
 *
 * modifyQueue先以id讀出既有紀錄：不存在回{ err: 'can not find id' }、所給topic與紀錄不符回{ err: 'topic does not match id' }，兩者皆不寫入、不派送；寫入成功後派送之主題與input取紀錄值，output與state為本次寫入值。
 *
 * 寫入結果表示未寫入者(資料庫回報逐筆失敗，不reject)回固定詞彙之{ err }且不派送：pushQueue為'can not push queue'、modifyQueue為'can not modify queue'、
 * delQueueByTopic、delQueueByID、delQueueByIDs、delQueueByMatches依序為'can not delete queue by topic'、'... by id'、'... by ids'、'... by matches'。
 *
 * 訂閱由本物件自有之登記表以「連線(clientId)×主題」為單位管理：同一連線重複訂閱同一主題為冪等，退訂只移除該連線對該主題之登記(未訂閱者退訂為成功之空操作)，連線關閉即移除其全部登記。
 * pushQueue與modifyQueue於寫入成功後，對訂閱該主題之每條連線以pushTo送出佇列資料{ topic, id, input, output, state }，用戶端由'serverPush'事件(ctx.mode為'deliver')收到；
 * 派送不影響寫入結果與回傳('success')，任一連線送出失敗不影響其他連線。容量類暫拒(本端外送數達上限'server busy'、用戶端組裝中訊息數或位元組達上限'too many pending')者暫存於該連線之待送列依序重送(不丟棄)，其他失敗(如斷線、逾時、超過訊息上限)以本物件之error事件{ msg: 'can not deliver queue', err }通報，err僅含錯誤類型與代碼之安全摘要，不含酬載。
 *
 * @see {@link https://yuda-lyu.github.io/w-conver-ws/WConverwsServer.html WConverwsServer}
 *
 * @class
 * @param {Object} [opt={}] 輸入設定物件，預設{}
 * @param {String} [opt.mongoUrl='mongodb://127.0.0.1:27017'] 輸入連接資料庫字串，預設'mongodb://127.0.0.1:27017'
 * @param {String} [opt.mongoDb='wqws'] 輸入使用資料庫名稱字串，預設'wqws'
 * @param {String} [opt.mongoCl='queues'] 輸入使用資料表名稱字串，預設'queues'
 * @param {Integer} [opt.port=8080] 輸入WebSocket伺服器所在port，0為系統配發(實際之埠見funLog之'listening'事件)，未給或無效者取預設8080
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


    //cloneDeep
    opt = cloneDeep(opt)


    //default
    if (!opt.mongoUrl) {
        opt.mongoUrl = 'mongodb://127.0.0.1:27017'
    }
    if (!opt.mongoDb) {
        opt.mongoDb = 'wqws'
    }
    if (!opt.mongoCl) {
        opt.mongoCl = 'queues'
    }


    //worm
    let worm = WOrm({
        url: opt.mongoUrl,
        db: opt.mongoDb,
        cl: opt.mongoCl,
    })


    //bAck, 寫入有無確認; mongoUrl帶w=0者驅動不回報寫入結果(insert之nInserted、save之n恆為0), 不得據以判失敗
    let bAck = !/[?&]w=0(?=&|$)/i.test(opt.mongoUrl)


    //new, 只轉傳傳輸相關鍵; 埠之預設與無效值由w-conver-ws判定
    let wcs = new WConverwsServer(pick(opt, KEYS_TRANSPORT))


    //subs, 訂閱登記表(主題 -> 訂閱該主題之clientId集合);
    //主題為任意遠端字串, 故以Map與Set為表, 不使用一般物件亦不借用wcs之事件命名空間(不使用wcs.on、wcs.off、wcs.emit於主題)
    let subs = new Map()


    //backlogs, 各連線之待送列(clientId -> 佇列資料陣列), 僅於該連線回容量類暫拒期間存在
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


    //drain, 依序重送該連線之待送者; 容量類暫拒則稍候重試同一筆, 其他失敗(含連線已關閉)通報後略過該筆; 清空即回到直接送出
    async function drain(clientId, list) {
        let ms = MS_BUSY_RETRY
        while (list.length > 0) {
            try {
                await wcs.pushTo(clientId, list[0])
            }
            catch (err) {
                if (ERRS_CAPACITY.has(err)) {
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

        //list
        let list = backlogs.get(clientId)
        if (list !== undefined) {
            list.push(queue)
            return
        }

        //pushTo, 於Promise建構函數內呼叫: 呼叫當下即送出(先於本請求之回覆), 其同步拋錯亦轉為reject, 不影響寫入結果與其他連線
        new Promise(function(resolve) {
            resolve(wcs.pushTo(clientId, queue))
        })
            .catch(function(err) {

                //check
                if (!ERRS_CAPACITY.has(err)) {
                    reportDeliverError(err)
                    return
                }

                //同批稍早遭拒者已建待送列則併入, 否則建列並重送
                let l = backlogs.get(clientId)
                if (l !== undefined) {
                    l.push(queue)
                    return
                }
                l = [queue]
                backlogs.set(clientId, l)
                drain(clientId, l)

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
                        _output = { err: ERR_PUSH }
                        return
                    }

                    //bWrite
                    bWrite = true

                    //_output
                    _output = 'success'

                })
                .catch(function(msg) {
                    //console.log('pushQueue catch', msg)

                    //_output, 唯一索引衝突(MongoDB錯誤碼11000)即未插入, 回固定詞彙, 不轉發含索引名與鍵值之訊息
                    _output = { err: get(msg, 'code') === 11000 ? ERR_PUSH : msg }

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
                    _output = { err: msg }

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
                            _output = { err: ERR_MODIFY }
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
                        _output = { err: msg }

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

            //check, 連線以其clientId代表
            let clientId = get(ctx, 'clientId', null)
            if (!isestr(clientId)) {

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
                    _output = get(msg, 'ok') === 1 ? 'success' : { err: ERR_DEL_TOPIC }

                })
                .catch(function(msg) {
                    //console.log('delQueueByTopic catch', msg)

                    //_output
                    _output = { err: msg }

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
                    _output = get(msg, 'ok') === 1 ? 'success' : { err: ERR_DEL_ID }

                })
                .catch(function(msg) {
                    //console.log('delQueueByID catch', msg)

                    //_output
                    _output = { err: msg }

                })

            //resolve
            pm.resolve(_output)

        }
        else if (func === 'delQueueByIDs') {

            //ids
            let ids = get(_intput, 'ids', null)

            //pms
            let pms = map(ids, function(id) {

                //del queue by id
                return worm.delAll({ id })

            })

            //map
            await Promise.all(pms)
                .then(function(msg) {
                    //console.log('delQueueByIDs then', msg)

                    //_output, msg為各id之刪除結果, 任一失敗即回錯(其餘id可能已刪, 無交易)
                    _output = msg.every((r) => get(r, 'ok') === 1) ? 'success' : { err: ERR_DEL_IDS }

                })
                .catch(function(msg) {
                    //console.log('delQueueByIDs catch', msg)

                    //_output
                    _output = { err: msg }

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
                    _output = get(msg, 'ok') === 1 ? 'success' : { err: ERR_DEL_MATCHES }

                })
                .catch(function(msg) {
                    //console.log('delQueueByMatches catch', msg)

                    //_output
                    _output = { err: msg }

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
                    _output = { err: msg }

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
                    _output = { err: msg }

                })

            //resolve
            pm.resolve(_output)

        }
        else if (func === 'getQueueByIDs') {

            //ids
            let ids = get(_intput, 'ids', null)

            //pms
            let pms = map(ids, function(id) {

                //get queue by id
                return worm.select({ id })

            })

            //map
            await Promise.all(pms)
                .then(function(msg) {
                    //console.log('getQueueByIDs then', msg)

                    //_output
                    _output = msg

                })
                .catch(function(msg) {
                    //console.log('getQueueByIDs catch', msg)

                    //_output
                    _output = { err: msg }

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
                    _output = { err: msg }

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
