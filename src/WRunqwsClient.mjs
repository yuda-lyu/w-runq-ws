import cloneDeep from 'lodash-es/cloneDeep.js'
import get from 'lodash-es/get.js'
import queue from 'wsemi/src/queue.mjs'
import evEmit from 'wsemi/src/evEmit.mjs'
import isarr from 'wsemi/src/isarr.mjs'
import isPlainObj from 'wsemi/src/isPlainObj.mjs'
import chkOrmStr from 'wsemi/src/chkOrmStr.mjs'
import obj2u8arr from 'wsemi/src/obj2u8arr.mjs'
import getOptReader from 'wsemi/src/getOptReader.mjs'
import WConverwsClient from 'w-conver-ws/src/WConverwsClient.mjs'


//傳輸層以JSON序列化, 會把部分條件值改寫成放寬或改變命中者, 而伺服端只看得到改寫後之值, 故此類於用戶端送出前拒收(其餘形態由伺服端檢查)
const ERR_FIND_OBJ = 'invalid find: must be a plain object'
const ERR_FIND_KEY = 'invalid find: keys must be queue fields'
const ERR_FIND_VALUE = 'invalid find: values must be string, finite number, boolean or null'
const ERR_FIND_CHAR = 'invalid find: values must not contain NUL or lone surrogates'
const ERR_OUTPUT = 'invalid output: must be serializable'

//ERR_INPUT, 傳輸層對不可序列化者之reject詞彙; 讀取即拋錯而無從取得快照者, 與pushQueue之input本身送達後會消失者亦以此reject
const ERR_INPUT = 'invalid input: must be serializable'

//ERR_LISTENER, queueChange之監聽者拋錯或其Promise被拒絕時, error事件之msg
const ERR_LISTENER = 'queueChange listener threw'

//KEYS_TRANSPORT, 交給WConverwsClient之鍵, 僅傳輸相關(連線目標、身分、重連、上限、診斷); 其餘鍵(takeNumLimit)不轉傳.
//token、strSplitLength、maxPending、maxPayload為新版已移除之鍵, 照轉使給值者於建構時拋錯, 不靜默忽略
const KEYS_TRANSPORT = [
    'url', 'getToken', 'tokenType', 'timeout',
    'reconnection', 'reconnectionAttempts', 'reconnectionDelay', 'reconnectionDelayMax', 'randomizationFactor',
    'chunkBytes', 'maxMessageBytes', 'maxPendingPerConn', 'maxPendingBytesPerConn', 'window', 'ackTimeoutMs', 'partialTtlMs',
    'onTrace', 'funLog', 'logDetail', 'debug',
    'token', 'strSplitLength', 'maxPending', 'maxPayload',
]


//isBadStr, 是否為含NUL或孤立代理碼元之字串(資料庫之條件檢核不收, 寫入後即無從以該值查詢或刪除); 非字串者由伺服端判定
function isBadStr(v) {
    return typeof v === 'string' && chkOrmStr(v) !== null
}


//isVanish, 名為k之值於序列化後是否消失(函數、Symbol、toJSON回傳此類者), 伺服端將視為未給; 只看該值本身, 不序列化其內容
function isVanish(v, k) {
    if (v !== null && (typeof v === 'object' || typeof v === 'function') && typeof v.toJSON === 'function') {
        v = v.toJSON(k)
    }
    return v === undefined || typeof v === 'function' || typeof v === 'symbol'
}


//isArrive, 名為k之值未給或可送達(不檢查其內容, 內容不可序列化者由傳輸層拒收)
function isArrive(v, k) {
    try {
        return v === undefined || !isVanish(v, k)
    }
    catch (err) {
        return false
    }
}


//chkInput, 送出前之檢查, 不合者回固定詞彙, 合格回null; 其餘形態由伺服端檢查
function chkInput(input) {
    for (let name of ['topic', 'id', 'state']) {
        if (isBadStr(input[name])) {
            return `invalid ${name}: must not contain NUL or lone surrogates`
        }
    }
    if (isarr(input.ids) && input.ids.some(isBadStr)) {
        return 'invalid ids: must not contain NUL or lone surrogates'
    }
    if (!isArrive(input.output, 'output')) {
        return ERR_OUTPUT
    }
    return null
}


//chkPush, pushQueue送出前之檢查: input本身送達後會消失者, 伺服端只看得到未給而寫入null, 故同不可序列化者拒收
function chkPush(input) {
    return chkInput(input) ?? (isArrive(input.input, 'input') ? null : ERR_INPUT)
}


//chkFindWire, 查詢與刪除條件各鍵之傳輸改寫檢查, 不合者回固定詞彙, 合格回null;
//以與傳輸層相同之JSON序列化實測送達值: 鍵消失(undefined、函數、Symbol)或值變成null(NaN、±Infinity、Invalid Date)者拒收, 送達之字串含NUL或孤立代理碼元者亦同
function chkFindWire({ find }) {

    //Symbol鍵不送出
    let keys = Object.keys(find)
    if (Reflect.ownKeys(find).length !== keys.length) {
        return ERR_FIND_KEY
    }

    let sent
    try {
        sent = Object(JSON.parse(JSON.stringify({ find })).find) //整個物件一起序列化, 條件物件自身之toJSON亦涵蓋
    }
    catch (err) {
        return null //無法序列化者(BigInt、循環參照、toJSON拋錯)傳輸層本即以固定詞彙reject
    }
    if (keys.some((k) => !Object.prototype.hasOwnProperty.call(sent, k) || (sent[k] === null && find[k] !== null))) {
        return ERR_FIND_VALUE
    }
    if (keys.some((k) => isBadStr(sent[k]))) {
        return ERR_FIND_CHAR
    }

    return null
}


//佇列函數同時送出(尚未回覆)之上限. 伺服器對每條連線之請求名額有上限(opt.maxInflightPerConn, 預設64), 超過即拒收,
//故超出者於用戶端依呼叫順序等候, 不因呼叫數多而超過名額(大筆輸入之位元組上限另計, 見README). 名額於伺服器收到回覆之確認後才釋放, 同批到達之新請求可能早於釋放,
//故伺服器上限須不小於本值之2倍; 取16, 預設64之下另有32個名額可供使用端自行呼叫之execute
const N_INFLIGHT = 16


/**
 * 建立WebSocket使用者(Node.js與Browser)端物件
 *
 * Inherit: {@link https://yuda-lyu.github.io/w-conver-ws/WConverwsClient.html WConverwsClient}
 *
 * 伺服器以pushTo派送之佇列資料由'serverPush'事件(ctx.mode為'deliver')收到，本物件於當下取快照依序放入待處理列，以queueChange事件交給使用端(見onQueueChange)；廣播(ctx.mode為'broadcast')不入列。
 * 各佇列操作函數回傳之Promise，於傳輸層失敗(斷線、逾時、驗證未過、伺服器忙碌等)或傳入值不可序列化時reject固定詞彙字串；傳入值不合條件與伺服端處理結果之{ err }仍以resolve回傳。
 * 傳入之topic、id、state、ids之元素與find之字串值含NUL或孤立代理碼元者，於送出前即resolve為{ err: 'invalid topic: must not contain NUL or lone surrogates' }等固定詞彙(與伺服端同)，不送出。
 *
 * opt未給或為null者全部取預設，其餘非一般物件於建構時拋錯；url未給(含null)取預設，給了而無效者於建構時同步拋錯(固定詞彙，不含給定值)。
 *
 * 各佇列操作函數同時送出至多16筆(尚未回覆者)，超出者依呼叫順序等候，故大量併發呼叫不會超過伺服器每連線之請求名額(opt.maxInflightPerConn，預設64；伺服器調低時須不小於32)；傳輸層之閒置逾時自實際送出起算。
 *
 * @see {@link https://yuda-lyu.github.io/w-conver-ws/WConverwsClient.html WConverwsClient}
 *
 * @class
 * @param {Object} [opt={}] 輸入設定物件，預設{}，未列者同WConverwsClient(如tokenType、reconnection、timeout)
 * @param {String} [opt.url='ws://localhost:8080'] 輸入WebSocket伺服器ws網址，須為ws:或wss:之絕對網址且不含片段(#)，預設為'ws://localhost:8080'
 * @param {Function} [opt.getToken] 輸入取得token之函數(sync或async)，伺服器以verifyConn驗證身分時使用；未給則不帶token(opt.token已移除，給值者建構時拋錯)
 * @param {Integer} [opt.takeNumLimit=0] 輸入同時處理中之佇列數上限(0為不限)，queueChange之第6個參數cb呼叫後才交下一筆，須為不小於0之整數，無效者取預設0
 * @returns {Object} 回傳通訊物件，可監聽事件connOpen、connClose、connReconnect、error、serverPush、queueChange，可執行函數pushQueue、modifyQueue、subTopic、unsubTopic、getQueueByTopic、getQueueByID、getQueueByIDs、getQueueByMatches、delQueueByTopic、delQueueByID、delQueueByIDs、delQueueByMatches、execute、push、close
 * @example
 *
 * import WRunqwsClient from 'w-runq-ws/dist/w-runqws-client.umd.js'
 *
 * let opt = {
 *     url: 'ws://localhost:8080',
 *     //getToken: () => 'my-token', //伺服器以verifyConn驗證身分時給
 * }
 *
 * let missionTopic = 'parser|texts'
 *
 * //new
 * let wo = new WRunqwsClient(opt)
 *
 * wo.on('connOpen', function() {
 *     console.log('client nodejs[port:8080]: connOpen')
 *
 *     // //delQueueByTopic
 *     // wo.delQueueByTopic(missionTopic)
 *     //     .then(function(msg) {
 *     //         console.log('delQueueByTopic', msg)
 *     //     })
 *
 *     //subTopic
 *     wo.subTopic(missionTopic)
 *
 *     function addMission(n) {
 *
 *         //input
 *         let input = '#' + n
 *
 *         //option
 *         let option = {}
 *
 *         //pushQueue
 *         wo.pushQueue(missionTopic, input, option)
 *
 *     }
 *
 *     //mission
 *     let n = 0
 *     let t = setInterval(function() {
 *         n += 1
 *         addMission(n)
 *         if (n === 10) {
 *             clearInterval(t)
 *         }
 *     }, 50)
 *
 * })
 * wo.on('connClose', function(reason) {
 *     console.log('client nodejs[port:8080]: connClose', reason)
 * })
 * wo.on('connReconnect', function() {
 *     console.log('client nodejs[port:8080]: connReconnect')
 * })
 * wo.on('error', function(msg) {
 *     console.log('client nodejs[port:8080]: error', msg)
 * })
 * wo.on('serverPush', function(data, ctx) {
 *     //console.log('client nodejs[port:8080]: serverPush', ctx.mode, data)
 * })
 * wo.on('queueChange', function(topic, id, input, output, state, cb) {
 *     //console.log('client nodejs[port:8080]: queueChange', topic, id, input, output, state)
 *     console.log('queueChange', input, output, state)
 *
 *     //ready queue
 *     if (topic === missionTopic && state === 'ready') {
 *
 *         setTimeout(function() {
 *
 *             //output
 *             output = 'done(' + input.replace('#', '') + ')'
 *
 *             //state
 *             state = 'finish'
 *
 *             //modifyQueue
 *             wo.modifyQueue(topic, id, input, output, state)
 *
 *             //cb
 *             cb()
 *
 *         }, 1000)
 *
 *     }
 *     else {
 *         cb()
 *     }
 *
 * })
 *
 */
function WRunqwsClient(opt = {}) {


    //rd, opt須為一般物件(未給者取預設)
    let rd = getOptReader('w-runq-ws WRunqwsClient', opt, { known: [...KEYS_TRANSPORT, 'takeNumLimit'] }).assertOpt()


    //takeNumLimit, 無效者取預設0
    let takeNumLimit = rd.int('takeNumLimit', 0, { use: 'count' }, 'a non-negative integer')


    //wcc, 只轉傳傳輸相關鍵, 其預設與無效值(含連線目標url)由w-conver-ws判定
    let wcc = new WConverwsClient(rd.pick(KEYS_TRANSPORT))


    //wq
    let wq = queue(takeNumLimit)


    //release, 釋放一個處理中之名額並交下一筆; 於釋放之過程中再釋放者只計數, 由最外層依序處理, 使大量積壓不逐筆加深呼叫堆疊
    let nRelease = 0
    let bRelease = false
    function release() {
        nRelease++
        if (bRelease) {
            return
        }
        bRelease = true
        while (nRelease > 0) {
            nRelease--
            wq.cb()
        }
        bRelease = false
    }


    //reportListenerError, queueChange之監聽者失敗經error事件交使用端
    function reportListenerError(err) {
        evEmit(wcc, 'error', [{ msg: ERR_LISTENER, err }], { tag: 'w-runq-ws' })
    }


    //wq message
    wq.on('message', function(qs) {

        //get
        let data = wq.get()
        if (!data) {
            return
        }

        //cb, 每筆只釋放一次名額, 重複呼叫者不計
        let bDone = false
        let cb = function() {
            if (bDone) {
                return
            }
            bDone = true
            release()
        }

        //check, 無監聽者時無人呼叫cb, 逕釋放名額
        if (wcc.listenerCount('queueChange') === 0) {
            cb()
            return
        }

        //emit, 監聽者拋錯或其Promise被拒絕時釋放名額並通報; 無error監聽者時由evEmit輸出安全摘要
        evEmit(wcc, 'queueChange', [
            get(data, 'topic', null),
            get(data, 'id', null),
            get(data, 'input', null),
            get(data, 'output', null),
            get(data, 'state', null),
            cb,
        ], {
            tag: 'w-runq-ws',
            funSettle: cb,
            funError: wcc.listenerCount('error') > 0 ? reportListenerError : null,
            logDetail: rd.read('logDetail'),
            funLog: rd.read('funLog'),
        })

    })


    //wcc serverPush, 伺服器以pushTo(ctx.mode為'deliver')派送佇列資料給訂閱該主題之本連線; 廣播不入列
    wcc.on('serverPush', function(data, ctx) {

        //check
        if (get(ctx, 'mode', null) !== 'deliver') {
            return
        }

        //topic
        let topic = get(data, 'topic', null)

        //check
        if (!topic) {
            return
        }

        //push data for queue, 取快照: 使用端於serverPush監聽者內改動資料不影響queueChange
        wq.push(cloneDeep(data))

    })


    //qx, 佇列函數之送出列: 未達上限時於呼叫當下送出, 達上限者依呼叫順序等候前者回覆
    let qx = queue(N_INFLIGHT)
    qx.on('message', function() {

        //get
        let job = qx.get()
        if (!job) {
            return
        }

        //execute, 不論成敗皆釋放名額
        wcc.execute(job.func, job.input)
            .then(job.resolve, job.reject)
            .finally(qx.cb)

    })


    //send, 佇列函數之送出; input於呼叫當下取快照, 等候期間呼叫端改動原物件不影響送出內容;
    //檢查與送出同一份快照(取值一次), 不因存取器兩次取值不同而漏檢, 不合者回{ err }(與伺服端拒收同通道同形狀; ERR_INPUT者同傳輸層以reject), 不送出
    function send(func, _input, chk = chkInput) {
        return new Promise(function(resolve, reject) {

            //input
            let input
            try {
                input = cloneDeep(_input)
            }
            catch (err) {
                reject(ERR_INPUT)
                return
            }

            //check
            let err = chk(input)
            if (err === ERR_INPUT) {
                reject(err)
                return
            }
            if (err !== null) {
                resolve({ err })
                return
            }

            //push
            qx.push({ func, input, resolve, reject })

        })
    }


    //sendFind, 查詢與刪除條件之送出: 傳輸層會改寫成放寬條件者於送出前回{ err }, 不送出
    async function sendFind(func, find) {

        //check, 非一般物件者不送出; 其中類別實例、Object.create(物件)、帶toJSON之函數等送達後成為一般物件而繼承之屬性消失, 伺服端無從分辨;
        //形狀須看原物件, cloneDeep會把取不到constructor之原型重置為一般物件
        if (!isPlainObj(find)) {
            return { err: ERR_FIND_OBJ }
        }

        return send(func, { find }, chkFindWire)
    }


    //isSerializable, 以與傳輸層相同之序列化判定
    function isSerializable(v) {
        return get(obj2u8arr({ v }, { returnWithStateAndMsg: true }), 'state') === 'success'
    }


    /**
     * 佇列發佈事件
     *
     * 伺服器寫入成功後，對訂閱該主題之每條連線派送該佇列資料(見queueChange事件)；派送失敗不影響寫入結果。
     * topic須為不含NUL與孤立代理碼元之非空字串，否則resolve為{ err: 'invalid topic: ...' }，不寫入。
     * input本身送達後會消失(函數、Symbol等)或不可序列化者reject 'invalid input: must be serializable'，不送出。
     *
     * @param {String} topic 輸入主題字串，須為非空字串
     * @param {*} input 輸入佇列用之輸入任意資訊，須可序列化，未給者寫入null
     * @param {Object} [option={}] 輸入設定物件，預設{}
     * @param {Object} [option.transData=null] 輸入佇列移轉資訊物件
     * @param {String} [option.timeStart=null] 輸入佇列建立時間字串
     * @param {String} [option.timeExp=null] 輸入佇列失效時間字串
     * @param {String} [option.timeTakeStart=null] 輸入佇列被拿取時間字串
     * @param {String} [option.timeTakeExp=null] 輸入佇列被拿取失效時間字串
     * @returns {Promise} 回傳Promise，寫入成功resolve為'success'，條件不合或未寫入resolve為{ err }(未寫入者為'can not push queue')；傳輸層失敗(斷線、逾時、驗證未過等)時reject固定詞彙字串
     */
    function pushQueue(topic, input, option = {}) {

        //_input
        let _input = {
            topic,
            input,
            option,
        }

        //execute
        return send('pushQueue', _input, chkPush)

    }
    wcc.pushQueue = pushQueue


    /**
     * 佇列變更事件
     *
     * 伺服器先以id讀出既有紀錄，寫入成功後對訂閱紀錄主題之每條連線派送該佇列資料(見queueChange事件)，其topic與input取紀錄值；派送失敗不影響寫入結果。
     * topic、id、state皆須為不含NUL與孤立代理碼元之非空字串，否則resolve為{ err: 'invalid topic: ...' }、{ err: 'invalid id: ...' }、{ err: 'invalid state: ...' }；
     * output可為任意可序列化之值，其本身送達後會消失(函數、Symbol等)或不可序列化者resolve為{ err: 'invalid output: must be serializable' }，不送出；
     * id不存在resolve為{ err: 'can not find id' }、topic與紀錄不符為{ err: 'topic does not match id' }，以上皆不寫入、不派送。
     *
     * @param {String} topic 輸入主題字串，須為非空字串且與該id紀錄之主題相同
     * @param {String} id 輸入佇列id字串，須為非空字串
     * @param {*} input 輸入佇列用之輸入任意資訊(不寫入, 派送取紀錄值)
     * @param {*} output 輸入佇列用之輸出任意資訊，未給者寫入null
     * @param {String} state 輸入佇列用之狀態字串，須為非空字串
     * @returns {Promise} 回傳Promise，寫入成功resolve為'success'，條件不合、查無紀錄或未寫入resolve為{ err }(未寫入者為'can not modify queue')；傳輸層失敗(斷線、逾時、驗證未過等)時reject固定詞彙字串
     */
    function modifyQueue(topic, id, input, output, state) {

        //_input
        let _input = {
            topic,
            id,
            input,
            output,
            state,
        }

        //execute, 傳輸層以不可序列化拒收而原因在output者, 回output之固定詞彙
        return send('modifyQueue', _input)
            .catch(function(err) {
                if (err === ERR_INPUT && !isSerializable(output)) {
                    return { err: ERR_OUTPUT }
                }
                throw err
            })

    }
    wcc.modifyQueue = modifyQueue


    /**
     * 訂閱事件
     *
     * 訂閱以「連線×主題」為單位登記於伺服器：同一連線重複訂閱同一主題為冪等(只收到一次)，連線關閉即移除該連線之全部訂閱，
     * 重連後為新連線，須重新訂閱(如於open事件內呼叫)。任何非空字串(含'error'、'execute'等)皆只是一般主題，不影響伺服器之事件。
     * topic須為不含NUL與孤立代理碼元之非空字串，否則resolve為{ err: 'invalid topic: ...' }，不登記。
     *
     * @param {String} topic 輸入欲訂閱主題字串，須為非空字串
     * @returns {Promise} 回傳Promise，成功resolve為'success'，條件不合resolve為{ err }；傳輸層失敗(斷線、逾時、驗證未過等)時reject固定詞彙字串
     */
    function subTopic(topic) {

        //_input
        let _input = {
            topic,
        }

        //execute
        return send('subTopic', _input)

    }
    wcc.subTopic = subTopic


    /**
     * 取消訂閱事件
     *
     * 只移除本連線對該主題之訂閱，不影響其他連線之訂閱；本連線未訂閱該主題者為成功之空操作。
     * topic須為不含NUL與孤立代理碼元之非空字串，否則resolve為{ err: 'invalid topic: ...' }。
     *
     * @param {String} topic 輸入欲取消主題字串，須為非空字串
     * @returns {Promise} 回傳Promise，成功(含未訂閱者)resolve為'success'，條件不合resolve為{ err }；傳輸層失敗(斷線、逾時、驗證未過等)時reject固定詞彙字串
     */
    function unsubTopic(topic) {

        //_input
        let _input = {
            topic,
        }

        //execute
        return send('unsubTopic', _input)

    }
    wcc.unsubTopic = unsubTopic


    /**
     * 由訂閱主題取得佇列
     *
     * topic須為不含NUL與孤立代理碼元之非空字串，否則resolve為{ err: 'invalid topic: ...' }。
     *
     * @param {String} topic 輸入訂閱主題字串，須為非空字串
     * @returns {Promise} 回傳Promise，resolve為佇列物件之陣列(查無者為[])，條件不合或資料庫失敗resolve為{ err }；傳輸層失敗(斷線、逾時、驗證未過等)時reject固定詞彙字串
     */
    function getQueueByTopic(topic) {

        //_input
        let _input = {
            topic,
        }

        //execute
        return send('getQueueByTopic', _input)

    }
    wcc.getQueueByTopic = getQueueByTopic


    /**
     * 由佇列id取得佇列
     *
     * id須為不含NUL與孤立代理碼元之非空字串，否則resolve為{ err: 'invalid id: ...' }。
     *
     * @param {String} id 輸入佇列id字串，須為非空字串
     * @returns {Promise} 回傳Promise，resolve為佇列物件之陣列(查無者為[])，條件不合或資料庫失敗resolve為{ err }；傳輸層失敗(斷線、逾時、驗證未過等)時reject固定詞彙字串
     */
    function getQueueByID(id) {

        //_input
        let _input = {
            id,
        }

        //execute
        return send('getQueueByID', _input)

    }
    wcc.getQueueByID = getQueueByID


    /**
     * 由佇列id陣列取得佇列
     *
     * ids須為不含NUL與孤立代理碼元之非空字串陣列(否則resolve為{ err: 'invalid ids: ...' })，空陣列回[]。
     *
     * @param {Array} ids 輸入佇列id字串陣列
     * @returns {Promise} 回傳Promise，resolve為與ids逐一對應之陣列(重複之id亦同)，各元素為該id之佇列物件陣列(查無者為[])，條件不合或資料庫失敗resolve為{ err }；傳輸層失敗(斷線、逾時、驗證未過等)時reject固定詞彙字串
     */
    function getQueueByIDs(ids) {

        //_input
        let _input = {
            ids,
        }

        //execute
        return send('getQueueByIDs', _input)

    }
    wcc.getQueueByIDs = getQueueByIDs


    /**
     * 由查詢條件取得佇列
     *
     * find須為一般物件且至少一鍵，鍵只收佇列欄位、值只收字串、數字、布林、null(不收物件、陣列與運算子)，否則resolve為{ err: 'invalid find: ...' }。
     * 傳輸層會改寫之值(undefined、函數、Symbol、NaN、±Infinity、Invalid Date)、含NUL或孤立代理碼元之字串值、Symbol鍵與非一般物件(如類別實例)，於送出前即resolve為{ err: 'invalid find: ...' }，不送出。
     *
     * @param {Object} find 輸入取得條件物件(多鍵為AND)
     * @returns {Promise} 回傳Promise，resolve為佇列物件之陣列(查無者為[])，條件不合或資料庫失敗resolve為{ err }；傳輸層失敗(斷線、逾時、驗證未過等)時reject固定詞彙字串
     */
    function getQueueByMatches(find) {
        return sendFind('getQueueByMatches', find)
    }
    wcc.getQueueByMatches = getQueueByMatches


    /**
     * 由訂閱主題刪除佇列
     *
     * topic須為不含NUL與孤立代理碼元之非空字串，否則resolve為{ err: 'invalid topic: ...' }，不刪除。
     *
     * @param {String} topic 輸入訂閱主題字串，須為非空字串
     * @returns {Promise} 回傳Promise，成功(含無命中)resolve為'success'，條件不合或資料庫失敗resolve為{ err }；傳輸層失敗(斷線、逾時、驗證未過等)時reject固定詞彙字串
     */
    function delQueueByTopic(topic) {

        //_input
        let _input = {
            topic,
        }

        //execute
        return send('delQueueByTopic', _input)

    }
    wcc.delQueueByTopic = delQueueByTopic


    /**
     * 由佇列id刪除佇列
     *
     * id須為不含NUL與孤立代理碼元之非空字串，否則resolve為{ err: 'invalid id: ...' }，不刪除。
     *
     * @param {String} id 輸入佇列id字串，須為非空字串
     * @returns {Promise} 回傳Promise，成功(含無命中)resolve為'success'，條件不合或資料庫失敗resolve為{ err }；傳輸層失敗(斷線、逾時、驗證未過等)時reject固定詞彙字串
     */
    function delQueueByID(id) {

        //_input
        let _input = {
            id,
        }

        //execute
        return send('delQueueByID', _input)

    }
    wcc.delQueueByID = delQueueByID


    /**
     * 由佇列id陣列刪除佇列
     *
     * ids須為不含NUL與孤立代理碼元之非空字串陣列(否則resolve為{ err: 'invalid ids: ...' }，不刪除任何一筆)；空陣列為成功之無作為。
     * 每500個id為一批依序刪除(無交易)，任一批失敗即停止並resolve為{ err: 'can not delete queue by ids' }：先前各批已刪，失敗之該批可能已刪一部分，其後各批未執行。
     *
     * @param {Array} ids 輸入佇列id字串陣列
     * @returns {Promise} 回傳Promise，成功(含無命中)resolve為'success'，條件不合或資料庫失敗resolve為{ err }；傳輸層失敗(斷線、逾時、驗證未過等)時reject固定詞彙字串
     */
    function delQueueByIDs(ids) {

        //_input
        let _input = {
            ids,
        }

        //execute
        return send('delQueueByIDs', _input)

    }
    wcc.delQueueByIDs = delQueueByIDs


    /**
     * 由刪除條件刪除佇列
     *
     * find須為一般物件且至少一鍵(空物件不收，避免一次刪光)，鍵只收佇列欄位、值只收字串、數字、布林、null(不收物件、陣列與運算子)，否則resolve為{ err: 'invalid find: ...' }，不刪除。
     * 傳輸層會改寫之值(undefined、函數、Symbol、NaN、±Infinity、Invalid Date)、含NUL或孤立代理碼元之字串值、Symbol鍵與非一般物件(如類別實例)，於送出前即resolve為{ err: 'invalid find: ...' }，不送出、不刪除。
     *
     * @param {Object} find 輸入刪除條件物件(多鍵為AND)
     * @returns {Promise} 回傳Promise，成功(含無命中)resolve為'success'，條件不合或資料庫失敗resolve為{ err }；傳輸層失敗(斷線、逾時、驗證未過等)時reject固定詞彙字串
     */
    function delQueueByMatches(find) {
        return sendFind('delQueueByMatches', find)
    }
    wcc.delQueueByMatches = delQueueByMatches


    /**
     * 監聽佇列變更事件
     *
     * 監聽函數以(topic, id, input, output, state, cb)呼叫。opt.takeNumLimit大於0時，每筆處理完須呼叫cb才釋放名額而交下一筆；cb對每筆只生效一次。
     * 監聽函數同步拋錯或其回傳之Promise被拒絕時，視同該筆處理完而釋放名額(該筆不重新交付)，並以error事件{ msg: 'queueChange listener threw', err }通報，err為其所拋之值；無error監聽者時改以opt.funLog輸出(標示、安全摘要、遮罩後之錯誤內容)，未給funLog則以console.error輸出安全摘要(opt.logDetail為true時改為遮罩後之錯誤內容)。
     * 多個監聽函數共用同一個cb，先登記者同步拋錯時其後者不會收到該筆；無監聽函數時收到之資料不保留。
     * 同一筆資料，有名額時本事件先於使用端所掛之serverPush監聽函數，因名額已滿而等候者則晚於它。
     *
     * @memberof WRunqwsClient
     * @example
     * wo.on('queueChange', function(topic, id, input, output, state, cb) {
     *     ...
     *     cb()
     * })
     */
    function onQueueChange() {} onQueueChange()


    return wcc
}


export default WRunqwsClient
