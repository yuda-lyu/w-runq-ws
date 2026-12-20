import cloneDeep from 'lodash-es/cloneDeep.js'
import get from 'lodash-es/get.js'
import queue from 'wsemi/src/queue.mjs'
import isPlainObj from 'wsemi/src/isPlainObj.mjs'
import WConverwsClient from 'w-conver-ws/src/WConverwsClient.mjs'


//傳輸層以JSON序列化, 會把部分條件值改寫成放寬或改變命中者, 而伺服端只看得到改寫後之值, 故此類於用戶端送出前拒收(其餘形態由伺服端檢查)
const ERR_FIND_OBJ = 'invalid find: must be a plain object'
const ERR_FIND_KEY = 'invalid find: keys must be queue fields'
const ERR_FIND_VALUE = 'invalid find: values must be string, finite number, boolean or null'


//chkFindWire, 查詢與刪除條件各鍵之傳輸改寫檢查, 不合者回固定詞彙, 合格回null;
//以與傳輸層相同之JSON序列化實測送達值: 鍵消失(undefined、函數、Symbol)或值變成null(NaN、±Infinity、Invalid Date)者拒收
function chkFindWire(find) {

    //非物件者送達後仍非一般物件, 由伺服端拒收
    if (find === null || typeof find !== 'object') {
        return null
    }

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
 * 伺服器以pushTo派送之佇列資料由'serverPush'事件(ctx.mode為'deliver')收到，本物件依序放入待處理列，以queueChange事件交給使用端；廣播(ctx.mode為'broadcast')不入列。
 * 各佇列操作函數回傳之Promise，於傳輸層失敗(斷線、逾時、驗證未過、伺服器忙碌等)時reject固定詞彙字串；伺服端處理結果(含{ err })仍以resolve回傳。
 * 各佇列操作函數同時送出至多16筆(尚未回覆者)，超出者依呼叫順序等候，故大量併發呼叫不會超過伺服器每連線之請求名額(opt.maxInflightPerConn，預設64；伺服器調低時須不小於32)；傳輸層之閒置逾時自實際送出起算。
 *
 * @see {@link https://yuda-lyu.github.io/w-conver-ws/WConverwsClient.html WConverwsClient}
 *
 * @class
 * @param {Object} [opt={}] 輸入設定物件，預設{}，未列者同WConverwsClient(如tokenType、reconnection、timeout)
 * @param {String} [opt.url='ws://localhost:8080'] 輸入WebSocket伺服器ws網址，預設為'ws://localhost:8080'
 * @param {Function} [opt.getToken] 輸入取得token之函數(sync或async)，伺服器以verifyConn驗證身分時使用；未給則不帶token(opt.token已移除，給值者建構時拋錯)
 * @param {Integer} [opt.takeNumLimit=0] 輸入同時處理中之佇列數上限(0為不限)，queueChange之第6個參數cb呼叫後才交下一筆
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


    //cloneDeep
    opt = cloneDeep(opt)


    //default
    if (!opt.url) {
        opt.url = 'ws://localhost:8080'
    }
    if (!opt.takeNumLimit) {
        opt.takeNumLimit = 0
    }


    //wcc
    let wcc = new WConverwsClient(opt)


    //wq
    let wq = queue(opt.takeNumLimit)


    //wq message
    wq.on('message', function(qs) {

        //get
        let data = wq.get()
        if (!data) {
            return
        }

        //emit
        wcc.emit('queueChange',
            get(data, 'topic', null),
            get(data, 'id', null),
            get(data, 'input', null),
            get(data, 'output', null),
            get(data, 'state', null),
            function() {

                //cb
                wq.cb()

            }
        )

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

        //push data for queue
        wq.push(data)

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


    //send, 佇列函數之送出; input於呼叫當下取快照, 等候期間呼叫端改動原物件不影響送出內容
    function send(func, _input) {
        return new Promise(function(resolve, reject) {
            qx.push({ func, input: cloneDeep(_input), resolve, reject })
        })
    }


    //sendFind, 查詢與刪除條件之送出: 傳輸層會改寫成放寬條件者於送出前回{ err }(與伺服端拒收同通道同形狀), 不送出;
    //檢查與送出同一份快照(取值一次), 不因存取器兩次取值不同而漏檢
    function sendFind(func, find) {
        return new Promise(function(resolve, reject) {
            //非一般物件(類別實例、Object.create(物件)、帶toJSON之函數等)送達後成為一般物件, 繼承之屬性消失;
            //形狀須看原物件, cloneDeep會把取不到constructor之原型重置為一般物件
            if (find !== null && (typeof find === 'object' || typeof find === 'function') && !isPlainObj(find)) {
                resolve({ err: ERR_FIND_OBJ })
                return
            }
            let _input = cloneDeep({ find })
            let err = chkFindWire(_input.find)
            if (err !== null) {
                resolve({ err })
                return
            }
            send(func, _input).then(resolve, reject)
        })
    }


    /**
     * 佇列發佈事件
     *
     * 伺服器寫入成功後，對訂閱該主題之每條連線派送該佇列資料(見queueChange事件)；派送失敗不影響寫入結果。
     * topic須為非空字串，無效時resolve為{ err: 'invalid topic: must be a non-empty string' }，不寫入。
     *
     * @param {String} topic 輸入主題字串，須為非空字串
     * @param {*} input 輸入佇列用之輸入任意資訊
     * @param {Object} [option={}] 輸入設定物件，預設{}
     * @param {Object} [option.transData=null] 輸入佇列移轉資訊物件
     * @param {String} [option.timeStart=null] 輸入佇列建立時間字串
     * @param {String} [option.timeExp=null] 輸入佇列失效時間字串
     * @param {String} [option.timeTakeStart=null] 輸入佇列被拿取時間字串
     * @param {String} [option.timeTakeExp=null] 輸入佇列被拿取失效時間字串
     */
    function pushQueue(topic, input, option = {}) {

        //_input
        let _input = {
            topic,
            input,
            option,
        }

        //execute
        return send('pushQueue', _input)

    }
    wcc.pushQueue = pushQueue


    /**
     * 佇列變更事件
     *
     * 伺服器先以id讀出既有紀錄，寫入成功後對訂閱紀錄主題之每條連線派送該佇列資料(見queueChange事件)，其topic與input取紀錄值；派送失敗不影響寫入結果。
     * topic須為非空字串(無效時resolve為{ err: 'invalid topic: must be a non-empty string' })、id須為非空字串(否則{ err: 'invalid id: must be a non-empty string' })；
     * id不存在resolve為{ err: 'can not find id' }、topic與紀錄不符為{ err: 'topic does not match id' }，以上皆不寫入、不派送。
     *
     * @param {String} topic 輸入主題字串，須為非空字串且與該id紀錄之主題相同
     * @param {String} id 輸入佇列id字串，須為非空字串
     * @param {*} input 輸入佇列用之輸入任意資訊(不寫入, 派送取紀錄值)
     * @param {*} output 輸入佇列用之輸出任意資訊
     * @param {String} state 輸入佇列用之狀態字串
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

        //execute
        return send('modifyQueue', _input)

    }
    wcc.modifyQueue = modifyQueue


    /**
     * 訂閱事件
     *
     * 訂閱以「連線×主題」為單位登記於伺服器：同一連線重複訂閱同一主題為冪等(只收到一次)，連線關閉即移除該連線之全部訂閱，
     * 重連後為新連線，須重新訂閱(如於open事件內呼叫)。任何非空字串(含'error'、'execute'等)皆只是一般主題，不影響伺服器之事件。
     * topic須為非空字串，無效時resolve為{ err: 'invalid topic: must be a non-empty string' }，不登記；成功resolve為'success'。
     *
     * @param {String} topic 輸入欲訂閱主題字串，須為非空字串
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
     * topic須為非空字串，無效時resolve為{ err: 'invalid topic: must be a non-empty string' }；成功resolve為'success'。
     *
     * @param {String} topic 輸入欲取消主題字串，須為非空字串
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
     * topic須為非空字串，無效時resolve為{ err: 'invalid topic: must be a non-empty string' }。
     *
     * @param {String} topic 輸入訂閱主題字串，須為非空字串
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
     * id須為非空字串，無效時resolve為{ err: 'invalid id: must be a non-empty string' }。
     *
     * @param {String} id 輸入佇列id字串，須為非空字串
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
     * ids須為非空字串之陣列(否則resolve為{ err: 'invalid ids: must be an array of non-empty strings' })，空陣列回[]。
     *
     * @param {Array} ids 輸入佇列id字串陣列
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
     * 傳輸層會改寫之值(undefined、函數、Symbol、NaN、±Infinity、Invalid Date)、Symbol鍵與非一般物件(如類別實例)，於送出前即resolve為{ err: 'invalid find: ...' }，不送出。
     *
     * @param {Object} find 輸入取得條件物件(多鍵為AND)
     */
    function getQueueByMatches(find) {
        return sendFind('getQueueByMatches', find)
    }
    wcc.getQueueByMatches = getQueueByMatches


    /**
     * 由訂閱主題刪除佇列
     *
     * topic須為非空字串，無效時resolve為{ err: 'invalid topic: must be a non-empty string' }，不刪除。
     *
     * @param {String} topic 輸入訂閱主題字串，須為非空字串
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
     * id須為非空字串，無效時resolve為{ err: 'invalid id: must be a non-empty string' }，不刪除。
     *
     * @param {String} id 輸入佇列id字串，須為非空字串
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
     * ids須為非空字串之陣列(否則resolve為{ err: 'invalid ids: must be an array of non-empty strings' })，不刪除任何一筆；空陣列為成功之無作為。
     *
     * @param {Array} ids 輸入佇列id字串陣列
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
     * 傳輸層會改寫之值(undefined、函數、Symbol、NaN、±Infinity、Invalid Date)、Symbol鍵與非一般物件(如類別實例)，於送出前即resolve為{ err: 'invalid find: ...' }，不送出、不刪除。
     *
     * @param {Object} find 輸入刪除條件物件(多鍵為AND)
     */
    function delQueueByMatches(find) {
        return sendFind('delQueueByMatches', find)
    }
    wcc.delQueueByMatches = delQueueByMatches


    /**
     * 監聽佇列變更事件
     *
     * @memberof WRunqwsClient
     * @example
     * wo.on('queueChange', function() {
        *     ...
        * })
        */
    function onQueueChange() {} onQueueChange()


    return wcc
}


export default WRunqwsClient
