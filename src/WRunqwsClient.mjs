import cloneDeep from 'lodash-es/cloneDeep.js'
import get from 'lodash-es/get.js'
import queue from 'wsemi/src/queue.mjs'
import WConverwsClient from 'w-converws/src/WConverwsClient.mjs'


//佇列函數同時送出(尚未回覆)之上限. 伺服器對每條連線之請求名額有上限(opt.maxInflightPerConn, 預設64), 超過即拒收,
//故超出者於用戶端依序等候, 不因大量併發呼叫而遭拒. 名額於伺服器收到回覆之確認後才釋放, 同批到達之新請求可能早於釋放,
//故伺服器上限須不小於本值之2倍; 取16, 預設64之下另有32個名額可供使用端自行呼叫之execute
const N_INFLIGHT = 16


/**
 * 建立WebSocket使用者(Node.js與Browser)端物件
 *
 * Inherit: {@link https://yuda-lyu.github.io/w-converws/WConverwsClient.html WConverwsClient}
 *
 * 伺服器以pushTo派送之佇列資料由'serverPush'事件(ctx.mode為'deliver')收到，本物件依序放入待處理列，以queueChange事件交給使用端；廣播(ctx.mode為'broadcast')不入列。
 * 各佇列操作函數回傳之Promise，於傳輸層失敗(斷線、逾時、驗證未過、伺服器忙碌等)時reject固定詞彙字串；伺服端處理結果(含{ err })仍以resolve回傳。
 * 各佇列操作函數同時送出至多16筆(尚未回覆者)，超出者依呼叫順序等候，故大量併發呼叫不會超過伺服器每連線之請求名額(opt.maxInflightPerConn，預設64；伺服器調低時須不小於32)；傳輸層之閒置逾時自實際送出起算。
 *
 * @see {@link https://yuda-lyu.github.io/w-converws/WConverwsClient.html WConverwsClient}
 *
 * @class
 * @param {Object} [opt={}] 輸入設定物件，預設{}，未列者同WConverwsClient(如tokenType、reconnection、timeout)
 * @param {String} [opt.url='ws://localhost:8080'] 輸入WebSocket伺服器ws網址，預設為'ws://localhost:8080'
 * @param {Function} [opt.getToken] 輸入取得token之函數(sync或async)，伺服器以verifyConn驗證身分時使用；未給則不帶token(opt.token已移除，給值者建構時拋錯)
 * @param {Integer} [opt.takeNumLimit=0] 輸入同時處理中之佇列數上限(0為不限)，queueChange之第6個參數cb呼叫後才交下一筆
 * @returns {Object} 回傳通訊物件，可監聽事件connOpen、connClose、connReconnect、error、serverPush、queueChange，可執行函數pushQueue、modifyQueue、subTopic、unsubTopic、getQueueByTopic、getQueueByID、getQueueByIDs、getQueueByMatches、delQueueByTopic、delQueueByID、delQueueByIDs、delQueueByMatches、execute、push、close
 * @example
 *
 * import WRunqwsClient from 'w-runqws/dist/w-runqws-client.umd.js'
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
     * 伺服器寫入成功後，對訂閱該主題之每條連線派送該佇列資料(見queueChange事件)；派送失敗不影響寫入結果。
     * topic須為非空字串，無效時resolve為{ err: 'invalid topic: must be a non-empty string' }，不寫入。
     *
     * @param {String} topic 輸入主題字串，須為非空字串
     * @param {*} input 輸入佇列用之輸入任意資訊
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
     * @param {String} topic 輸入訂閱主題字串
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
     * @param {String} id 輸入佇列id字串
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
     * @param {Object} find 輸入取得條件物件
     */
    function getQueueByMatches(find) {

        //_input
        let _input = {
            find,
        }

        //execute
        return send('getQueueByMatches', _input)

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
     * @param {String} id 輸入佇列id字串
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
     * @param {Object} find 輸入刪除條件物件
     */
    function delQueueByMatches(find) {

        //_input
        let _input = {
            find,
        }

        //execute
        return send('delQueueByMatches', _input)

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
