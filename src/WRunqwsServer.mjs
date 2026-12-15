import cloneDeep from 'lodash-es/cloneDeep.js'
import get from 'lodash-es/get.js'
import map from 'lodash-es/map.js'
import genID from 'wsemi/src/genID.mjs'
import evEmit from 'wsemi/src/evEmit.mjs'
import isestr from 'wsemi/src/isestr.mjs'
import getDiagBriefErr from 'wsemi/src/getDiagBriefErr.mjs'
import WConverwsServer from 'w-converws/src/WConverwsServer.mjs' //rollup編譯時得剔除ws與events
import WOrm from 'w-orm-mongodb/src/WOrmMongodb.mjs' //rollup編譯時得剔除mongodb與stream


//需topic之函數, 其topic須為非空字串, 無效時回固定詞彙之{ err }(不回顯值), 先於任何寫入與登記
const FUNCS_WITH_TOPIC = new Set(['pushQueue', 'modifyQueue', 'subTopic', 'unsubTopic', 'delQueueByTopic'])
const ERR_TOPIC = 'invalid topic: must be a non-empty string'
const ERR_CONN = 'can not find connection'


/**
 * 建立WebSocket伺服器
 *
 * Inherit: {@link https://yuda-lyu.github.io/w-converws/WConverwsServer.html WConverwsServer}
 *
 * 主題(topic)須為非空字串，任何非空字串(含'error'、'execute'、'clientChange'、'__proto__'等)皆只是一般主題，不會觸發或借用本物件之同名事件；
 * subTopic、unsubTopic、pushQueue、modifyQueue、delQueueByTopic收到無效之topic時回{ err: 'invalid topic: must be a non-empty string' }(不回顯值)，不寫入、不登記。
 * 訂閱由本物件自有之登記表以「連線×主題」為單位管理：同一連線重複訂閱同一主題為冪等，退訂只移除該連線對該主題之登記(未訂閱者退訂為成功之空操作)，連線關閉即移除其全部登記。
 * pushQueue與modifyQueue於寫入成功後，對訂閱該主題之每條連線送出{ _mode: 'deliver', data: { topic, id, input, output, state } }；
 * 派送不影響寫入結果，任一連線送出失敗(拋錯)不影響其他連線，亦不改變回傳('success')，失敗以本物件之error事件{ msg: 'can not deliver queue', err }通報，err僅含錯誤類型與代碼之安全摘要，不含酬載。
 *
 * @see {@link https://yuda-lyu.github.io/w-converws/WConverwsServer.html WConverwsServer}
 *
 * @class
 * @param {Object} [opt={}] 輸入設定物件，預設{}
 * @param {String} [opt.url='mongodb://127.0.0.1:27017'] 輸入連接資料庫字串，預設'mongodb://127.0.0.1:27017'
 * @param {String} [opt.db='wqws'] 輸入使用資料庫名稱字串，預設'wqws'
 * @param {String} [opt.cl='queues'] 輸入使用資料表名稱字串，預設'queues'
 * @param {Integer} [opt.port=8080] 輸入WebSocket伺服器所在port，預設8080
 * @param {Function} opt.authenticate 輸入使用者身份認證函數，供伺服器端驗證之用，函數會傳入使用者端連線之token參數，回傳為Promise，resolve(true)為驗證通過，resolve(false)為驗證不通過
 * @returns {Object} 回傳通訊物件，可監聽事件open、error、clientChange、execute、broadcast、deliver，可使用函數broadcast
 * @example
 *
 * import WRunqwsServer from 'w-runqws/dist/w-runqws-server.umd.js'
 *
 * let opt = {
 *     mongoUrl: 'mongodb://username:password@127.0.0.1:27017',
 *     mongoDb: 'wqws',
 *     mongoCl: 'queues',
 *     port: 8080,
 *     authenticate: async function(token) {
 *         //使用token驗證使用者身份
 *         return new Promise(function(resolve, reject) {
 *             setTimeout(function() {
 *                 resolve(true)
 *             }, 1000)
 *         })
 *     },
 * }
 *
 * //new
 * let wo = new WRunqwsServer(opt)
 *
 * wo.on('open', function() {
 *     console.log(`Server running at: ws://localhost:${opt.port}`)
 *
 *     // //broadcast
 *     // let n = 0
 *     // setInterval(() => {
 *     //     n += 1
 *     //     wo.broadcast(`server: broadcast: hi(${n})`)
 *     // }, 1000)
 *
 * })
 * wo.on('error', function(err) {
 *     console.log(`Server[port:${opt.port}]: error`, err)
 * })
 * wo.on('clientChange', function(clients) {
 *     console.log(`Server[port:${opt.port}]: now clients: ${clients.length}`)
 * })
 * wo.on('execute', function(func, input, cb) {
 *     console.log(`Server[port:${opt.port}]: execute`, func, input)
 *
 *     // if (func === 'add') {
 *     //     let r = input.p1 + input.p2
 *     //     cb(r)
 *     // }
 *
 * })
 * wo.on('broadcast', function(data) {
 *     console.log(`Server[port:${opt.port}]: broadcast`, data)
 * })
 * wo.on('deliver', function(data) {
 *     console.log(`Server[port:${opt.port}]: deliver`, data)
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
    if (!opt.port) {
        opt.port = 8080
    }


    //worm
    let worm = WOrm({
        url: opt.mongoUrl,
        db: opt.mongoDb,
        cl: opt.mongoCl,
    })


    //new
    let wcs = new WConverwsServer(opt)


    //subs, 訂閱登記表(主題 -> 訂閱該主題之連線集合), 連線以w-converws給予各連線專屬之sendData代表;
    //主題為任意遠端字串, 故以Map與Set為表, 不使用一般物件亦不借用wcs之事件命名空間(不使用wcs.on、wcs.off、wcs.emit於主題)
    let subs = new Map()


    //subscribe, 登記連線對主題之訂閱, 同一連線重複訂閱為冪等
    function subscribe(topic, sendData) {
        let sds = subs.get(topic)
        if (sds === undefined) {
            sds = new Set()
            subs.set(topic, sds)
        }
        sds.add(sendData)
    }


    //unsubscribe, 只移除該連線對該主題之登記, 未訂閱者為空操作
    function unsubscribe(topic, sendData) {
        let sds = subs.get(topic)
        if (sds === undefined) {
            return
        }
        sds.delete(sendData)
        if (sds.size === 0) {
            subs.delete(topic)
        }
    }


    //clientChange, 連線上下線時移除已不在連線陣列內者之全部登記
    wcs.on('clientChange', function(clients) {

        //check, 非陣列者無從判定在線連線, 維持現有登記(已關閉連線之sendData不會送出)
        if (!Array.isArray(clients)) {
            return
        }

        //live
        let live = new Set()
        for (let c of clients) {
            if (c && typeof c.sendData === 'function') {
                live.add(c.sendData)
            }
        }

        //remove
        for (let [topic, sds] of subs) {
            for (let sd of sds) {
                if (!live.has(sd)) {
                    sds.delete(sd)
                }
            }
            if (sds.size === 0) {
                subs.delete(topic)
            }
        }

    })


    //deliver, 對訂閱該主題之每條連線送出佇列資料, 任一連線送出拋錯不影響其他連線, 失敗經error事件通報安全摘要(不含酬載)
    function deliver(topic, queue) {

        //sds
        let sds = subs.get(topic)
        if (sds === undefined) {
            return
        }

        //data
        let data = {
            _mode: 'deliver',
            data: queue,
        }

        //sendData, 以快照逐一送出
        for (let sendData of Array.from(sds)) {
            try {
                sendData(data)
            }
            catch (err) {
                evEmit(wcs, 'error', [{ msg: 'can not deliver queue', err: getDiagBriefErr(err) }], { tag: 'w-runqws' })
            }
        }

    }


    //execute
    wcs.on('execute', async function(func, _intput, callback, sendData) {
        //console.log('execute', func, _intput)


        //topic
        let topic = get(_intput, 'topic', null)


        //check topic, 先於任何寫入與登記
        if (FUNCS_WITH_TOPIC.has(func) && !isestr(topic)) {
            callback({ err: ERR_TOPIC })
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

                    //bWrite
                    bWrite = true

                    //_output
                    _output = 'success'

                })
                .catch(function(msg) {
                    //console.log('pushQueue catch', msg)

                    //_output
                    _output = { err: msg }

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

            //callback
            callback(_output)

        }
        else if (func === 'modifyQueue') {

            //id
            let id = get(_intput, 'id', null)

            //check
            if (id !== null) {

                //input
                let input = get(_intput, 'input', null)

                //output
                let output = get(_intput, 'output', null)

                //state
                let state = get(_intput, 'state', null)

                //r
                let r = {
                    id,
                    output,
                    state,
                }

                //bWrite
                let bWrite = false

                //save queue
                await worm.save(r)
                    .then(function(msg) {
                        //console.log('modifyQueue then', msg)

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

                //deliver, 寫入成功後才派送, 位於then與catch之外, 派送失敗不影響寫入結果
                if (bWrite) {
                    deliver(topic, {
                        topic,
                        id,
                        input,
                        output,
                        state,
                    })
                }

            }
            else {

                //_output
                _output = { err: `can not find id` }

            }

            //callback
            callback(_output)

        }
        else if (func === 'subTopic') {

            //check, 連線以其專屬之sendData代表
            if (typeof sendData !== 'function') {

                //_output
                _output = { err: ERR_CONN }

            }
            else {

                //subscribe, 同一連線重複訂閱為冪等
                subscribe(topic, sendData)

                //_output
                _output = 'success'

            }

            //callback
            callback(_output)

        }
        else if (func === 'unsubTopic') {

            //unsubscribe, 只移除該連線對該主題之登記, 未訂閱者為空操作
            unsubscribe(topic, sendData)

            //_output
            _output = 'success'

            //callback
            callback(_output)

        }
        else if (func === 'delQueueByTopic') {

            //del queue by topic
            await worm.delAll({ topic })
                .then(function(msg) {
                    //console.log('delQueueByTopic then', msg)

                    //_output
                    _output = 'success'

                })
                .catch(function(msg) {
                    //console.log('delQueueByTopic catch', msg)

                    //_output
                    _output = { err: msg }

                })

            //callback
            callback(_output)

        }
        else if (func === 'delQueueByID') {

            //id
            let id = get(_intput, 'id', null)

            //check
            if (id !== null) {

                //del queue by id
                await worm.delAll({ id })
                    .then(function(msg) {
                    //console.log('delQueueByID then', msg)

                        //_output
                        _output = 'success'

                    })
                    .catch(function(msg) {
                    //console.log('delQueueByID catch', msg)

                        //_output
                        _output = { err: msg }

                    })

            }
            else {

                //_output
                _output = { err: `can not find id` }

            }

            //callback
            callback(_output)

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

                    //_output
                    _output = 'success'

                })
                .catch(function(msg) {
                    //console.log('delQueueByIDs catch', msg)

                    //_output
                    _output = { err: msg }

                })

            //callback
            callback(_output)

        }
        else if (func === 'delQueueByMatches') {

            //find
            let find = get(_intput, 'find', null)

            //del queue by find
            await worm.delAll(find)
                .then(function(msg) {
                    //console.log('delQueueByMatches then', msg)

                    //_output
                    _output = 'success'

                })
                .catch(function(msg) {
                    //console.log('delQueueByMatches catch', msg)

                    //_output
                    _output = { err: msg }

                })

            //callback
            callback(_output)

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

            //callback
            callback(_output)

        }
        else if (func === 'getQueueByID') {

            //id
            let id = get(_intput, 'id', null)

            //check
            if (id !== null) {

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

            }
            else {

                //_output
                _output = { err: `can not find id` }

            }

            //callback
            callback(_output)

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

            //callback
            callback(_output)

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

            //callback
            callback(_output)

        }
        else {
            //其他執行函數
        }


    })


    return wcs
}


export default WRunqwsServer
