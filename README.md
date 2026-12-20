# w-runq-ws
An operator for websocket in nodejs and browser.

![language](https://img.shields.io/badge/language-JavaScript-orange.svg) 
[![npm version](http://img.shields.io/npm/v/w-runq-ws.svg?style=flat)](https://npmjs.org/package/w-runq-ws) 
[![license](https://img.shields.io/npm/l/w-runq-ws.svg?style=flat)](https://npmjs.org/package/w-runq-ws) 
[![npm download](https://img.shields.io/npm/dt/w-runq-ws.svg)](https://npmjs.org/package/w-runq-ws) 
[![npm download](https://img.shields.io/npm/dm/w-runq-ws.svg)](https://npmjs.org/package/w-runq-ws) 
[![jsdelivr download](https://img.shields.io/jsdelivr/npm/hm/w-runq-ws.svg)](https://www.jsdelivr.com/package/npm/w-runq-ws)

## 定位
經WebSocket派送並以MongoDB保存之任務佇列套件

## 何時用 / 不適用
- 適用:生產者推送任務,Node.js 或瀏覽器之消費者即時接收並回寫結果
- 適用:任務與結果存於 MongoDB,供查詢與刪除
- 適用:消費端以 `takeNumLimit` 限制同時處理之任務數
- 不適用:單一行程內之佇列與限量,請用 `wsemi` 之 `queue`、`pmQueue`
- 不適用:只需 WebSocket 呼叫與廣播,請用 `w-conver-ws`
- 不適用:需獨占分派(同主題之各訂閱者皆會收到),或需逾時重派(`timeExp` 等欄位只儲存、不執行)
- 不適用:需離線補送(消費者訂閱前推入之任務只存資料庫,不會自動送達,須以 `getQueueByTopic` 等自行取回)
- 不適用:需要依主題或操作分別授權之場景(`opt.verifyConn` 只判定連線與請求之身分,通過者可呼叫全部佇列函數、訂閱任意主題;未給 `verifyConn` 時全部放行,勿對不可信網路開放)

## API 一覽
<!-- wpt:api:start -->

| 名稱 | 參數 | 說明 |
| --- | --- | --- |
| WRunqwsClient | [opt], [opt.url], [opt.getToken], [opt.takeNumLimit] | 建立WebSocket使用者(Node.js與Browser)端物件 |
| WRunqwsServer | [opt], [opt.mongoUrl], [opt.mongoDb], [opt.mongoCl], [opt.port], [opt.host], [opt.verifyConn] | 建立任務佇列伺服器(以w-conver-ws之WebSocket傳輸, 以MongoDB保存) |

<!-- wpt:api:end -->

## Parts
`w-runq-ws` includes 2 parts: 
* `w-runq-ws-server`: for nodejs server
* `w-runq-ws-client`: for nodejs and browser client

## Installation

### Using npm(ES6 module):
```alias
npm i w-runq-ws
```

#### Example for w-runq-ws-server:
> **Link:** [[dev source code](https://github.com/yuda-lyu/w-runq-ws/blob/master/srv.mjs)]
```alias
import WRunqwsServer from 'w-runq-ws/dist/w-runqws-server.umd.js'

let opt = {
    mongoUrl: 'mongodb://username:password@127.0.0.1:27017',
    mongoDb: 'wqws',
    mongoCl: 'queues',
    port: 8080,
    //host: '0.0.0.0', //預設只綁定127.0.0.1(只接受本機連線), 需對外服務者明給
    verifyConn: function({ apiType, authorization }) {
        //使用authorization驗證使用者身份, 此處僅示範, 須嚴格回傳true才放行
        return authorization === 'Bearer demo-token'
    },
}

//new
let wo = new WRunqwsServer(opt)

wo.ready.then(function(ok) {
    console.log(ok ? `Server running at: ws://127.0.0.1:${opt.port}` : 'Server failed to start')

    // //pushAll
    // let n = 0
    // setInterval(() => {
    //     n += 1
    //     wo.pushAll(`server: pushAll: hi(${n})`)
    // }, 1000)

})
wo.on('error', function(msg) {
    console.log(`Server[port:${opt.port}]: error`, msg)
})
wo.on('connChange', function(clientIds) {
    console.log(`Server[port:${opt.port}]: now clients: ${clientIds.length}`)
})
wo.on('execute', function(func, input, pm, ctx) {
    console.log(`Server[port:${opt.port}]: execute`, func, input, ctx.clientId)

    // if (func === 'add') {
    //     pm.resolve(input.p1 + input.p2)
    // }

})
wo.on('clientPush', function(data, ctx) {
    console.log(`Server[port:${opt.port}]: clientPush`, ctx.mode, data)
})
```

#### Example for w-runq-ws-client:
> Consumer, **Link:** [[dev source code](https://github.com/yuda-lyu/w-runq-ws/blob/master/scl-c1p0-cm.mjs)]
> 
`Consumer` gets missions from `Producer`, and handles each queue.
```alias
import WRunqwsClient from 'w-runq-ws/dist/w-runqws-client.umd.js'

let opt = {
    url: 'ws://127.0.0.1:8080',
    getToken: () => 'demo-token', //伺服器以verifyConn驗證身分時給
    takeNumLimit: 1, //0 for non-blocking, 1~n for blocking and need to call cb() in queueChange
}

let missionTopic = 'parser|texts'

//new
let wo = new WRunqwsClient(opt)

wo.on('connOpen', function() {
    console.log('client nodejs[port:8080]: connOpen')

    // //delQueueByTopic
    // wo.delQueueByTopic(missionTopic)
    //     .then(function(msg) {
    //         console.log('delQueueByTopic', msg)
    //     })

    //subTopic, 重連後為新連線, 故於每次connOpen訂閱
    wo.subTopic(missionTopic)
        .catch(function(err) {
            console.log('client nodejs[port:8080]: subTopic failed', err)
        })

})
wo.on('connClose', function(reason) {
    console.log('client nodejs[port:8080]: connClose', reason)
})
wo.on('error', function(msg) {
    console.log('client nodejs[port:8080]: error', msg)
})
wo.on('connReconnect', function() {
    console.log('client nodejs[port:8080]: connReconnect')
})
wo.on('serverPush', function(data, ctx) {
    //console.log('client nodejs[port:8080]: serverPush', ctx.mode, data)
})
wo.on('queueChange', function(topic, id, input, output, state, cb) {
    //console.log('client nodejs[port:8080]: queueChange', topic, id, input, output, state, cb)

    //ready queue
    if (topic === missionTopic && state === 'ready') {
        console.log('queueChange', input, output, state)

        setTimeout(function() {

            //output
            output = 'done(' + input.replace('#', '') + ')'

            //state
            state = 'finish'

            //modifyQueue
            wo.modifyQueue(topic, id, input, output, state)
                .catch(function(err) {
                    console.log('client nodejs[port:8080]: modifyQueue failed', err)
                })

            //cb
            console.log('queueChange done', input, output, state)
            cb()

        }, 1000)

    }
    else {

        //cb
        //console.log('queueChange skip', input, output, state)
        cb()

    }

})


// blocking, takeNumLimit=1
// queueChange #1 null ready
// queueChange done #1 done(1) finish
// queueChange #2 null ready
// queueChange done #2 done(2) finish
// queueChange #3 null ready
// queueChange done #3 done(3) finish
// queueChange #4 null ready
// queueChange done #4 done(4) finish
// queueChange #5 null ready
// queueChange done #5 done(5) finish
// queueChange #6 null ready
// queueChange done #6 done(6) finish
// queueChange #7 null ready
// queueChange done #7 done(7) finish
// queueChange #8 null ready
// queueChange done #8 done(8) finish
// queueChange #9 null ready
// queueChange done #9 done(9) finish
// queueChange #10 null ready
// queueChange done #10 done(10) finish


// blocking, takeNumLimit=2
// queueChange #1 null ready
// queueChange #2 null ready
// queueChange done #1 done(1) finish
// queueChange #3 null ready
// queueChange done #2 done(2) finish
// queueChange #4 null ready
// queueChange done #3 done(3) finish
// queueChange #5 null ready
// queueChange done #4 done(4) finish
// queueChange #6 null ready
// queueChange done #5 done(5) finish
// queueChange #7 null ready
// queueChange done #6 done(6) finish
// queueChange #8 null ready
// queueChange done #7 done(7) finish
// queueChange #9 null ready
// queueChange done #8 done(8) finish
// queueChange #10 null ready
// queueChange done #9 done(9) finish
// queueChange done #10 done(10) finish


// non-blocking, takeNumLimit=0
// queueChange #1 null ready
// queueChange #2 null ready
// queueChange #3 null ready
// queueChange #4 null ready
// queueChange #5 null ready
// queueChange #6 null ready
// queueChange #7 null ready
// queueChange #8 null ready
// queueChange #9 null ready
// queueChange #10 null ready
// queueChange done #1 done(1) finish
// queueChange done #2 done(2) finish
// queueChange done #3 done(3) finish
// queueChange done #4 done(4) finish
// queueChange done #5 done(5) finish
// queueChange done #6 done(6) finish
// queueChange done #7 done(7) finish
// queueChange done #8 done(8) finish
// queueChange done #9 done(9) finish
// queueChange done #10 done(10) finish
```
> Producer, **Link:** [[dev source code](https://github.com/yuda-lyu/w-runq-ws/blob/master/scl-c1p0-pd.mjs)]

`Producer` sends missions to `Consumer`.
```alias
import WRunqwsClient from 'w-runq-ws/dist/w-runqws-client.umd.js'

let opt = {
    url: 'ws://127.0.0.1:8080',
    getToken: () => 'demo-token', //伺服器以verifyConn驗證身分時給
    //takeNumLimit: 0, //no restrictions required for producer
}

let missionTopic = 'parser|texts'

//new
let wo = new WRunqwsClient(opt)

wo.on('connOpen', function() {
    console.log('client nodejs[port:8080]: connOpen')

    //subTopic
    wo.subTopic(missionTopic)
        .catch(function(err) {
            console.log('client nodejs[port:8080]: subTopic failed', err)
        })

    function addMission(n) {

        //input
        let input = '#' + n

        //option
        let option = {}

        //pushQueue
        wo.pushQueue(missionTopic, input, option)
            .catch(function(err) {
                console.log('client nodejs[port:8080]: pushQueue failed', err)
            })

    }

    //mission
    let n = 0
    let t = setInterval(function() {
        n += 1
        addMission(n)
        if (n === 10) {
            clearInterval(t)
        }
    }, 20)

})
wo.on('connClose', function(reason) {
    console.log('client nodejs[port:8080]: connClose', reason)
})
wo.on('error', function(msg) {
    console.log('client nodejs[port:8080]: error', msg)
})
wo.on('connReconnect', function() {
    console.log('client nodejs[port:8080]: connReconnect')
})
wo.on('serverPush', function(data, ctx) {
    //console.log('client nodejs[port:8080]: serverPush', ctx.mode, data)
})
wo.on('queueChange', function(topic, id, input, output, state) {
    //console.log('client nodejs[port:8080]: queueChange', topic, id, input, output, state)
})
```

#### In a complicated situation:
> Consumer, **Link:** [[dev source code](https://github.com/yuda-lyu/w-runq-ws/blob/master/scl-c2p1-cm.mjs)]

> Producer, **Link:** [[dev source code](https://github.com/yuda-lyu/w-runq-ws/blob/master/scl-c2p1-pd.mjs)]

1. `Producer` sends missions to `Consumer`.
2. `Consumer` handles each queue.
3. `Consumer` produces the other result(for combination e.g.), and saves it in a queue.
4. `Producer` gets results from the queue.
5. `Producer` removes queues in database.

### In a browser(UMD module):

Add script for w-runq-ws-client.
```alias
<script src="https://yuda-lyu.github.io/w-runq-ws/dist/w-runqws-client.umd.js"></script>
```

#### Example for w-runq-ws-client:
> Consumer, **Link:** [[dev source code](https://github.com/yuda-lyu/w-runq-ws/blob/master/web-c1p0-cm.html)]
> 
`Consumer` gets missions from `Producer`, and handles each queue.
```alias
let opt = {
    url: 'ws://127.0.0.1:8080',
    getToken: function() { return 'demo-token' }, //伺服器以verifyConn驗證身分時給
    takeNumLimit: 1, //0 for non-blocking, 1~n for blocking and need to call cb() in queueChange
}

let missionTopic = 'parser|texts'

//new
let WRunqwsClient = window['w-runqws-client']
let wo = new WRunqwsClient(opt)

wo.on('connOpen', function() {
    console.log('client web: connOpen')

    // //delQueueByTopic
    // wo.delQueueByTopic(missionTopic)
    //     .then(function(msg) {
    //         console.log('delQueueByTopic', msg)
    //     })

    //subTopic, 重連後為新連線, 故於每次connOpen訂閱
    wo.subTopic(missionTopic)
        .catch(function(err) {
            console.log('client web: subTopic failed', err)
        })

})
wo.on('connClose', function(reason) {
    console.log('client web: connClose', reason)
})
wo.on('error', function(msg) {
    console.log('client web: error', msg)
})
wo.on('connReconnect', function() {
    console.log('client web: connReconnect')
})
wo.on('serverPush', function(data, ctx) {
    //console.log('client web: serverPush', ctx.mode, data)
})
wo.on('queueChange', function(topic, id, input, output, state, cb) {
    //console.log('client web: queueChange', topic, id, input, output, state, cb)

    //ready queue
    if (topic === missionTopic && state === 'ready') {
        console.log('queueChange', input, output, state)

        setTimeout(function() {

            //output
            output = 'done(' + input.replace('#', '') + ')'

            //state
            state = 'finish'

            //modifyQueue
            wo.modifyQueue(topic, id, input, output, state)
                .catch(function(err) {
                    console.log('client web: modifyQueue failed', err)
                })

            //cb
            console.log('queueChange done', input, output, state)
            cb()

        }, 1000)

    }
    else {

        //cb
        //console.log('queueChange skip', input, output, state)
        cb()

    }

})


// blocking, takeNumLimit=1
// queueChange #1 null ready
// queueChange done #1 done(1) finish
// queueChange #2 null ready
// queueChange done #2 done(2) finish
// queueChange #3 null ready
// queueChange done #3 done(3) finish
// queueChange #4 null ready
// queueChange done #4 done(4) finish
// queueChange #5 null ready
// queueChange done #5 done(5) finish
// queueChange #6 null ready
// queueChange done #6 done(6) finish
// queueChange #7 null ready
// queueChange done #7 done(7) finish
// queueChange #8 null ready
// queueChange done #8 done(8) finish
// queueChange #9 null ready
// queueChange done #9 done(9) finish
// queueChange #10 null ready
// queueChange done #10 done(10) finish


// blocking, takeNumLimit=2
// queueChange #1 null ready
// queueChange #2 null ready
// queueChange done #1 done(1) finish
// queueChange #3 null ready
// queueChange done #2 done(2) finish
// queueChange #4 null ready
// queueChange done #3 done(3) finish
// queueChange #5 null ready
// queueChange done #4 done(4) finish
// queueChange #6 null ready
// queueChange done #5 done(5) finish
// queueChange #7 null ready
// queueChange done #6 done(6) finish
// queueChange #8 null ready
// queueChange done #7 done(7) finish
// queueChange #9 null ready
// queueChange done #8 done(8) finish
// queueChange #10 null ready
// queueChange done #9 done(9) finish
// queueChange done #10 done(10) finish


// non-blocking, takeNumLimit=0
// queueChange #1 null ready
// queueChange #2 null ready
// queueChange #3 null ready
// queueChange #4 null ready
// queueChange #5 null ready
// queueChange #6 null ready
// queueChange #7 null ready
// queueChange #8 null ready
// queueChange #9 null ready
// queueChange #10 null ready
// queueChange done #1 done(1) finish
// queueChange done #2 done(2) finish
// queueChange done #3 done(3) finish
// queueChange done #4 done(4) finish
// queueChange done #5 done(5) finish
// queueChange done #6 done(6) finish
// queueChange done #7 done(7) finish
// queueChange done #8 done(8) finish
// queueChange done #9 done(9) finish
// queueChange done #10 done(10) finish
```
> Producer, **Link:** [[dev source code](https://github.com/yuda-lyu/w-runq-ws/blob/master/web-c1p0-pd.html)]

`Producer` sends missions to `Consumer`.
```alias
let opt = {
    url: 'ws://127.0.0.1:8080',
    getToken: function() { return 'demo-token' }, //伺服器以verifyConn驗證身分時給
    //takeNumLimit: 0, //no restrictions required for producer
}

let missionTopic = 'parser|texts'

//new
let WRunqwsClient = window['w-runqws-client']
let wo = new WRunqwsClient(opt)

wo.on('connOpen', function() {
    console.log('client web: connOpen')

    //subTopic
    wo.subTopic(missionTopic)
        .catch(function(err) {
            console.log('client web: subTopic failed', err)
        })

    function addMission(n) {

        //input
        let input = '#' + n

        //option
        let option = {}

        //pushQueue
        wo.pushQueue(missionTopic, input, option)
            .catch(function(err) {
                console.log('client web: pushQueue failed', err)
            })

    }

    //mission
    let n = 0
    let t = setInterval(function() {
        n += 1
        addMission(n)
        if (n === 10) {
            clearInterval(t)
        }
    }, 20)

})
wo.on('connClose', function(reason) {
    console.log('client web: connClose', reason)
})
wo.on('error', function(msg) {
    console.log('client web: error', msg)
})
wo.on('connReconnect', function() {
    console.log('client web: connReconnect')
})
wo.on('serverPush', function(data, ctx) {
    //console.log('client web: serverPush', ctx.mode, data)
})
wo.on('queueChange', function(topic, id, input, output, state) {
    //console.log('client web: queueChange', topic, id, input, output, state)
})
```

## 用法
前置條件:本機已啟動 MongoDB(`mongodb://127.0.0.1:27017`)。`import 'w-runq-ws'` 之預設匯出為伺服端,用戶端請以 `w-runq-ws/dist/w-runqws-client.umd.js` 匯入。結束時以用戶端之 `close()` 與伺服端之 `stop()` 關閉。

```alias
import WRunqwsServer from 'w-runq-ws'
import WRunqwsClient from 'w-runq-ws/dist/w-runqws-client.umd.js'

let port = 18763
let url = `ws://127.0.0.1:${port}`
let topic = 'example|texts'
let token = 'demo-token'

let wos = new WRunqwsServer({
    mongoUrl: 'mongodb://127.0.0.1:27017',
    mongoDb: 'wqws_example',
    mongoCl: 'queues',
    port,
    verifyConn: ({ authorization }) => authorization === `Bearer ${token}`,
})
if (!await wos.ready) {
    console.log('server failed to start')
    process.exit(1)
}

let opened = (wo) => new Promise((resolve, reject) => {
    wo.once('connOpen', resolve)
    wo.once('connClose', reject)
})

//消費者
let cm = new WRunqwsClient({ url, getToken: () => token, takeNumLimit: 1 })
let pmDone = new Promise((resolve) => {
    cm.on('queueChange', (t, id, input, output, state, cb) => {
        if (state === 'ready') {
            cm.modifyQueue(t, id, input, `done(${input})`, 'finish')
                .catch((err) => console.log('modifyQueue failed', err))
        }
        else if (state === 'finish') {
            resolve({ input, output, state })
        }
        cb()
    })
})

//生產者
let pd = new WRunqwsClient({ url, getToken: () => token })

await Promise.all([opened(cm), opened(pd)])
await cm.subTopic(topic)
let r = await pd.pushQueue(topic, '#1')
if (r !== 'success') {
    console.log('pushQueue failed', r)
    process.exit(1)
}
console.log(await pmDone)
// => { input: '#1', output: 'done(#1)', state: 'finish' }

await pd.delQueueByTopic(topic)
await cm.close()
await pd.close()
await wos.stop()
```

## 主題訂閱與派送
- **登記單位**:伺服端以套件自有之登記表記錄訂閱,單位為「連線(`clientId`)× 主題」,不借用傳輸物件之事件命名空間;主題可為任意非空字串(含 `error`、`execute`、`connChange`、`clientPush`、`__proto__`、`constructor` 等),皆只是一般主題,不會觸發或移除伺服端之事件監聽.
- **主題條件**:`subTopic`、`unsubTopic`、`pushQueue`、`modifyQueue`、`getQueueByTopic`、`delQueueByTopic` 之 `topic` 須為非空字串,否則回傳 `{ err: 'invalid topic: must be a non-empty string' }`,不查詢、不寫入、不登記,訊息不回顯傳入之值.
- **`subTopic`**:同一連線對同一主題重複訂閱為冪等(只登記一次,派送時只收到一份).
- **`unsubTopic`**:只移除該連線自己之登記,不影響同主題之其他連線;取消未訂閱之主題視為成功(`'success'`).
- **連線關閉**:該連線之全部登記隨即移除(伺服端之 `connChange` 事件);用戶端重連後為新連線,須再次 `subTopic`(用戶端不會自動重訂,請於 `connOpen` 事件內訂閱).
- **派送時機**:`pushQueue`、`modifyQueue` 寫入資料庫成功後,才對訂閱該主題之每條連線以 `pushTo` 送出佇列資料 `{ topic, id, input, output, state }`,用戶端由 `serverPush` 事件(`ctx.mode` 為 `'deliver'`)收到並依序交給 `queueChange`;收件者於派送開始時決定;寫入失敗則不派送,回傳 `{ err }`.`modifyQueue` 之 `topic` 與 `input` 取資料庫中該 `id` 之紀錄值(用戶端所給之 `input` 不寫入、不派送),`output` 與 `state` 為本次寫入值.
- **派送不丟棄**:傳輸層因容量上限暫拒時——某連線尚未完成之外送數達上限(`'server busy'`,`opt.maxInflightPerConn`,預設 64),或用戶端同時組裝中之大筆資料數達上限,或其位元組合計超過用戶端 `opt.maxPendingBytesPerConn`(`'too many pending'`,用戶端 `opt.maxPendingPerConn` 預設 16、`opt.maxPendingBytesPerConn` 預設 100 MiB)——該連線之佇列資料依序暫存並重送(間隔自 20 毫秒逐次加倍,至多 1 秒).暫存量無上限(消費端長期收不下時記憶體隨之增加);連線中斷後,暫存者各以一筆 `error` 回報後捨棄.`'server busy'` 另有一因:伺服端全部連線組裝中之位元組合計超過伺服端 `opt.maxPendingBytesTotal`(預設 400 MiB)時拒收用戶端上傳之呼叫,該呼叫直接 reject(未寫入),不屬上述重送範圍.
- **失敗隔離**:單一連線送出失敗(斷線、逾時、超過訊息上限等)不影響其他連線,也不改變回傳值(已寫入即回 `'success'`);失敗以伺服端之 `error` 事件回報 `{ msg: 'can not deliver queue', err }`,其中 `err` 只含錯誤類型與代碼之安全摘要,不含任務內容.
- **訂閱數**:每條連線可訂閱之主題數無上限(隨連線關閉釋放).

## 傳入值之檢查
用戶端傳入之值會成為資料庫之查詢、刪除與寫入條件,伺服端是檢查邊界;`WRunqwsClient` 只另擋伺服端看不到之改寫(見下).不合者以 `resolve` 回固定詞彙之 `{ err }`(不回顯傳入之值),不呼叫資料庫、不派送.

| 函數 | 須帶之值 | 不合時之 `err` |
|---|---|---|
| `modifyQueue`、`getQueueByID`、`delQueueByID` | `id` 為非空字串 | `invalid id: must be a non-empty string` |
| `getQueueByIDs`、`delQueueByIDs` | `ids` 為非空字串之陣列;空陣列合法(查詢回 `[]`、刪除回 `'success'`) | `invalid ids: must be an array of non-empty strings` |
| `getQueueByMatches`、`delQueueByMatches` | `find` 為一般物件且至少一鍵(多鍵為 AND);鍵只收 `topic`、`id`、`input`、`output`、`transData`、`timeStart`、`timeExp`、`timeTakeStart`、`timeTakeExp`、`state`;值只收字串、數字、布林、`null`(不收物件、陣列與 `$` 運算子) | 依違反處:`invalid find: must be a plain object`、`invalid find: must have at least one key`、`invalid find: keys must be queue fields`、`invalid find: values must be string, number, boolean or null` |

非空字串含純空白:純空白之 `topic`、`id`、`ids` 元素放行,只查無資料.

`modifyQueue` 另以資料庫紀錄核對:`id` 不存在回 `can not find id`(不會新增資料),`topic` 與紀錄不符回 `topic does not match id`;兩者皆不寫入、不派送.讀取紀錄與寫入之間紀錄被他方刪除者回 `can not find id`.

資料庫回報未寫入(逐筆失敗,或 `pushQueue` 因唯一索引衝突而未插入)者回固定詞彙之 `{ err }`,不派送:`pushQueue` 為 `can not push queue`、`modifyQueue` 為 `can not modify queue`,`delQueueByTopic`、`delQueueByID`、`delQueueByIDs`、`delQueueByMatches` 依序為 `can not delete queue by topic`、`can not delete queue by id`、`can not delete queue by ids`、`can not delete queue by matches`.`delQueueByIDs` 逐 `id` 各自刪除(無交易),回錯時其餘 `id` 可能已刪.資料庫以例外回報之失敗(如連線失敗)仍回其訊息之 `{ err }`.`mongoUrl` 帶 `w=0`(不確認寫入)者驅動不回報寫入結果,`pushQueue` 未插入、`modifyQueue` 之紀錄於讀取後被刪除等情形無從得知,照成功處理並派送;需上述保證者勿用 `w=0`.

傳輸層以 JSON 序列化傳入值,改寫後伺服端看不到原值,故 `WRunqwsClient` 之 `getQueueByMatches`、`delQueueByMatches` 於送出前拒收下列條件(同樣以 `resolve` 回 `{ err }`,不送出):

| `find` 之內容(傳輸層之改寫) | `err` |
|---|---|
| 某鍵之值為 `undefined`、函數、Symbol(該鍵消失),或 `NaN`、`±Infinity`、Invalid Date(轉為 `null`);值或 `find` 自身之 `toJSON` 致同樣結果者亦同 | `invalid find: values must be string, finite number, boolean or null` |
| Symbol 鍵(消失) | `invalid find: keys must be queue fields` |
| 非一般物件,如類別實例、`Object.create(物件)`(原型上之屬性消失)、帶 `toJSON` 之函數;僅含自身屬性之類別實例雖可原樣送達,亦一併拒收,請取出欄位組成一般物件 | `invalid find: must be a plain object` |

限制:直接以 `w-conver-ws` 用戶端呼叫 `execute` 者不受此檢查保護,例如 `{ topic: 't1', id: undefined }` 到伺服端即為 `{ topic: 't1' }`,刪除時會刪掉整個主題;請於呼叫前確認各鍵皆有值.

組 `find` 時另須注意下列兩點(伺服端分辨不出,由呼叫端把關;刪除尤須留意):
- 值為 `null` 者同時命中「欄位為 `null`」與「缺欄位」之資料.
- 欄位內容為陣列者,等值條件命中「陣列含該值」之資料(如 `{ input: 'a' }` 亦命中 `input` 為 `['a', 'b']` 者).

權限(哪個連線可操作哪個主題或哪筆資料)不在本套件範圍,由使用端之 `verifyConn` 與部署控管.

## 身分驗證與對外服務
- 伺服端預設只綁定 `127.0.0.1`(只接受本機連線);需其他主機連入者明給 `opt.host`(如 `'0.0.0.0'`).
- 未給 `opt.verifyConn` 時全部放行.給了則於連線握手與每則請求以 `({ apiType, authorization, query, headers, address })` 呼叫,回傳(或 resolve)嚴格等於 `true` 才放行.
- 用戶端以 `opt.getToken` 給權杖(送出 `authorization: 'Bearer <token>'`,前綴可由 `opt.tokenType` 改);握手被拒(`'permission denied'`)後用戶端永久關閉,換權杖後須另建用戶端.
- 傳輸層之其他選項(`heartbeatMs`、`chunkBytes`、`maxMessageBytes`、`maxInflightPerConn` 等)照 [`w-conver-ws`](https://github.com/yuda-lyu/w-conver-ws) 之說明,伺服端與用戶端建構時直接給.

## 呼叫之失敗與上限
- 用戶端各佇列函數:傳輸層失敗時 reject 固定詞彙字串(`'disconnected'`、`'disconnected by server'`、`'closed'`、`'timeout'`、`'permission denied'`、`'message too large'`、`'too many pending'` 等),請處理;伺服端之處理結果(含 `{ err }`)仍以 resolve 回傳.
- 用戶端各佇列函數同時送出至多 16 筆,超出者依呼叫順序等候,不會因呼叫數多而遭拒;等候中者之逾時(`opt.timeout`)自實際送出起算.伺服端若調低 `maxInflightPerConn`,須不小於 32,否則併發呼叫可能得 `'too many pending'`.同一連線同時傳送中之大筆輸入合計超過伺服端 `maxPendingBytesPerConn`(預設 100 MiB)者,超出之呼叫亦 reject `'too many pending'`(未寫入);需併發傳送大筆者,伺服端調高該值.
- 自行掛 `execute` 監聽提供之函數,須以 `pm.resolve` 或 `pm.reject` 落定.未落定之請求(含無人處理之函數名)占用該連線一個請求名額直到連線關閉,呼叫端逾時(`opt.timeout`,預設 300000 毫秒)後 reject `'timeout'`.
- 伺服端 `error` 事件之值有兩種:傳輸層者為固定詞彙字串;本套件之派送失敗為物件 `{ msg: 'can not deliver queue', err }`.
- 到達次序:單筆超過約 2 MiB 之資料分片傳送時,其後之小筆可能先到(上行與派送皆然);經暫拒而重送之大筆亦可能晚於其後已送出者.次序有意義者請依前一筆之回覆或內容自行判定.

## Breaking changes

### 本版:收窄傳入之查詢、刪除、修改條件;寫入未成功時回錯
伺服端與用戶端之行為改變,程式介面不變.原先不合者會原樣交資料庫而可能擴大命中(例如 `id` 傳 `{ $ne: null }` 刪除全部)或靜默無作為,現回固定詞彙之 `{ err }`(見〈傳入值之檢查〉).

| 原行為 | 本版 |
|---|---|
| `find` 可含 `$or`、`$and`、`$in`、`$ne`、`$gt` 等查詢運算子 | 拒收;只收佇列欄位之原始值(多鍵為 AND),需「或」者分次呼叫 |
| `delQueueByMatches({})` 刪除全部、`getQueueByMatches({})` 取得全部 | 拒收 `invalid find: must have at least one key`;逐主題以 `delQueueByTopic`、`getQueueByTopic` 處理,或給條件欄位 |
| `find` 含佇列欄位以外之鍵(查無資料) | 拒收 `invalid find: keys must be queue fields` |
| `id`、`ids` 之數字、空字串、`null`、缺值 | 拒收 `invalid id: …`、`invalid ids: …`(原缺值之 `can not find id` 改為此詞彙;`ids` 原缺值視為空陣列) |
| `ids` 給單一字串(逐字元處理)、物件(取其值) | 拒收,須為陣列 |
| `getQueueByTopic` 之 `topic` 不檢查 | 須為非空字串 |
| `modifyQueue` 對不存在之 `id` 回 `'success'` 並新增無主題之資料 | 回 `can not find id`,不新增 |
| `modifyQueue` 派送至呼叫端所給之 `topic`、載荷之 `input` 取呼叫端所給 | `topic` 須與紀錄相符,否則回 `topic does not match id`;載荷之 `input` 取紀錄值 |
| 資料庫回報未寫入時仍回 `'success'` 並派送 | 回 `can not push queue`、`can not modify queue` 等,不派送 |
| `WRunqwsClient` 之 `find` 含 `undefined`、`NaN` 等值,改寫後照送(條件放寬);`find` 為類別實例等非一般物件者照送 | 用戶端回 `invalid find: …`,不送出 |

#### Upgrade Notes
於使用端專案根目錄以 bash 執行下列稽核指令,命中處依上表改寫.

```
git grep -nE "(get|del)QueueByMatches"
git grep -nE "\.(pushQueue|modifyQueue|getQueueByID|delQueueByID|getQueueByIDs|delQueueByIDs|getQueueByTopic|delQueueByTopic)\("
git grep -nE "find *: *\{ *\}|QueueByMatches\( *\{ *\}"
```

### 1.0.118:改接 `w-conver-ws` 新版傳輸(協定2)
伺服端與用戶端須同時升級:新舊版之線上格式不互通.

| 原寫法 | 本版 |
|---|---|
| `opt.authenticate`(實際未被呼叫) | `opt.verifyConn`(嚴格回傳 `true` 才放行) |
| 伺服端綁定全部介面 | `opt.host` 預設 `'127.0.0.1'`;對外服務須明給 |
| `opt.port: 0`(視為未給,取 8080) | `0` 為系統配發(實際之埠見 `funLog` 之 `'listening'`) |
| `opt.strSplitLength`、`opt.maxPending`、`opt.maxPayload` | 給了即建構時拋錯(改用 `chunkBytes`、`maxPendingPerConn`) |
| `opt.maxMessageBytes` 以字串長度計 | 以位元組計,須不小於 `chunkBytes`(預設 512 KiB),否則視為未給而取預設 100 MiB |
| `opt.funLog` 收 `(msg, { fn, reason, key })` | 收 `(label, safe, detail)` |
| 伺服端事件 `open` | `await wo.ready`(`true` 為已監聽) |
| 伺服端事件 `clientChange(clients)` | `connChange(clientIds)` |
| `execute(func, input, callback)`,`callback(r)` | `execute(func, input, pm, ctx)`,`pm.resolve(r)` |
| 伺服端事件 `broadcast`、`deliver` | `clientPush(data, ctx)`,以 `ctx.mode` 區分 |
| 伺服端方法 `broadcast(data)` | `pushAll(data)`;指定連線用 `pushTo(clientId, data)` |
| (伺服端無停止方法) | `stop()` |
| 用戶端 `opt.token` | 給了即建構時拋錯;改用 `opt.getToken` |
| 用戶端實際連線之網址為 `opt.url` 後附 `/?token=*` | `opt.url` 原樣使用,權杖改於握手訊框送出;反向代理依路徑或查詢分派者請確認 |
| 用戶端事件 `open`、`openOnce`、`close`、`reconn` | `connOpen`、`once('connOpen')`、`connClose(reason)`、`connReconnect` |
| 用戶端事件 `broadcast`、`deliver` | `serverPush(data, ctx)`,以 `ctx.mode` 區分 |
| 用戶端方法 `broadcast(data)`、`deliver(data)` | `push(data, null, { mode: 'broadcast' })`、`push(data)` |
| 佇列函數於斷線時不落定 | reject 固定詞彙字串,須處理 |
| `error` 事件為 `{ msg, err }` | 傳輸層者為固定詞彙字串 |

#### Upgrade Notes
於使用端專案根目錄以 bash 執行下列稽核指令,命中處依上表改寫.

```
# 已移除或改名之選項
git grep -nE "authenticate|strSplitLength|maxPayload|maxPending *:"
git grep -nE "(^|[^A-Za-z0-9_])token *[:,}]"
# 已移除或改名之事件與方法
git grep -nE "\.(on|once)\( *['\"](open|openOnce|close|reconn|clientChange|broadcast|deliver)['\"]"
git grep -nE "\.(broadcast|deliver)\("
# 以下逐處檢視: execute之callback改pm; error之值型別; 建構伺服器處之host與port; 佇列函數補catch
git grep -nE "\.on\( *['\"](execute|error)['\"]"
git grep -nE "new +WRunqwsServer\("
git grep -nE "\.(pushQueue|modifyQueue|subTopic|unsubTopic|getQueueBy[A-Za-z]+|delQueueBy[A-Za-z]+)\("
```

### 先前版本
- `topic` 不是非空字串時,上列五個方法由原先之「不檢查、照常處理」改為回傳 `{ err: 'invalid topic: must be a non-empty string' }`(空字串、數字、物件、`null`、`undefined` 等皆然;不寫入、不登記).
- 主題名稱與伺服端事件同名(如 `error`、`execute`)時,原先會與伺服端自身之監聽共用事件而互相影響(取消訂閱會移除伺服端之監聽、推送之任務內容會轉送至 `error` 監聽);現已改為一般主題,不再影響伺服端事件.
- 取消訂閱:原先各連線共用同一個派送函式之指標,取消訂閱時可能移除他連線之登記、保留自己之登記;現只移除自己之登記.
- 連線關閉:原先該連線之登記殘留於伺服端(反覆連線、訂閱、關閉會逐次累積);現隨連線關閉移除.
- 派送由寫入之 `.then/.catch` 內移至寫入成功之後:單一連線傳送失敗不再使整次 `pushQueue`／`modifyQueue` 回傳 `{ err }`(資料已寫入),改以 `error` 事件回報.

## Documentation
To view documentation or get support, visit [docs](https://yuda-lyu.github.io/w-runq-ws/WRunqwsServer.html).
