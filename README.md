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
| WRunqwsClient | [opt], [opt.url], [opt.getToken], [opt.takeNumLimit], [opt.debug] | 建立WebSocket使用者(Node.js與Browser)端物件 |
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
- **登記單位**:伺服端以套件自有之登記表記錄訂閱,單位為「連線(`clientId`)× 主題」,不借用傳輸物件之事件命名空間;主題可為任意合於下列條件之字串(含 `error`、`execute`、`connChange`、`clientPush`、`__proto__`、`constructor` 等),皆只是一般主題,不會觸發或移除伺服端之事件監聽.
- **主題條件**:`subTopic`、`unsubTopic`、`pushQueue`、`modifyQueue`、`getQueueByTopic`、`delQueueByTopic` 之 `topic` 須為不含 NUL 與孤立代理碼元之非空字串,否則回傳 `{ err }`(詞彙見〈傳入值之檢查〉),不查詢、不寫入、不登記,訊息不回顯傳入之值.
- **`subTopic`**:同一連線對同一主題重複訂閱為冪等(只登記一次,派送時只收到一份).
- **`unsubTopic`**:只移除該連線自己之登記,不影響同主題之其他連線;取消未訂閱之主題視為成功(`'success'`).
- **連線關閉**:該連線之全部登記隨即移除(伺服端之 `connChange` 事件);用戶端重連後為新連線,須再次 `subTopic`(用戶端不會自動重訂,請於 `connOpen` 事件內訂閱).
- **派送時機**:`pushQueue`、`modifyQueue` 寫入資料庫成功後,才對訂閱該主題之每條連線以 `pushTo` 送出佇列資料 `{ topic, id, input, output, state }`,用戶端由 `serverPush` 事件(`ctx.mode` 為 `'deliver'`)收到並依序交給 `queueChange`;收件者於派送開始時決定;寫入失敗則不派送,回傳 `{ err }`.`modifyQueue` 之 `topic` 與 `input` 取資料庫中該 `id` 之紀錄值(用戶端所給之 `input` 不寫入、不派送),`output` 與 `state` 為本次寫入值.
- **派送不丟棄**:傳輸層因容量上限暫拒時——某連線尚未完成之外送數達上限(`'server busy'`,`opt.maxInflightPerConn`,預設 64),或用戶端同時組裝中之大筆資料數達上限,或其位元組合計超過用戶端 `opt.maxPendingBytesPerConn`(`'too many pending'`,用戶端 `opt.maxPendingPerConn` 預設 16、`opt.maxPendingBytesPerConn` 預設 100 MiB)——該連線之佇列資料依序暫存並重送(間隔自 20 毫秒逐次加倍,至多 1 秒).暫存量無上限(消費端長期收不下時記憶體隨之增加);連線中斷後,暫存者各以一筆 `error` 回報後捨棄.`'server busy'` 另有一因:伺服端全部連線組裝中之位元組合計超過伺服端 `opt.maxPendingBytesTotal`(預設 400 MiB)時拒收用戶端上傳之呼叫,該呼叫直接 reject(未寫入),不屬上述重送範圍.
- **失敗隔離**:單一連線送出失敗(斷線、逾時、超過訊息上限等)不影響其他連線,也不改變回傳值(已寫入即回 `'success'`);失敗以伺服端之 `error` 事件回報 `{ msg: 'can not deliver queue', err }`,其中 `err` 只含錯誤類型與代碼之安全摘要,不含任務內容.
- **訂閱數**:每條連線可訂閱之主題數無上限(隨連線關閉釋放).
- **停止**:呼叫伺服端 `stop()` 當下即清空全部訂閱登記與暫存待重送之派送(暫存者各以一筆 `error` 回報後捨棄),其後不再派送、重送與登記訂閱.用戶端尚未得到回覆之呼叫 reject `'disconnected by server'`,而停止前已收到之寫入仍會執行(只寫入而不派送),故重送前請先查詢該資料是否已寫入.

## 取件(`queueChange`)
- **名額**:`takeNumLimit` 大於 0 時,同時處理中之筆數至多為該值;每筆處理完須呼叫 `cb` 才交下一筆,只回傳 Promise 而不呼叫 `cb` 者不釋放名額.`cb` 對每筆只生效一次,重複呼叫無作用.
- **監聽者失敗**:`queueChange` 監聽者同步拋錯,或其回傳之 Promise 被拒絕時,視同該筆處理完(釋放名額,交下一筆),並以用戶端 `error` 事件回報 `{ msg: 'queueChange listener threw', err }`,`err` 為監聽者所拋之值.該筆不會重新交付,任務之 `state` 也不改變,須重做者請於監聽者內自行處理.未掛 `error` 監聽者時改為輸出:給了 `opt.funLog` 者以 `(標示, 安全摘要, 遮罩後之錯誤內容)` 呼叫該函數;未給者輸出至 `console.error`,預設只有安全摘要,`opt.logDetail` 為 `true` 時改為遮罩後之錯誤內容.
- **多個監聽者**:共用同一個 `cb`,任一者呼叫即釋放名額;先掛者同步拋錯時,其後之監聽者不會收到該筆.
- **沒有監聽者**:收到之派送不保留,請先掛 `queueChange` 再 `subTopic`.
- **與 `serverPush` 之先後**:同一筆派送,有名額時 `queueChange` 先於使用端所掛之 `serverPush` 監聽者,因名額已滿而等候者則晚於它.`queueChange` 之內容於收到當下取快照,在 `serverPush` 內改動 `data` 不影響 `queueChange`.

## 傳入值之檢查
用戶端傳入之值會成為資料庫之查詢、刪除與寫入條件,伺服端是檢查邊界;`WRunqwsClient` 於送出前另擋 NUL 與孤立代理碼元、不可序列化之 `output`,以及伺服端看不到之改寫(見下).不合者以 `resolve` 回固定詞彙之 `{ err }`(不回顯傳入之值),不呼叫資料庫、不派送.

| 函數 | 須帶之值 | 不合時之 `err` |
|---|---|---|
| `pushQueue`、`modifyQueue`、`subTopic`、`unsubTopic`、`getQueueByTopic`、`delQueueByTopic` | `topic` 為非空字串 | `invalid topic: must be a non-empty string` |
| `modifyQueue` | `state` 為非空字串 | `invalid state: must be a non-empty string` |
| `modifyQueue`、`getQueueByID`、`delQueueByID` | `id` 為非空字串 | `invalid id: must be a non-empty string` |
| `getQueueByIDs`、`delQueueByIDs` | `ids` 為非空字串之陣列;空陣列合法(查詢回 `[]`、刪除回 `'success'`) | `invalid ids: must be an array of non-empty strings` |
| `getQueueByMatches`、`delQueueByMatches` | `find` 為一般物件且至少一鍵(多鍵為 AND);鍵只收 `topic`、`id`、`input`、`output`、`transData`、`timeStart`、`timeExp`、`timeTakeStart`、`timeTakeExp`、`state`;值只收字串、數字、布林、`null`(不收物件、陣列與 `$` 運算子) | 依違反處:`invalid find: must be a plain object`、`invalid find: must have at least one key`、`invalid find: keys must be queue fields`、`invalid find: values must be string, number, boolean or null` |

非空字串含純空白:純空白之 `topic`、`id`、`state`、`ids` 元素視為有效值,照常寫入與查詢.

上列字串(含 `ids` 之元素與 `find` 之字串值)另不得含 NUL(`\u0000`)與孤立代理碼元(UTF-16 代理對只剩一半者),否則回 `invalid topic: must not contain NUL or lone surrogates`(`id`、`state`、`ids` 同式)或 `invalid find: values must not contain NUL or lone surrogates`:資料庫層之查詢條件不收此類字串,若容許寫入,其後即無從以該值查詢或刪除.

寫入之內容(`input`、`output`、`option`):
- `output` 可為任意可序列化之值,未給者寫入 `null`.`output` 本身送達後會消失(函數、Symbol、`toJSON` 回傳此類者)或不可序列化(含 BigInt、循環參照、讀取即拋錯等)者,`WRunqwsClient` 回 `{ err: 'invalid output: must be serializable' }`,不送出.
- `pushQueue` 之 `input` 可為任意可序列化之值,未給者寫入 `null`.`input` 本身送達後會消失(函數、Symbol、`toJSON` 回傳此類者)者,與下列不可序列化者同樣 reject.
- `input`、`option`、`find` 不可序列化者(BigInt、循環參照、讀取即拋錯等),`WRunqwsClient` 之呼叫 reject `'invalid input: must be serializable'`,不送出.
- 其餘依 JSON 序列化改寫而不報錯:內層之函數、Symbol、`undefined` 之鍵消失,`NaN`、`±Infinity` 成為 `null`.`modifyQueue` 之 `input` 不寫入,本身為函數、Symbol 者不檢查.
- 內容中之字串值可含 NUL,照存並可原樣讀回(惟不能作為 `find` 之條件值).字串值或鍵名含孤立代理碼元,或鍵名含 NUL 者,資料庫無法原樣存放:`pushQueue` 回 `can not push queue`、`modifyQueue` 回 `can not modify queue`,不寫入.

`modifyQueue` 另以資料庫紀錄核對:`id` 不存在回 `can not find id`(不會新增資料),`topic` 與紀錄不符回 `topic does not match id`;兩者皆不寫入、不派送.讀取紀錄與寫入之間紀錄被他方刪除者回 `can not find id`.

資料庫回報未寫入(逐筆失敗,或 `pushQueue` 因唯一索引衝突而未插入)者回固定詞彙之 `{ err }`,不派送:`pushQueue` 為 `can not push queue`、`modifyQueue` 為 `can not modify queue`,`delQueueByTopic`、`delQueueByID`、`delQueueByIDs`、`delQueueByMatches` 依序為 `can not delete queue by topic`、`can not delete queue by id`、`can not delete queue by ids`、`can not delete queue by matches`.資料庫以例外回報之失敗(如連線失敗)回同一詞彙,查詢函數 `getQueueByTopic`、`getQueueByID`、`getQueueByIDs`、`getQueueByMatches` 依序為 `can not get queue by topic`、`can not get queue by id`、`can not get queue by ids`、`can not get queue by matches`.兩者之原因皆只由伺服端之 `error` 事件交給操作者(見〈呼叫之失敗與上限〉).

`getQueueByIDs`、`delQueueByIDs` 以每 500 個 `id` 為一批,依序查詢、刪除.`getQueueByIDs` 之回傳依 `ids` 逐一對應(每個 `id` 各一個陣列,查無者為空陣列,重複之 `id` 各得相同結果),任一批失敗即回錯.`delQueueByIDs` 無交易,任一批失敗即停止並回錯:先前各批已刪,失敗之該批可能已刪一部分,其後各批未執行.

`mongoUrl` 帶 `w=0`(不確認寫入)者驅動不回報寫入結果,`pushQueue` 未插入、`modifyQueue` 之紀錄於讀取後被刪除等情形無從得知,照成功處理並派送;需上述保證者勿用 `w=0`.

傳輸層以 JSON 序列化傳入值,改寫後伺服端看不到原值,故 `WRunqwsClient` 之 `getQueueByMatches`、`delQueueByMatches` 於送出前拒收下列條件(同樣以 `resolve` 回 `{ err }`,不送出):

| `find` 之內容(傳輸層之改寫) | `err` |
|---|---|
| 某鍵之值為 `undefined`、函數、Symbol(該鍵消失),或 `NaN`、`±Infinity`、Invalid Date(轉為 `null`);值或 `find` 自身之 `toJSON` 致同樣結果者亦同 | `invalid find: values must be string, finite number, boolean or null` |
| Symbol 鍵(消失) | `invalid find: keys must be queue fields` |
| 非物件(字串、數字、`null`、未給等)與陣列;非一般物件,如類別實例、`Object.create(物件)`(原型上之屬性消失)、帶 `toJSON` 之函數;僅含自身屬性之類別實例雖可原樣送達,亦一併拒收,請取出欄位組成一般物件 | `invalid find: must be a plain object` |

限制:直接以 `w-conver-ws` 用戶端呼叫 `execute` 者不受此檢查保護,例如 `{ topic: 't1', id: undefined }` 到伺服端即為 `{ topic: 't1' }`,刪除時會刪掉整個主題;請於呼叫前確認各鍵皆有值.

組 `find` 時另須注意下列兩點(伺服端分辨不出,由呼叫端把關;刪除尤須留意):
- 值為 `null` 者同時命中「欄位為 `null`」與「缺欄位」之資料.
- 欄位內容為陣列者,等值條件命中「陣列含該值」之資料(如 `{ input: 'a' }` 亦命中 `input` 為 `['a', 'b']` 者).

權限(哪個連線可操作哪個主題或哪筆資料)不在本套件範圍,由使用端之 `verifyConn` 與部署控管.

## 建構選項之檢查
- `opt` 未給或為 `undefined`、`null` 者全部取預設;其餘非一般物件(字串、數字、陣列、類別實例等)於建構時拋出 `invalid opt: must be a readable object`.
- 決定連到哪裡、寫到哪裡、聽在哪裡之選項,未給(含 `undefined`、`null`)取預設,給了而無效即於建構時同步拋錯(訊息不含給定之值),不改用預設之目標:

| 選項 | 有效值 | 無效時拋出之訊息 |
|---|---|---|
| 伺服端 `mongoUrl` | 以 `mongodb://` 或 `mongodb+srv://`(小寫)起首之字串 | `invalid opt.mongoUrl: must be a mongodb: or mongodb+srv: connection string` |
| 伺服端 `mongoDb`、`mongoCl` | 非空字串,不含 NUL 與孤立代理碼元 | `invalid opt.mongoDb: must be a non-empty string without NUL or lone surrogates`(`mongoCl` 同式) |
| 伺服端 `port` | 0～65535 之整數或其數字字串 | `invalid opt.port: must be an integer from 0 to 65535` |
| 伺服端 `host` | 非空白字串 | `invalid opt.host: must be a non-blank string` |
| 用戶端 `url` | `ws:`、`wss:` 之絕對網址,不含片段(`#`) | `invalid opt.url: must be a ws: or wss: URL string without a fragment` |

- 用戶端 `takeNumLimit` 為不小於 0 之整數(數字字串以其數值計),無效者取預設 0(不限).

## 身分驗證與對外服務
- 伺服端預設只綁定 `127.0.0.1`(只接受本機連線);需其他主機連入者明給 `opt.host`(如 `'0.0.0.0'`).
- 未給 `opt.verifyConn` 時全部放行.給了則於連線握手與每則請求以 `({ apiType, authorization, query, headers, address })` 呼叫,回傳(或 resolve)嚴格等於 `true` 才放行.
- 用戶端以 `opt.getToken` 給權杖(送出 `authorization: 'Bearer <token>'`,前綴可由 `opt.tokenType` 改);握手被拒(`'permission denied'`)後用戶端永久關閉,換權杖後須另建用戶端.
- 伺服端同時連線數上限為 `opt.maxConns`(1～1000000,預設 10000):達上限時新連線被拒,已連上者不受影響,用戶端會自動重試,有名額後連上.
- 傳輸層之其他選項(`heartbeatMs`、`chunkBytes`、`maxMessageBytes`、`maxInflightPerConn` 等)照 [`w-conver-ws`](https://github.com/yuda-lyu/w-conver-ws) 之說明,伺服端與用戶端建構時直接給.

## 呼叫之失敗與上限
- 用戶端各佇列函數:傳輸層失敗時 reject 固定詞彙字串(`'disconnected'`、`'disconnected by server'`、`'closed'`、`'timeout'`、`'permission denied'`、`'message too large'`、`'too many pending'` 等),傳入值不可序列化者 reject `'invalid input: must be serializable'`,請處理;伺服端之處理結果(含 `{ err }`)仍以 resolve 回傳.
- 用戶端各佇列函數同時送出至多 16 筆,超出者依呼叫順序等候,不會因呼叫數多而遭拒;等候中者之逾時(`opt.timeout`)自實際送出起算.伺服端若調低 `maxInflightPerConn`,須不小於 32,否則併發呼叫可能得 `'too many pending'`.同一連線同時傳送中之大筆輸入合計超過伺服端 `maxPendingBytesPerConn`(預設 100 MiB)者,超出之呼叫亦 reject `'too many pending'`(未寫入);需併發傳送大筆者,伺服端調高該值.
- 自行掛 `execute` 監聽提供之函數,須以 `pm.resolve` 或 `pm.reject` 落定.未落定之請求(含無人處理之函數名)占用該連線一個請求名額直到連線關閉,呼叫端逾時(`opt.timeout`,預設 300000 毫秒)後 reject `'timeout'`.
- 伺服端 `error` 事件之值有三種:
  - 傳輸層者為固定詞彙字串.
  - 派送失敗為物件 `{ msg: 'can not deliver queue', err }`,`err` 為安全摘要.
  - 資料庫失敗為物件 `{ msg, err }`:`msg` 為回給用戶端之同一詞彙(如 `'can not push queue'`);`err` 於資料庫以例外回報者為原錯誤,於寫入結果表示未寫入者為該結果所附之原因(字串),未附者為 `'not written'`.其中 `mongoUrl` 之帳密已遮除;錯誤訊息可能含資料值(如唯一索引衝突之鍵值),寫入紀錄時請留意.
- 用戶端 `error` 事件之值有兩種:傳輸層者為固定詞彙字串;`queueChange` 監聽者失敗為物件 `{ msg: 'queueChange listener threw', err }`(見〈取件〉).
- 到達次序:單筆超過約 2 MiB 之資料分片傳送時,其後之小筆可能先到(上行與派送皆然);經暫拒而重送之大筆亦可能晚於其後已送出者.次序有意義者請依前一筆之回覆或內容自行判定.

## Breaking changes

### 晚於1.0.135之版本:用戶端連不上時發`error`事件,伺服端有同時連線數上限

| 原行為 | 現行 | 使用端之改法 |
|---|---|---|
| 用戶端連不上伺服端而仍在重試時,不發 `error` 事件 | 每一段連不上之期間發一次 `error('can not connect')`;用戶端仍會自行重試並恢復 | 收到 `error` 即當成已關閉(如另建用戶端、結束行程)者,排除此詞彙 |
| 伺服端不限同時連線數 | 上限 `opt.maxConns` 預設 10000;達上限時新連線被拒並發一次 `error('server busy')` | 須同時逾 10000 條連線者給 `maxConns`;`error` 監聽者若對任何值皆結束服務,排除 `'server busy'` |

### 晚於1.0.132之版本:傳入值與建構選項之檢查收緊,資料庫失敗回固定詞彙
線上格式不變.建議伺服端與用戶端一併升級:只升其一者,未升之一端維持原行為.資料含 `Buffer`、`DataView` 或 `Uint8Array` 以外之型別陣列者,兩端之 `w-conver-ws` 須同時升級(見該套件之〈Breaking changes〉[晚於1.0.131之版本]).

| 原行為 | 現行 | 使用端之改法 |
|---|---|---|
| `topic` 含 NUL 者可寫入、可訂閱,而查詢與刪除失敗;含孤立代理碼元者可訂閱,而寫入即失敗 | 拒收 `invalid topic: must not contain NUL or lone surrogates`;`id`、`ids`、`state` 與 `find` 之字串值同此 | 以外部字串組成主題或條件者先行清理,如 `s.toWellFormed().replaceAll('\0', '')`(清理後須仍為非空字串);已寫入之含 NUL 者以 `getQueueByMatches` 之其他欄位查得 `id` 後刪除 |
| `modifyQueue` 之 `state` 缺值、`null`、空字串、非字串者照寫 | 拒收 `invalid state: must be a non-empty string`,不寫入、不派送 | 每次都給非空字串;只改 `output` 者帶回原 `state` |
| 用戶端 `modifyQueue` 之 `output` 為函數、Symbol 者寫入 `null`;為 BigInt、循環參照者 reject `'invalid input: must be serializable'` | 皆 resolve 為 `{ err: 'invalid output: must be serializable' }`,不送出 | 要清空者給 `null` 或不給;以 `catch` 處理者改查回傳之 `err` |
| 用戶端 `pushQueue` 之 `input` 本身為函數、Symbol,或其 `toJSON` 回傳此類者,寫入 `null` | reject `'invalid input: must be serializable'`,不送出 | 要寫入空值者給 `null` 或不給 |
| 伺服端 `mongoUrl`、`mongoDb`、`mongoCl` 為空字串、`0` 等者改用預設之資料庫,`mongoUrl` 開頭不合者建構時不報錯,其他非字串者拋 `invalid opt.url`、`invalid opt.db`、`invalid opt.cl` 起首之錯誤 | 皆於建構時同步拋錯,訊息以本套件之選項名起首(見〈建構選項之檢查〉) | 設定可能為空字串者改給 `undefined`,如 `mongoUrl: process.env.MONGO_URL \|\| undefined`;或修正設定 |
| 伺服端 `port`、`host` 與用戶端 `url` 無效者改用預設 | 建構時同步拋錯(隨 `w-conver-ws` 之同一改動) | 同上 |
| `opt` 為類別實例、陣列等者,伺服端照讀,用戶端之傳輸選項(含 `url`)全部取預設或拋錯(依 `w-conver-ws` 之版本);為 `null`、字串、數字者拋執行環境之錯誤 | `null` 視為未給;其餘非一般物件拋 `invalid opt: must be a readable object` | 傳一般物件,逐鍵列出,如 `{ mongoUrl: conf.mongoUrl, verifyConn: (p) => conf.verifyConn(p) }`;勿以 `{ ...conf }` 代替:類別上之方法與存取器不會被展開,`verifyConn` 因而成為未給(全部放行) |
| 資料庫以例外回報之失敗,用戶端得其原訊息 | 得固定詞彙(如 `can not push queue`),原錯誤由伺服端 `error` 事件取得 | 依訊息內容分支者改依固定詞彙;須記錄原因者於伺服端掛 `error` 監聽 |
| 伺服端 `error` 事件之物件值只有派送失敗 | 另有資料庫失敗(`msg` 不同,`err` 為原錯誤,或未寫入之原因) | 以 `msg` 分辨 |
| `queueChange` 監聽者同步拋錯者不發 `error` 事件(只於主控台輸出摘要)且占住名額,非同步拒絕者成為未處理之拒絕 | 以用戶端 `error` 事件回報 `{ msg: 'queueChange listener threw', err }`,釋放名額而交下一筆 | 用戶端掛 `error` 監聽;以 `unhandledRejection` 攔截者改由此取得 |
| `cb` 重複呼叫會多釋放名額 | 每筆只生效一次 | 無 |
| 傳入值之取值器拋錯時,以原錯誤 reject | reject `'invalid input: must be serializable'`(`modifyQueue` 之 `output` 為 `{ err: 'invalid output: must be serializable' }`) | 無,除非比對原錯誤 |
| `delQueueByIDs` 對各 `id` 同時刪除,其一失敗時其餘仍會執行 | 分批依序刪除,任一批失敗即停止,其後各批未執行 | 回錯時以同一組 `ids` 重新呼叫(已刪者視為無命中,不影響結果) |
| 伺服端 `stop()` 後仍保留訂閱登記,停止前已收到之寫入於停止後完成時仍嘗試派送 | 停止當下即清空,只寫入而不派送 | 無 |

#### Upgrade Notes
於使用端專案根目錄以 bash 執行下列稽核指令,命中處依上表改寫.

```
git grep -nE "new +WRunqws(Server|Client)\("
git grep -nE "mongoUrl|mongoDb|mongoCl"
git grep -nE "\.(pushQueue|modifyQueue|subTopic|unsubTopic|(get|del)QueueBy[A-Za-z]+)\("
git grep -nE "queueChange|unhandledRejection"
git grep -nE "\.on\( *['\"]error['\"]"
```

### 1.0.120:收窄傳入之查詢、刪除、修改條件;寫入未成功時回錯
伺服端與用戶端之行為改變,程式介面不變.原先不合者會原樣交資料庫而可能擴大命中(例如 `id` 傳 `{ $ne: null }` 刪除全部)或靜默無作為,現回固定詞彙之 `{ err }`(見〈傳入值之檢查〉).

| 原行為 | 1.0.120起 |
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
