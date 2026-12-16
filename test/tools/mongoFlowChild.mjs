//真實資料庫之端對端流程(子行程): 真WRunqwsServer(連真MongoDB)、真WRunqwsClient(含其自動重連, 故於子行程內執行, 結束時整個行程結束)
//輸入: 環境變數RQ_MONGO_URL(連線字串)、RQ_FLOW_ID(資料表後綴); 可選RQ_SERVER_SRC(被測伺服端檔案)
//輸出: 以一行JSON印出觀察到之事件, 由api-mongo-flow.test.mjs斷言; 逾時印{ timeout: true }並以離開碼2結束
import { importServerReal } from './fakeDbHook.mjs'
import { startServer } from './serverHarness.mjs'
import { waitUntil, delay } from './rawClient.mjs'
import { probeReady } from './mongoContainer.mjs'
import WRunqwsClient from '../../src/WRunqwsClient.mjs'


let trace = {}

//任一步驟拋錯(含逾時之waitUntil、未處理之rejection)時, 仍以一行JSON印出訊息、堆疊首段與已記錄之trace, 供測試於失敗時診斷是哪一步
let fail = (err) => {
    let stack = String(err && err.stack).split('\n').slice(0, 8).join(' | ')
    console.log(JSON.stringify({ ok: false, error: String(err && err.message), stack, trace }))
    process.exit(1)
}
process.on('uncaughtException', fail)
process.on('unhandledRejection', fail)

setTimeout(() => {
    console.log(JSON.stringify({ timeout: true, trace }))
    process.exit(2)
}, 120000).unref()


//warm, 先確認本行程自己連得上資料庫(測試行程之探測成功不保證子行程之首次連線已可用, 資源吃緊時首次寫入曾失敗); 重試至可ping為止
let warmOk = false
for (let i = 0; i < 60 && !warmOk; i++) {
    warmOk = await probeReady(Number(new URL(process.env.RQ_MONGO_URL).port))
    if (!warmOk) {
        await delay(1000)
    }
}
if (!warmOk) {
    throw new Error('mongodb not reachable from child')
}
trace.warm = true

let WRunqwsServer = await importServerReal()
let h = await startServer(WRunqwsServer, {
    mongoUrl: process.env.RQ_MONGO_URL,
    mongoDb: 'wrunqws_test',
    mongoCl: `queues_${process.env.RQ_FLOW_ID || 'x'}`,
})


//mkClient, 真WRunqwsClient, 記錄queueChange
let mkClient = async () => {
    let c = new WRunqwsClient({ url: `ws://127.0.0.1:${h.port}` })
    let ev = []
    let opened = false
    c.on('connOpen', () => {
        opened = true
    })
    c.on('queueChange', (topic, id, input, output, state, cb) => {
        ev.push({ topic, id, input, output, state })
        cb()
    })
    await waitUntil(() => opened, 30000, 'client open timeout')
    return { c, ev }
}

let sub1 = await mkClient()
let sub2 = await mkClient()
let pusher = await mkClient()

let tp = 'job-topic'
let fl = 'flush-topic'

//訂閱
trace.sub = [
    await sub1.c.subTopic(tp),
    await sub2.c.subTopic(tp),
    await sub1.c.subTopic(fl),
]

//推第1筆: 兩個訂閱者皆收到
trace.push1 = await pusher.c.pushQueue(tp, 'job-1')
await waitUntil(() => sub1.ev.length >= 1 && sub2.ev.length >= 1, 30000, 'first deliver timeout')

//sub1退訂後推第2筆: 只有sub2收到(以sub1之哨兵主題為界)
trace.unsub1 = await sub1.c.unsubTopic(tp)
trace.push2 = await pusher.c.pushQueue(tp, 'job-2')
await waitUntil(() => sub2.ev.length >= 2, 30000, 'second deliver timeout')
trace.pushFlush = await pusher.c.pushQueue(fl, 'flush')
await waitUntil(() => sub1.ev.some((e) => e.topic === fl), 30000, 'flush timeout')

//sub2改第2筆之狀態: 寫入並派送
let id2 = sub2.ev[1].id
trace.modify = await sub2.c.modifyQueue(tp, id2, 'job-2', 'done', 'finish')
await waitUntil(() => sub2.ev.length >= 3, 30000, 'modify deliver timeout')

//資料庫內容
let row = await pusher.c.getQueueByID(id2)
trace.rowAfterModify = Array.isArray(row) ? row.map((r) => ({ topic: r.topic, input: r.input, output: r.output, state: r.state })) : row
let rows = await pusher.c.getQueueByTopic(tp)
trace.rowCountByTopic = Array.isArray(rows) ? rows.length : rows

//無效topic
trace.invalid = [
    await pusher.c.pushQueue(123, 'x'),
    await pusher.c.pushQueue('', 'x'),
    await sub1.c.subTopic({ $ne: 'x' }),
    await pusher.c.delQueueByTopic([]),
]
let rows2 = await pusher.c.getQueueByTopic(tp)
trace.rowCountAfterInvalid = Array.isArray(rows2) ? rows2.length : rows2

trace.sub1Events = sub1.ev
trace.sub2Events = sub2.ev
trace.serverErrors = h.errors.map((e) => ({ msg: typeof e === 'string' ? e : e && e.msg }))

//清除本流程之資料
trace.delByTopic = await pusher.c.delQueueByTopic(tp)

console.log(JSON.stringify({ ok: true, trace }))
process.exit(0)
