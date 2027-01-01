//真WRunqwsClient接新版傳輸: 身分權杖(getToken, 無token預設)、派送入列(serverPush之deliver)、廣播不入列、失敗以reject回報
//規格出處: sgud/rule/rulebook.md R7(用戶端只把deliver模式之推送入列)
import assert from 'assert'
import { importServer } from './tools/fakeDbHook.mjs'
import { getStore } from './tools/fakeWorm.mjs'
import { startServer } from './tools/serverHarness.mjs'
import { delay, waitUntil } from './tools/rawClient.mjs'
import WRunqwsClient from '../src/WRunqwsClient.mjs'


//mkClient, 建WRunqwsClient並記錄queueChange、serverPush與各連線事件, 握手通過時resolve
let mkClient = (port, opt = {}) => {
    let c = new WRunqwsClient({ url: `ws://127.0.0.1:${port}`, reconnection: false, ...opt })
    let rec = { c, ev: [], pushes: [], nOpen: 0, nClose: 0, errors: [], nReconnect: 0 }
    c.on('queueChange', (topic, id, input, output, state, cb) => {
        rec.ev.push({ topic, id, input, output, state })
        cb()
    })
    c.on('serverPush', (data, ctx) => {
        rec.pushes.push({ data, mode: ctx.mode })
    })
    c.on('error', (e) => {
        rec.errors.push(e)
    })
    c.on('connReconnect', () => {
        rec.nReconnect++
    })
    return new Promise((resolve, reject) => {
        c.on('connOpen', () => {
            rec.nOpen++
            resolve(rec)
        })
        c.on('connClose', (reason) => {
            rec.nClose++
            reject(new Error(`client closed: ${reason}`)) //已resolve者為空操作
        })
    })
}


describe('api-client', function() {

    let WRunqwsServer = null
    let h = null

    before(async function() {
        WRunqwsServer = await importServer()
        h = await startServer(WRunqwsServer, { mongoCl: 'client' })
    })

    after(async function() {
        await h.stop()
    })


    describe('身分權杖', function() {

        it('opt.token已移除: 給值者建構時拋錯', function() {
            assert.throws(() => new WRunqwsClient({ url: `ws://127.0.0.1:${h.port}`, token: '*' }), /invalid opt\.token: removed, use opt\.getToken/)
        })

        it('未給token與getToken即可連線與呼叫(不再代填token)', async function() {
            let A = await mkClient(h.port)
            try {
                assert.deepStrictEqual(await A.c.getQueueByID('none'), [])
            }
            finally {
                await A.c.close()
            }
        })

        it('getToken供verifyConn驗證: 正確者可呼叫, 錯誤者無法連線', async function() {
            let h2 = await startServer(WRunqwsServer, {
                mongoCl: 'client-auth',
                server: { verifyConn: ({ authorization }) => authorization === 'Bearer good' },
            })
            try {
                let A = await mkClient(h2.port, { getToken: () => 'good' })
                assert.strictEqual(await A.c.subTopic('tp-auth'), 'success')
                await A.c.close()

                await assert.rejects(mkClient(h2.port, { getToken: () => 'bad' }), /client closed/)
            }
            finally {
                await h2.stop()
            }
        })

    })


    describe('派送與廣播', function() {

        it('訂閱者之queueChange依序收到推佇列(ready)與改佇列(finish)', async function() {
            let A = await mkClient(h.port)
            let B = await mkClient(h.port)
            try {
                assert.strictEqual(await A.c.subTopic('tp-flow'), 'success')
                assert.strictEqual(await B.c.pushQueue('tp-flow', 'job'), 'success')
                await waitUntil(() => A.ev.length >= 1, 5000, 'queueChange timeout')
                let id = A.ev[0].id
                assert.ok(typeof id === 'string' && id !== '')
                assert.deepStrictEqual(A.ev[0], { topic: 'tp-flow', id, input: 'job', output: null, state: 'ready' })

                assert.strictEqual(await B.c.modifyQueue('tp-flow', id, 'job', 'done', 'finish'), 'success')
                await waitUntil(() => A.ev.length >= 2, 5000, 'queueChange(finish) timeout')
                assert.deepStrictEqual(A.ev[1], { topic: 'tp-flow', id, input: 'job', output: 'done', state: 'finish' })
                assert.deepStrictEqual(B.ev, [], '未訂閱者不得收到')
            }
            finally {
                await A.c.close()
                await B.c.close()
            }
        })

        it('takeNumLimit為1而派送積壓5000筆, 其後同步cb: 依到達順序逐筆交付完, 無錯誤', async function() {
            let h2 = await startServer(WRunqwsServer, { mongoCl: 'client-backlog' })
            let n = 5000
            let pushed = []
            let got = []
            let errors = []
            let hold = null
            let A = new WRunqwsClient({ url: `ws://127.0.0.1:${h2.port}`, reconnection: false, takeNumLimit: 1 })
            let B = null
            try {
                A.on('error', (e) => {
                    errors.push(e)
                })
                A.on('serverPush', (data) => {
                    pushed.push(data.input)
                })
                A.on('queueChange', (topic, id, input, output, state, cb) => {
                    got.push(input)
                    if (hold === null) {
                        hold = cb
                        return
                    }
                    cb()
                })
                await new Promise((resolve) => {
                    A.on('connOpen', resolve)
                })
                B = await mkClient(h2.port)
                assert.strictEqual(await A.subTopic('tp-backlog'), 'success')
                let rs = await Promise.all(Array.from({ length: n }, (v, i) => B.c.pushQueue('tp-backlog', i)))
                assert.deepStrictEqual(rs, Array(n).fill('success'))
                await waitUntil(() => pushed.length >= n, 30000, 'serverPush timeout')
                assert.strictEqual(got.length, 1, '控制組: 首筆處理中, 其餘積壓於用戶端')

                hold()

                assert.deepStrictEqual(got, pushed)
                assert.deepStrictEqual([...got].sort((a, b) => a - b), Array.from({ length: n }, (v, i) => i))
                assert.deepStrictEqual(errors, [])
            }
            finally {
                await A.close()
                if (B !== null) {
                    await B.c.close()
                }
                await h2.stop()
            }
        })

        it('廣播(pushAll)經serverPush收到但不入佇列(即使帶topic)', async function() {
            let A = await mkClient(h.port)
            try {
                await A.c.subTopic('tp-broadcast')
                await h.wcs.pushAll({ topic: 'tp-broadcast', id: 'b1', input: 'broadcast', output: null, state: 'ready' })
                await waitUntil(() => A.pushes.length >= 1, 5000, 'broadcast timeout')
                assert.strictEqual(A.pushes[0].mode, 'broadcast')

                //以其後之派送為界: 派送已入列即表示其前之廣播若會入列亦已入列
                await A.c.pushQueue('tp-broadcast', 'job')
                await waitUntil(() => A.ev.length >= 1, 5000, 'queueChange timeout')
                assert.deepStrictEqual(A.ev.map((e) => e.input), ['job'])
            }
            finally {
                await A.c.close()
            }
        })

        it('派送資料無topic者不入列', async function() {
            let A = await mkClient(h.port)
            try {
                await A.c.subTopic('tp-notopic')
                let id = h.ids()[h.ids().length - 1]
                await h.wcs.pushTo(id, { id: 'x', input: 'no-topic' })
                await h.wcs.pushTo(id, 'plain string')
                await A.c.pushQueue('tp-notopic', 'job')
                await waitUntil(() => A.ev.length >= 1, 5000, 'queueChange timeout')
                assert.strictEqual(A.pushes.filter((p) => p.mode === 'deliver').length, 3, '控制組: 三筆派送皆已到達')
                assert.deepStrictEqual(A.ev.map((e) => e.input), ['job'])
            }
            finally {
                await A.c.close()
            }
        })

        it('以用戶端事件名為topic只是一般主題: queueChange收到, 不觸發同名之連線事件', async function() {
            let A = await mkClient(h.port)
            try {
                let names = ['serverPush', 'connOpen', 'connClose', 'connReconnect', 'error', 'queueChange']
                for (let name of names) {
                    assert.strictEqual(await A.c.subTopic(name), 'success')
                    assert.strictEqual(await A.c.pushQueue(name, `in-${name}`), 'success')
                }
                await waitUntil(() => A.ev.length >= names.length, 5000, 'queueChange timeout')
                assert.deepStrictEqual(A.ev.map((e) => e.topic), names)
                assert.strictEqual(A.pushes.length, names.length)
                assert.strictEqual(A.nOpen, 1)
                assert.strictEqual(A.nClose, 0)
                assert.strictEqual(A.nReconnect, 0)
                assert.deepStrictEqual(A.errors, [])
            }
            finally {
                await A.c.close()
            }
        })

    })


    describe('併發呼叫', function() {
        //伺服器對每條連線之處理中請求預設上限64, 超過即拒收'too many pending'; 本套件之佇列函數不得因併發量而遭拒(舊版傳輸無此限)

        //rowsOf, 假資料庫內該資料表之各筆input
        let rowsOf = (mongoCl) => getStore('mongodb://fake', 'wrunqws_test', mongoCl).rows.map((r) => r.input)

        it('單一連線併發500筆pushQueue全數成功, 依呼叫順序寫入', async function() {
            let h2 = await startServer(WRunqwsServer, { mongoCl: 'client-burst' })
            let A = await mkClient(h2.port)
            try {
                let rs = await Promise.all(Array.from({ length: 500 }, (v, i) => A.c.pushQueue('tp', i)))
                assert.deepStrictEqual(rs, Array(500).fill('success'))
                assert.deepStrictEqual(rowsOf('client-burst'), Array.from({ length: 500 }, (v, i) => i))
            }
            finally {
                await A.c.close()
                await h2.stop()
            }
        })

        it('伺服器名額調為32仍全數成功(名額下限為用戶端同時送出數之2倍)', async function() {
            let h2 = await startServer(WRunqwsServer, { mongoCl: 'client-min-slots', server: { maxInflightPerConn: 32 } })
            let A = await mkClient(h2.port)
            try {
                let rs = await Promise.all(Array.from({ length: 2000 }, (v, i) => A.c.pushQueue('tp', i)))
                assert.deepStrictEqual(rs, Array(2000).fill('success'))
            }
            finally {
                await A.c.close()
                await h2.stop()
            }
        })

        it('同時送出至多16筆, 其餘於前者回覆後送出', async function() {
            let h2 = await startServer(WRunqwsServer, { mongoCl: 'client-hold' })
            let st = getStore('mongodb://fake', 'wrunqws_test', 'client-hold')
            let release = null
            st.hold = new Promise((resolve) => {
                release = resolve
            })
            let A = await mkClient(h2.port)
            try {
                let pms = Array.from({ length: 40 }, (v, i) => A.c.pushQueue('tp', i))
                //push不經佇列函數之送出列; 同一連線之訊息依序處理, 其回覆即表示先前送出之請求皆已到達伺服器
                await A.c.push('barrier')
                assert.strictEqual(st.calls.insert, 16)
                release()
                assert.deepStrictEqual(await Promise.all(pms), Array(40).fill('success'))
                assert.strictEqual(st.calls.insert, 40)
            }
            finally {
                release()
                await A.c.close()
                await h2.stop()
            }
        })

        it('關閉時在途與等候者全數落定: 40筆皆reject closed, 無未處理之拒絕', async function() {
            let h2 = await startServer(WRunqwsServer, { mongoCl: 'client-close-pending' })
            let st = getStore('mongodb://fake', 'wrunqws_test', 'client-close-pending')
            let release = null
            st.hold = new Promise((resolve) => {
                release = resolve
            })
            let unhandled = []
            let onUnhandled = (reason) => {
                unhandled.push(reason)
            }
            process.on('unhandledRejection', onUnhandled)
            let A = await mkClient(h2.port)
            try {
                let out = Array(40).fill(null) //null為尚未落定
                for (let i = 0; i < 40; i++) {
                    A.c.pushQueue('tp', i).then((v) => {
                        out[i] = `resolve: ${JSON.stringify(v)}`
                    }, (err) => {
                        out[i] = err
                    })
                }
                await A.c.push('barrier')
                assert.strictEqual(st.calls.insert, 16, '控制組: 16筆在途, 其餘24筆等候')
                assert.deepStrictEqual(out, Array(40).fill(null), '控制組: 關閉前無任一筆落定')

                await A.c.close()

                //限時: 逾時不在此拋, 由下列斷言指出未落定之筆數
                await waitUntil(() => out.every((v) => v !== null), 5000).catch(() => {})
                assert.strictEqual(out.filter((v) => v === null).length, 0, '關閉後仍有未落定之呼叫')
                assert.deepStrictEqual(out, Array(40).fill('closed'))

                //unhandledRejection於微任務佇列清空後才發出, 讓出數輪事件迴圈再查
                await delay(50)
                assert.deepStrictEqual(unhandled, [])
            }
            finally {
                release()
                process.off('unhandledRejection', onUnhandled)
                await A.c.close()
                await h2.stop()
            }
        })

        it('呼叫後改動原輸入物件不影響寫入內容(含等候中者)', async function() {
            let h2 = await startServer(WRunqwsServer, { mongoCl: 'client-snapshot' })
            let A = await mkClient(h2.port)
            try {
                let o = { n: 0, b: new BigInt64Array(1) }
                let pms = []
                for (let i = 0; i < 100; i++) {
                    o.n = i
                    o.b[0] = BigInt(i)
                    pms.push(A.c.pushQueue('tp', o))
                }
                o.n = -1
                o.b[0] = -1n //型別陣列亦為複本, 不與呼叫端共用記憶體
                assert.deepStrictEqual(await Promise.all(pms), Array(100).fill('success'))
                assert.deepStrictEqual(rowsOf('client-snapshot').map((v) => [v.n, Number(v.b[0])]), Array.from({ length: 100 }, (v, i) => [i, i]))
            }
            finally {
                await A.c.close()
                await h2.stop()
            }
        })

        it('遭拒之呼叫亦釋放名額, 其後之呼叫照常送出', async function() {
            let h2 = await startServer(WRunqwsServer, { mongoCl: 'client-reject', server: { chunkBytes: 16384, maxMessageBytes: 16384 } })
            let A = await mkClient(h2.port)
            try {
                let big = 'x'.repeat(20000)
                let pms = Array.from({ length: 40 }, () => A.c.pushQueue('tp', big))
                let after = A.c.pushQueue('tp', 'small')
                let rs = await Promise.allSettled(pms)
                assert.deepStrictEqual(rs.map((r) => r.reason), Array(40).fill('message too large'))
                assert.strictEqual(await after, 'success')
                assert.deepStrictEqual(rowsOf('client-reject'), ['small'])
            }
            finally {
                await A.c.close()
                await h2.stop()
            }
        })

    })


    describe('佇列函數之送達', function() {
        //十二個佇列函數各以自身之func名稱與輸入物件送達伺服端, 回傳值即伺服端之處理結果(rulebook R8之送出入口)

        it('十二個佇列函數各以其func與輸入送達, 回傳伺服端之處理結果', async function() {
            let h2 = await startServer(WRunqwsServer, { mongoCl: 'client-funcs' })
            let calls = []
            h2.wcs.on('execute', (func, input) => {
                calls.push([func, input])
            })
            let A = await mkClient(h2.port)
            try {
                let c = A.c
                let ids = (rows) => rows.map((r) => r.id)

                assert.strictEqual(await c.pushQueue('tp', 'j1', { transData: 't1' }), 'success')
                let rows = await c.getQueueByTopic('tp')
                assert.deepStrictEqual(rows.map((r) => r.input), ['j1'])
                let id1 = rows[0].id

                assert.strictEqual(await c.modifyQueue('tp', id1, 'j1', 'done', 'finish'), 'success')
                assert.strictEqual(await c.subTopic('tp'), 'success')
                assert.strictEqual(await c.unsubTopic('tp'), 'success')
                assert.deepStrictEqual((await c.getQueueByID(id1)).map((r) => r.output), ['done'])
                assert.deepStrictEqual((await c.getQueueByIDs([id1])).map(ids), [[id1]])
                assert.deepStrictEqual(ids(await c.getQueueByMatches({ state: 'finish' })), [id1])

                assert.strictEqual(await c.delQueueByID(id1), 'success')
                assert.deepStrictEqual(await c.getQueueByTopic('tp'), [])

                assert.strictEqual(await c.pushQueue('tp', 'j2'), 'success')
                let id2 = (await c.getQueueByTopic('tp'))[0].id
                assert.strictEqual(await c.delQueueByIDs([id2]), 'success')
                assert.deepStrictEqual(await c.getQueueByTopic('tp'), [])

                assert.strictEqual(await c.pushQueue('tp', 'j3'), 'success')
                assert.strictEqual(await c.delQueueByMatches({ input: 'j3' }), 'success')
                assert.deepStrictEqual(await c.getQueueByTopic('tp'), [])

                assert.strictEqual(await c.pushQueue('tp', 'j4'), 'success')
                assert.strictEqual(await c.delQueueByTopic('tp'), 'success')
                assert.deepStrictEqual(await c.getQueueByTopic('tp'), [])

                let byTopic = ['getQueueByTopic', { topic: 'tp' }]
                let push = (input, option) => ['pushQueue', { topic: 'tp', input, option }]
                assert.deepStrictEqual(calls, [
                    push('j1', { transData: 't1' }),
                    byTopic,
                    ['modifyQueue', { topic: 'tp', id: id1, input: 'j1', output: 'done', state: 'finish' }],
                    ['subTopic', { topic: 'tp' }],
                    ['unsubTopic', { topic: 'tp' }],
                    ['getQueueByID', { id: id1 }],
                    ['getQueueByIDs', { ids: [id1] }],
                    ['getQueueByMatches', { find: { state: 'finish' } }],
                    ['delQueueByID', { id: id1 }],
                    byTopic,
                    push('j2', {}),
                    byTopic,
                    ['delQueueByIDs', { ids: [id2] }],
                    byTopic,
                    push('j3', {}),
                    ['delQueueByMatches', { find: { input: 'j3' } }],
                    byTopic,
                    push('j4', {}),
                    ['delQueueByTopic', { topic: 'tp' }],
                    byTopic,
                ])
            }
            finally {
                await A.c.close()
                await h2.stop()
            }
        })

    })


    describe('失敗回報', function() {

        it('傳輸層失敗以reject回報固定詞彙(關閉後呼叫reject closed)', async function() {
            let A = await mkClient(h.port)
            await A.c.close()
            await assert.rejects(A.c.pushQueue('tp', 'x'), (err) => err === 'closed')
        })

        it('伺服端處理結果之{ err }仍以resolve回傳', async function() {
            let A = await mkClient(h.port)
            try {
                assert.deepStrictEqual(await A.c.pushQueue('', 'x'), { err: 'invalid topic: must be a non-empty string' })
            }
            finally {
                await A.c.close()
            }
        })

    })

})
