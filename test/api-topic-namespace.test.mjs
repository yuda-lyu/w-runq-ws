//主題不借用伺服器之事件命名空間: 任何非空字串(含error、execute、connChange、clientPush、__proto__等)皆只是一般主題
//規格出處: sgud/rule/rulebook.md R1(任何字串皆只是一般主題,不影響伺服器之事件;登記表用Map)
import assert from 'assert'
import { importServer } from './tools/fakeDbHook.mjs'
import { startServer } from './tools/serverHarness.mjs'


//伺服器本身之事件名稱、用戶端之事件名稱、本套件之queueChange與1.x之舊事件名, 及一般物件原型上之名稱
let SERVER_EVENTS = ['error', 'execute', 'connChange', 'clientPush']
let CLIENT_EVENTS = ['serverPush', 'connOpen', 'connClose', 'connReconnect', 'queueChange']
let OLD_EVENTS = ['open', 'clientChange', 'broadcast', 'deliver', 'triggerBroadcast']
let EVENT_NAMES = [...SERVER_EVENTS, ...CLIENT_EVENTS, ...OLD_EVENTS]
//QUIET_EVENTS, 本測試中不會有合法觸發者之事件(任何觸發即為主題借用了事件命名空間)
let QUIET_EVENTS = ['clientPush', ...CLIENT_EVENTS, ...OLD_EVENTS]
let PROTO_NAMES = ['__proto__', 'constructor', 'toString', 'hasOwnProperty', 'valueOf', 'prototype']

//用戶端會送出之函數名稱, 供辨識execute事件之第一個引數是否為真正之函數名稱
let FUNC_NAMES = ['pushQueue', 'modifyQueue', 'subTopic', 'unsubTopic', 'getQueueByTopic', 'getQueueByID', 'delQueueByTopic']

let SENT = 'NAMESPACE-SENTINEL-4471'


describe('api-topic-namespace', function() {

    let h = null
    let spy = null

    before(async function() {
        let WRunqwsServer = await importServer()
        h = await startServer(WRunqwsServer, { mongoCl: 'topic-namespace' })

        //spy, 於伺服器之同名事件上掛監聽, 記錄每次被觸發之引數
        spy = {}
        for (let name of ['execute', 'connChange', ...QUIET_EVENTS]) {
            spy[name] = []
            h.wcs.on(name, (...args) => {
                spy[name].push(args)
            })
        }
    })

    after(async function() {
        await h.stop()
    })


    //assertServerEventsUntouched, 伺服器之事件未被主題觸發: 無偽造之error、execute、connChange與其他事件
    let assertServerEventsUntouched = (label) => {
        assert.ok(h.errors.every((e) => !(e && typeof e === 'object' && ('topic' in e || 'input' in e))), `${label}: error事件不得收到佇列資料`)
        assert.ok(spy.execute.every((a) => FUNC_NAMES.includes(a[0])), `${label}: execute事件之func必為函數名稱,不得為佇列資料`)
        assert.ok(spy.connChange.every((a) => Array.isArray(a[0]) && a[0].every((id) => typeof id === 'string')), `${label}: connChange事件之引數必為連線id陣列,不得為佇列資料`)
        for (let name of QUIET_EVENTS) {
            assert.strictEqual(spy[name].length, 0, `${label}: ${name}事件不得被觸發`)
        }
    }


    for (let name of [...EVENT_NAMES, ...PROTO_NAMES]) {

        it(`topic為'${name}': 訂閱者照常收到,伺服器之同名事件與監聽者皆不受影響`, async function() {
            let A = await h.connect()
            let B = await h.connect()
            let C = await h.connect()
            let counts0 = EVENT_NAMES.map((n) => h.wcs.listenerCount(n))

            //subscribe
            assert.strictEqual(await A.exec('subTopic', { topic: name }), 'success')
            assert.deepStrictEqual(EVENT_NAMES.map((n) => h.wcs.listenerCount(n)), counts0, '訂閱不得於伺服器上註冊任何事件監聽')

            //push, 由推佇列觸發派送
            assert.strictEqual(await C.exec('pushQueue', { topic: name, input: SENT }), 'success')
            await h.flush(C, [A, B])

            //subscriber
            let ds = A.deliveries.filter((d) => d && d.topic === name)
            assert.strictEqual(ds.length, 1, '訂閱者須收到一筆')
            assert.strictEqual(ds[0].input, SENT)
            assert.strictEqual(ds[0].state, 'ready')
            assert.strictEqual(A.deliveries.filter((d) => d === null || typeof d !== 'object' || !('topic' in d)).length, 0, '訂閱者不得收到非佇列資料(如execute之函數名稱、connChange之連線id陣列)')

            //modify, 由改佇列觸發派送
            let id = ds[0].id
            assert.strictEqual(await C.exec('modifyQueue', { topic: name, id, input: SENT, output: 'ok', state: 'finish' }), 'success')
            await h.flush(C, [A, B])
            assert.strictEqual(A.deliveries.filter((d) => d && d.topic === name).length, 2)

            //非訂閱者未收到, 且所有連線皆未收到廣播類資料
            assert.strictEqual(B.deliveries.filter((d) => d && d.topic === name).length, 0)
            for (let c of [A, B, C]) {
                assert.strictEqual(c.broadcasts.length, 0, '主題不得觸發廣播')
            }

            //unsubscribe, 退訂不得移除伺服器自己之監聽
            assert.strictEqual(await A.exec('unsubTopic', { topic: name }), 'success')
            assert.deepStrictEqual(EVENT_NAMES.map((n) => h.wcs.listenerCount(n)), counts0, '退訂不得移除伺服器之監聽')

            //伺服器仍可正常服務
            assert.deepStrictEqual(await C.exec('getQueueByID', { id: 'not-exist' }), [])

            //已退訂
            assert.strictEqual(await C.exec('pushQueue', { topic: name, input: SENT }), 'success')
            await h.flush(C, [A])
            assert.strictEqual(A.deliveries.filter((d) => d && d.topic === name).length, 2, '退訂後不得再收到')

            assertServerEventsUntouched(name)
        })

    }


    it('單獨退訂topic為execute、error、connChange(從未訂閱)不得移除伺服器自己之監聽,伺服器仍可服務其他連線', async function() {
        let A = await h.connect()
        let C = await h.connect()
        let counts0 = EVENT_NAMES.map((n) => h.wcs.listenerCount(n))

        for (let name of EVENT_NAMES) {
            assert.strictEqual(await A.exec('unsubTopic', { topic: name }), 'success')
            assert.strictEqual(await A.exec('unsubTopic', { topic: name }), 'success')
        }

        assert.deepStrictEqual(EVENT_NAMES.map((n) => h.wcs.listenerCount(n)), counts0)
        assert.deepStrictEqual(await C.exec('getQueueByID', { id: 'not-exist' }), [], '伺服器之execute處理仍有效')
        assert.ok(h.wcs.listenerCount('error') >= 1, '使用端自己之error監聽仍在')
    })

    it('訂閱execute者不會收到他人呼叫之函數名稱(不洩漏他人之操作)', async function() {
        let A = await h.connect()
        let C = await h.connect()
        assert.strictEqual(await A.exec('subTopic', { topic: 'execute' }), 'success')
        A.deliveries.length = 0

        await C.exec('getQueueByTopic', { topic: 'zz-private' })
        await C.exec('getQueueByID', { id: 'zz-private' })
        await h.flush(C, [A])

        assert.deepStrictEqual(A.deliveries.filter((d) => !(d && d.input === 'flush')), [])
    })

    it('訂閱connChange者不會收到連線上下線之內部資料', async function() {
        let A = await h.connect()
        assert.strictEqual(await A.exec('subTopic', { topic: 'connChange' }), 'success')
        A.deliveries.length = 0

        let X = await h.connect()
        await X.close()
        let Y = await h.connect()
        await h.flush(Y, [A])

        assert.deepStrictEqual(A.deliveries.filter((d) => !(d && d.input === 'flush')), [])
    })

})
