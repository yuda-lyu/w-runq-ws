//停止伺服器: 清空訂閱登記與各連線之待送列, 待送者各通報一則後捨棄, 其後不再派送、不再重送、不再登記訂閱
//規格出處: sgud/rule/rulebook.md R2、R4
import assert from 'assert'
import net from 'net'
import { importServer } from './tools/fakeDbHook.mjs'
import { getStore } from './tools/fakeWorm.mjs'
import { startServer, emitExec, spyPushTo } from './tools/serverHarness.mjs'
import { delay, waitUntil } from './tools/rawClient.mjs'


let REPORT = { msg: 'can not deliver queue', err: { errType: 'string' } }


describe('api-server-stop', function() {
    this.timeout(30000)

    let WRunqwsServer = null
    let h = null
    let seq = 0

    before(async function() {
        WRunqwsServer = await importServer()
    })

    beforeEach(async function() {
        seq++
        h = await startServer(WRunqwsServer, { mongoCl: `server-stop-${seq}` })
    })

    afterEach(async function() {
        await h.stop()
    })


    //sub, 直接登記訂閱(以合成之連線id, 不需真連線)
    let sub = async (topic, clientId) => {
        assert.strictEqual(await emitExec(h.wcs, 'subTopic', { topic }, { clientId }), 'success')
    }
    let push = (topic, input) => {
        return emitExec(h.wcs, 'pushQueue', { topic, input }, { clientId: 'pusher' })
    }

    //dial, 以TCP連該埠, 回傳'connected'或錯誤代碼
    let dial = (port) => {
        return new Promise((resolve) => {
            let s = net.connect(port, '127.0.0.1')
            s.on('connect', () => {
                s.destroy()
                resolve('connected')
            })
            s.on('error', (err) => {
                resolve(err.code)
            })
        })
    }

    //gate, 由測試決定落定之Promise
    let gate = () => {
        let g = {}
        g.p = new Promise((resolve, reject) => {
            g.resolve = resolve
            g.reject = reject
        })
        return g
    }


    it('停止後: 寫入仍成功而不派送給停止前之訂閱者', async function() {
        await sub('t1', 'c1')
        let spy = spyPushTo(h.wcs, () => Promise.resolve('ok'))
        assert.strictEqual(await push('t1', 'before'), 'success')
        assert.deepStrictEqual(spy.calls.map((x) => x.data.input), ['before'], '控制組: 停止前會派送')

        await h.wcs.stop()
        assert.strictEqual(await push('t1', 'after'), 'success')

        assert.deepStrictEqual(spy.calls.map((x) => x.data.input), ['before'])
        assert.deepStrictEqual(getStore('mongodb://fake', 'wrunqws_test', `server-stop-${seq}`).rows.map((r) => r.input), ['before', 'after'])
        assert.deepStrictEqual(h.errors, [])
    })

    it('停止後(含停止尚未完成時)之訂閱回can not find connection, 不登記; 退訂仍為成功之空操作', async function() {
        let spy = spyPushTo(h.wcs, () => Promise.resolve('ok'))
        let p = h.wcs.stop()
        assert.deepStrictEqual(await emitExec(h.wcs, 'subTopic', { topic: 't1' }, { clientId: 'c1' }), { err: 'can not find connection' })
        await p
        assert.deepStrictEqual(await emitExec(h.wcs, 'subTopic', { topic: 't1' }, { clientId: 'c1' }), { err: 'can not find connection' })
        assert.strictEqual(await emitExec(h.wcs, 'unsubTopic', { topic: 't1' }, { clientId: 'c1' }), 'success')
        assert.strictEqual(await push('t1', 'x'), 'success')
        assert.strictEqual(spy.calls.length, 0)
    })

    it('重送等候中停止: 該連線待送之每一筆各通報一則, 其後不再送出', async function() {
        await sub('t1', 'c1')
        let spy = spyPushTo(h.wcs, () => Promise.reject('server busy'))
        for (let v of ['p1', 'p2', 'p3']) {
            assert.strictEqual(await push('t1', v), 'success')
        }
        //首次重送被拒後即進入等候(下次重送至少20毫秒之後)
        await waitUntil(() => spy.calls.length >= 2)
        await new Promise(setImmediate)
        assert.deepStrictEqual([...new Set(spy.calls.map((x) => x.data.input))], ['p1'], '控制組: 其後2筆在待送列中')
        assert.deepStrictEqual(h.errors, [])

        let p = h.wcs.stop()
        assert.deepStrictEqual(h.errors, [REPORT, REPORT, REPORT], '停止當下即通報')
        let n = spy.calls.length
        await p
        await delay(120)

        assert.strictEqual(spy.calls.length, n, '停止後不得再送出')
        assert.strictEqual(h.errors.length, 3, '不得重複通報')
    })

    for (let [label, settle, nWant] of [
        ['成功', (g) => g.resolve('ok'), 2],
        ['容量類暫拒', (g) => g.reject('server busy'), 3],
        ['斷線', (g) => g.reject('disconnected'), 3],
    ]) {
        it(`重送送出中停止, 其後該筆${label}: 送出中者依其自身結果, 其餘待送者各通報一則, 不再送出`, async function() {
            await sub('t1', 'c1')
            let g = gate()
            let n = 0
            let spy = spyPushTo(h.wcs, () => {
                n++
                return n === 1 ? Promise.reject('server busy') : g.p
            })
            for (let v of ['p1', 'p2', 'p3']) {
                assert.strictEqual(await push('t1', v), 'success')
            }
            await waitUntil(() => spy.calls.length >= 2)
            assert.deepStrictEqual(spy.calls.map((x) => x.data.input), ['p1', 'p1'], '控制組: 首筆重送中, 其後2筆待送')

            let p = h.wcs.stop()
            assert.deepStrictEqual(h.errors, [REPORT, REPORT], '送出中之首筆尚無結果')
            settle(g)
            await p
            await delay(60)

            assert.deepStrictEqual(h.errors, Array(nWant).fill(REPORT))
            assert.strictEqual(spy.calls.length, 2, '停止後不得再送出')
        })
    }

    it('直接送出中停止, 其後得容量類暫拒: 通報一則, 不建立待送列、不重送', async function() {
        await sub('t1', 'c1')
        let g = gate()
        let spy = spyPushTo(h.wcs, () => g.p)
        assert.strictEqual(await push('t1', 'p1'), 'success')
        assert.strictEqual(spy.calls.length, 1)

        let p = h.wcs.stop()
        g.reject('too many pending')
        await p
        await delay(60)

        assert.deepStrictEqual(h.errors, [REPORT])
        assert.strictEqual(spy.calls.length, 1)
    })

    it('多條連線各有待送者: 全數通報', async function() {
        await sub('t1', 'c1')
        await sub('t1', 'c2')
        let spy = spyPushTo(h.wcs, () => Promise.reject('server busy'))
        assert.strictEqual(await push('t1', 'p1'), 'success')
        assert.strictEqual(await push('t1', 'p2'), 'success')
        await waitUntil(() => spy.of('c1').length >= 2 && spy.of('c2').length >= 2)
        await new Promise(setImmediate)

        await h.wcs.stop()
        assert.strictEqual(h.errors.length, 4)
    })

    it('重複呼叫stop: 皆完成, 不重複通報', async function() {
        await sub('t1', 'c1')
        let spy = spyPushTo(h.wcs, () => Promise.reject('server busy'))
        assert.strictEqual(await push('t1', 'p1'), 'success')
        await waitUntil(() => spy.calls.length >= 2)
        await new Promise(setImmediate)

        await Promise.all([h.wcs.stop(), h.wcs.stop()])
        await h.wcs.stop()
        assert.strictEqual(h.errors.length, 1)
    })

    it('stop回傳Promise, 完成後該埠不再接受連線', async function() {
        let C = await h.connect()
        assert.deepStrictEqual(await C.exec('getQueueByID', { id: 'none' }), [])
        assert.strictEqual(await dial(h.port), 'connected', '控制組')
        let r = h.wcs.stop()
        assert.ok(r instanceof Promise)
        await r
        await waitUntil(() => C.closed)
        assert.strictEqual(await dial(h.port), 'ECONNREFUSED')
    })

})
