//傳輸層之接線: 只把傳輸相關鍵交給WConverwsServer, 埠與綁定位址依其規則, verifyConn把關, 已移除之鍵拋錯
//規格出處: sgud/rule/rulebook.md R6(傳輸設定之轉傳)
import assert from 'assert'
import { importServer, importServerSpy } from './tools/fakeDbHook.mjs'
import { startServer } from './tools/serverHarness.mjs'
import { connect } from './tools/rawClient.mjs'
import { calls } from './tools/spyConverwsServer.mjs'


let base = { mongoUrl: 'mongodb://fake', mongoDb: 'wrunqws_test', mongoCl: 'transport' }


describe('api-transport', function() {

    describe('交給WConverwsServer之設定', function() {

        let WSpy = null

        before(async function() {
            WSpy = await importServerSpy()
        })

        beforeEach(function() {
            calls.length = 0
        })

        it('只含傳輸相關鍵, 值原樣; mongo鍵與其他鍵不轉傳', function() {
            let verifyConn = () => true
            let funLog = () => {}
            new WSpy({ ...base, port: 0, host: 'localhost', verifyConn, funLog, token: 't', authenticate: () => true, takeNumLimit: 3, custom: 1 })
            assert.strictEqual(calls.length, 1)
            assert.deepStrictEqual(Object.keys(calls[0]).sort(), ['funLog', 'host', 'port', 'verifyConn'])
            assert.strictEqual(calls[0].port, 0)
            assert.strictEqual(calls[0].host, 'localhost')
            assert.strictEqual(calls[0].verifyConn, verifyConn)
            assert.strictEqual(calls[0].funLog, funLog)
        })

        it('全部傳輸相關鍵皆轉傳(含上限類與診斷類)', function() {
            let keys = ['port', 'host', 'heartbeatMs', 'verifyConn', 'maxConns', 'chunkBytes', 'maxMessageBytes', 'maxPendingPerConn', 'maxPendingBytesPerConn', 'maxPendingBytesTotal', 'maxInflightPerConn', 'window', 'ackTimeoutMs', 'partialTtlMs', 'onTrace', 'funLog', 'logDetail', 'debug', 'strSplitLength', 'maxPending', 'maxPayload']
            let opt = { ...base }
            for (let k of keys) {
                opt[k] = `v-${k}`
            }
            new WSpy(opt)
            assert.deepStrictEqual(calls[0], Object.fromEntries(keys.map((k) => [k, `v-${k}`])))
        })

        it('port未給時不代填, 給0或無效值時原樣交給w-conver-ws判定', function() {
            new WSpy({ ...base })
            assert.strictEqual('port' in calls[0], false)
            let values = [0, '0', 'abc', -1, 65536, '8081', null, '']
            for (let v of values) {
                new WSpy({ ...base, port: v })
            }
            assert.deepStrictEqual(calls.slice(1).map((o) => o.port), values)
        })

    })


    describe('實際起伺服器', function() {

        let WRunqwsServer = null

        before(async function() {
            WRunqwsServer = await importServer()
        })

        it('port為0由系統配發, 預設只綁127.0.0.1', async function() {
            let h = await startServer(WRunqwsServer, { mongoCl: 'transport-port' })
            try {
                assert.ok(h.port > 0 && h.port !== 8080, `port=${h.port}`)
                assert.strictEqual(h.host, '127.0.0.1')
            }
            finally {
                await h.stop()
            }
        })

        it('host照給定值綁定', async function() {
            let h = await startServer(WRunqwsServer, { mongoCl: 'transport-host', server: { host: 'localhost' } })
            try {
                assert.strictEqual(h.host, 'localhost')
            }
            finally {
                await h.stop()
            }
        })

        it('verifyConn把關: 權杖正確者可呼叫, 錯誤或未帶者無法連線', async function() {
            let seen = []
            let h = await startServer(WRunqwsServer, {
                mongoCl: 'transport-auth',
                server: {
                    verifyConn: ({ apiType, authorization }) => {
                        seen.push(apiType)
                        return authorization === 'Bearer good'
                    },
                },
            })
            try {
                let C = await h.connect({ getToken: () => 'good' })
                assert.deepStrictEqual(await C.exec('getQueueByID', { id: 'none' }), [])
                assert.ok(seen.includes('connect') && seen.includes('execute'), `apiType=${seen}`)
                await assert.rejects(connect(h.port, { getToken: () => 'bad' }), /client closed/)
                await assert.rejects(connect(h.port), /client closed/)
            }
            finally {
                await h.stop()
            }
        })

        it('未給verifyConn時一律放行(不帶token之連線可呼叫)', async function() {
            let h = await startServer(WRunqwsServer, { mongoCl: 'transport-open' })
            try {
                let C = await h.connect()
                assert.deepStrictEqual(await C.exec('getQueueByID', { id: 'none' }), [])
            }
            finally {
                await h.stop()
            }
        })

        it('給已移除之傳輸鍵(strSplitLength、maxPending、maxPayload)時建構即拋錯, 不靜默忽略', function() {
            for (let k of ['strSplitLength', 'maxPending', 'maxPayload']) {
                assert.throws(() => new WRunqwsServer({ ...base, port: 0, [k]: 1 }), new RegExp(`invalid opt\\.${k}: removed`), k)
            }
        })

    })

})
