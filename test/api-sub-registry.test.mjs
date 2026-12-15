//訂閱登記表(連線×主題)之行為: 真w-converws伺服器、真ws用戶端, 資料庫為記憶體假實作(見tools/fakeDbHook.mjs)
//規格出處: sgud/rule/rulebook.md R1、R2(訂閱由本庫自有之登記表以連線×主題為單位管理)
import assert from 'assert'
import WebSocket from 'ws'
import { importServer } from './tools/fakeDbHook.mjs'
import { startServer } from './tools/serverHarness.mjs'
import { waitUntil } from './tools/rawClient.mjs'


//t, 各案使用獨立之主題, 避免同一伺服器上之案互相影響
let seq = 0
let t = (name) => {
    seq++
    return `${name}-${seq}`
}

//recv, 取用戶端收到之某主題之派送
let recv = (c, topic) => {
    return c.deliveries.filter((d) => d && d.topic === topic)
}

//wait客戶端之連線自伺服器之連線陣列移除(登記表於同一次clientChange內先於本夾具之監聽處理)
let waitGone = async (h, c) => {
    await waitUntil(() => !h.sockets().includes(c.serverSocket), 5000, 'clientChange(close) timeout')
}


describe('api-sub-registry', function() {

    let h = null

    before(async function() {
        let WRunqwsServer = await importServer()
        h = await startServer(WRunqwsServer, { mongoCl: 'sub-registry' })
    })

    after(async function() {
        await h.stop()
    })


    describe('退訂只移除該連線之登記', function() {

        it('兩條連線訂閱同一主題,一方退訂後另一方仍收到、退訂者不再收到(R2)', async function() {
            let tp = t('two-subscribers')
            let A = await h.connect()
            let B = await h.connect()
            let C = await h.connect()
            assert.strictEqual(await A.exec('subTopic', { topic: tp }), 'success')
            assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')
            assert.strictEqual(await A.exec('unsubTopic', { topic: tp }), 'success')

            assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'x1' }), 'success')
            await h.flush(C, [A, B])

            assert.strictEqual(recv(A, tp).length, 0, 'A已退訂,不得再收到')
            assert.strictEqual(recv(B, tp).length, 1, 'B仍訂閱,必須收到')
            assert.deepStrictEqual({ ...recv(B, tp)[0], id: 'ID' }, { topic: tp, id: 'ID', input: 'x1', output: null, state: 'ready' })
        })

        it('退訂順序相反(後訂閱者先退訂)時,先訂閱者仍收到', async function() {
            let tp = t('reverse-order')
            let A = await h.connect()
            let B = await h.connect()
            let C = await h.connect()
            await A.exec('subTopic', { topic: tp })
            await B.exec('subTopic', { topic: tp })
            await B.exec('unsubTopic', { topic: tp })

            await C.exec('pushQueue', { topic: tp, input: 'x2' })
            await h.flush(C, [A, B])

            assert.strictEqual(recv(A, tp).length, 1)
            assert.strictEqual(recv(B, tp).length, 0)
        })

        it('三條連線訂閱,一方連續退訂兩次,其餘兩方仍各收到一次', async function() {
            let tp = t('three-subscribers')
            let A = await h.connect()
            let B = await h.connect()
            let D = await h.connect()
            let C = await h.connect()
            await A.exec('subTopic', { topic: tp })
            await B.exec('subTopic', { topic: tp })
            await D.exec('subTopic', { topic: tp })
            assert.strictEqual(await A.exec('unsubTopic', { topic: tp }), 'success')
            assert.strictEqual(await A.exec('unsubTopic', { topic: tp }), 'success')

            await C.exec('pushQueue', { topic: tp, input: 'x3' })
            await h.flush(C, [A, B, D])

            assert.strictEqual(recv(A, tp).length, 0)
            assert.strictEqual(recv(B, tp).length, 1)
            assert.strictEqual(recv(D, tp).length, 1)
        })

        it('退訂後重新訂閱可再收到', async function() {
            let tp = t('resub')
            let A = await h.connect()
            let C = await h.connect()
            await A.exec('subTopic', { topic: tp })
            await A.exec('unsubTopic', { topic: tp })
            await A.exec('subTopic', { topic: tp })

            await C.exec('pushQueue', { topic: tp, input: 'x4' })
            await h.flush(C, [A])

            assert.strictEqual(recv(A, tp).length, 1)
        })

        it('一條連線訂閱多個主題,退訂其一不影響其餘', async function() {
            let tp1 = t('multi-a')
            let tp2 = t('multi-b')
            let A = await h.connect()
            let C = await h.connect()
            await A.exec('subTopic', { topic: tp1 })
            await A.exec('subTopic', { topic: tp2 })
            await A.exec('unsubTopic', { topic: tp1 })

            await C.exec('pushQueue', { topic: tp1, input: 'a' })
            await C.exec('pushQueue', { topic: tp2, input: 'b' })
            await h.flush(C, [A])

            assert.strictEqual(recv(A, tp1).length, 0)
            assert.strictEqual(recv(A, tp2).length, 1)
            assert.strictEqual(recv(A, tp2)[0].input, 'b')
        })

        it('訂閱某主題不會收到其他主題之派送', async function() {
            let tp1 = t('other-a')
            let tp2 = t('other-b')
            let A = await h.connect()
            let C = await h.connect()
            await A.exec('subTopic', { topic: tp1 })

            await C.exec('pushQueue', { topic: tp2, input: 'b' })
            await h.flush(C, [A])

            assert.strictEqual(recv(A, tp1).length, 0)
            assert.strictEqual(recv(A, tp2).length, 0)
        })

    })


    describe('冪等與空操作', function() {

        it('同一連線重複訂閱同一主題只收到一次,一次退訂即完全退訂', async function() {
            let tp = t('idempotent')
            let A = await h.connect()
            let C = await h.connect()
            assert.strictEqual(await A.exec('subTopic', { topic: tp }), 'success')
            assert.strictEqual(await A.exec('subTopic', { topic: tp }), 'success')
            assert.strictEqual(await A.exec('subTopic', { topic: tp }), 'success')

            await C.exec('pushQueue', { topic: tp, input: 'x5' })
            await h.flush(C, [A])
            assert.strictEqual(recv(A, tp).length, 1, '重複訂閱不得重複派送')

            await A.exec('unsubTopic', { topic: tp })
            await C.exec('pushQueue', { topic: tp, input: 'x6' })
            await h.flush(C, [A])
            assert.strictEqual(recv(A, tp).length, 1, '一次退訂即完全退訂,不再收到')
        })

        it('退訂未訂閱之主題為成功之空操作,不影響他連線之訂閱', async function() {
            let tp = t('unsub-nothing')
            let A = await h.connect()
            let B = await h.connect()
            let C = await h.connect()
            await A.exec('subTopic', { topic: tp })

            assert.strictEqual(await B.exec('unsubTopic', { topic: tp }), 'success', 'B從未訂閱')
            assert.strictEqual(await B.exec('unsubTopic', { topic: t('never-existed') }), 'success', '無人訂閱過之主題')

            await C.exec('pushQueue', { topic: tp, input: 'x7' })
            await h.flush(C, [A, B])

            assert.strictEqual(recv(A, tp).length, 1)
            assert.strictEqual(recv(B, tp).length, 0)
        })

    })


    describe('連線關閉即移除其全部登記', function() {

        //以「改寫已關閉之伺服端連線物件為仍開啟並計其send次數」區分登記是否已移除:
        //登記若殘留,派送會呼叫該連線之sendData並經send送出; 登記已移除則不會呼叫(關閉者之readyState原不為OPEN,不改寫則殘留亦無從觀察)
        let reviveAndCount = (c) => {
            let n = { send: 0 }
            Object.defineProperty(c.serverSocket, 'readyState', { value: WebSocket.OPEN, configurable: true })
            c.serverSocket.send = () => {
                n.send++
            }
            return n
        }

        it('連線關閉後其登記被移除(以派送時之send次數驗)', async function() {
            let tp = t('closed')
            let A = await h.connect() //將被關閉
            let B = await h.connect() //對照: 仍在線
            let C = await h.connect()
            await A.exec('subTopic', { topic: tp })
            await B.exec('subTopic', { topic: tp })
            let nB = { send: 0 }
            let sendB = B.serverSocket.send.bind(B.serverSocket)
            B.serverSocket.send = (...args) => {
                nB.send++
                return sendB(...args)
            }

            await A.close()
            await waitGone(h, A)
            let nA = reviveAndCount(A)

            //派送於pushQueue之回覆前同步完成,故回覆後即可點算(不需等待)
            await C.exec('pushQueue', { topic: tp, input: 'x8' })
            assert.strictEqual(nA.send, 0, '已關閉連線之登記必須已移除,不得再被派送')
            assert.strictEqual(nB.send, 1, '對照: 在線連線之send被呼叫一次(證明計數有鑑別力)')

            await h.flush(C, [B])
            assert.strictEqual(recv(B, tp).length, 1)
        })

        it('連線關閉後重新連線不繼承舊連線之訂閱', async function() {
            let tp = t('reconnect')
            let A = await h.connect()
            let C = await h.connect()
            await A.exec('subTopic', { topic: tp })
            await A.close()
            await waitGone(h, A)

            let A2 = await h.connect() //同一使用者之重連: 新連線,須自行重新訂閱
            await C.exec('pushQueue', { topic: tp, input: 'x9' })
            await h.flush(C, [A2])
            assert.strictEqual(recv(A2, tp).length, 0, '新連線未訂閱前不得收到')

            await A2.exec('subTopic', { topic: tp })
            await C.exec('pushQueue', { topic: tp, input: 'x10' })
            await h.flush(C, [A2])
            assert.strictEqual(recv(A2, tp).length, 1)
            assert.strictEqual(recv(A2, tp)[0].input, 'x10')
        })

        it('關閉一條連線不移除其他連線之登記,且該連線對多個主題之登記皆移除', async function() {
            let tp1 = t('close-a')
            let tp2 = t('close-b')
            let A = await h.connect()
            let B = await h.connect()
            let C = await h.connect()
            await A.exec('subTopic', { topic: tp1 })
            await A.exec('subTopic', { topic: tp2 })
            await B.exec('subTopic', { topic: tp1 })
            await A.close()
            await waitGone(h, A)
            let nA = reviveAndCount(A)

            await C.exec('pushQueue', { topic: tp1, input: 'a' })
            await C.exec('pushQueue', { topic: tp2, input: 'b' })
            await h.flush(C, [B])

            assert.strictEqual(nA.send, 0, 'A對兩個主題之登記皆須移除')
            assert.strictEqual(recv(B, tp1).length, 1)
        })

        it('反覆連線訂閱關閉,其後之派送不再呼叫任何已關閉連線(登記無殘留)', async function() {
            let tp = t('cycles')
            let C = await h.connect()
            let counts = []
            for (let i = 0; i < 5; i++) {
                let c = await h.connect()
                await c.exec('subTopic', { topic: tp })
                await c.close()
                await waitGone(h, c)
                counts.push(reviveAndCount(c))
            }

            await C.exec('pushQueue', { topic: tp, input: 'x11' })

            assert.deepStrictEqual(counts.map((n) => n.send), [0, 0, 0, 0, 0])
        })

    })


    describe('派送內容與時點', function() {

        it('pushQueue成功後派送{ topic, id, input, output, state },input可為任意可序列化值', async function() {
            let tp = t('payload')
            let A = await h.connect()
            let C = await h.connect()
            await A.exec('subTopic', { topic: tp })

            let input = { a: 1, b: [1, 2, { c: '中文' }], d: null }
            assert.strictEqual(await C.exec('pushQueue', { topic: tp, input }), 'success')
            await h.flush(C, [A])

            let ds = recv(A, tp)
            assert.strictEqual(ds.length, 1)
            assert.deepStrictEqual(Object.keys(ds[0]).sort(), ['id', 'input', 'output', 'state', 'topic'])
            assert.ok(typeof ds[0].id === 'string' && ds[0].id !== '')
            assert.deepStrictEqual(ds[0].input, input)
            assert.strictEqual(ds[0].output, null)
            assert.strictEqual(ds[0].state, 'ready')
        })

        it('modifyQueue成功後派送{ topic, id, input, output, state },並與寫入一致', async function() {
            let tp = t('modify')
            let A = await h.connect()
            let C = await h.connect()
            await A.exec('subTopic', { topic: tp })
            await C.exec('pushQueue', { topic: tp, input: 'job' })
            await h.flush(C, [A])
            let id = recv(A, tp)[0].id

            let r = await C.exec('modifyQueue', { topic: tp, id, input: 'job', output: { ans: 42 }, state: 'finish' })
            assert.strictEqual(r, 'success')
            await h.flush(C, [A])

            let ds = recv(A, tp)
            assert.strictEqual(ds.length, 2)
            assert.deepStrictEqual(ds[1], { topic: tp, id, input: 'job', output: { ans: 42 }, state: 'finish' })

            let rows = await C.exec('getQueueByID', { id })
            assert.strictEqual(rows.length, 1)
            assert.strictEqual(rows[0].state, 'finish')
            assert.deepStrictEqual(rows[0].output, { ans: 42 })
        })

        it('推佇列之連線自己訂閱該主題時亦收到派送,且派送先於其pushQueue之回覆', async function() {
            let tp = t('self')
            let A = await h.connect()
            await A.exec('subTopic', { topic: tp })

            let r = await A.exec('pushQueue', { topic: tp, input: 'mine' })

            //同一連線上之訊息依序抵達: 回覆時派送必已先到
            assert.strictEqual(r, 'success')
            assert.strictEqual(recv(A, tp).length, 1)
            assert.strictEqual(recv(A, tp)[0].input, 'mine')
        })

        it('無人訂閱之主題推佇列成功且不產生error事件', async function() {
            let tp = t('nobody')
            let C = await h.connect()
            let n0 = h.errors.length

            assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'z' }), 'success')
            await h.flush(C, [C])

            assert.strictEqual(h.errors.length, n0)
        })

        it('訂閱時sendData不可用(無連線)回固定詞彙之{ err },且不登記', async function() {
            let tp = t('no-connection')
            let C = await h.connect()
            let r = await new Promise((resolve) => {
                h.wcs.emit('execute', 'subTopic', { topic: tp }, resolve, undefined)
            })
            assert.deepStrictEqual(r, { err: 'can not find connection' })

            //未登記: 推佇列時不得產生派送失敗之error事件
            let n0 = h.errors.length
            assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'z' }), 'success')
            assert.strictEqual(h.errors.length, n0)
        })

    })

})


//以合成之clientChange事件(與w-converws交給監聽者之參數同形)驅動登記表之移除邏輯; 合成事件會改變夾具所記之連線陣列, 故每案各用獨立之伺服器
describe('api-sub-registry(clientChange合成事件)', function() {

    let WRunqwsServer = null
    let h = null

    before(async function() {
        WRunqwsServer = await importServer()
    })

    beforeEach(async function() {
        h = await startServer(WRunqwsServer, { mongoCl: 'sub-registry-cc' })
    })

    afterEach(async function() {
        await h.stop()
    })

    //subFake, 以execute事件登記一個假連線(與w-converws交給execute監聽者之參數相同)
    let subFake = (topic, sendData) => {
        return new Promise((resolve) => {
            h.wcs.emit('execute', 'subTopic', { topic }, resolve, sendData)
        })
    }

    it('登記之連線不在clientChange之連線陣列時被移除,在陣列內者保留', async function() {
        let tp = t('synthetic')
        let C = await h.connect()
        let sentF = []
        let sentG = []
        let F = (data) => {
            sentF.push(data)
        }
        let G = (data) => {
            sentG.push(data)
        }
        assert.strictEqual(await subFake(tp, F), 'success')
        assert.strictEqual(await subFake(tp, G), 'success')

        await C.exec('pushQueue', { topic: tp, input: 'both' })
        assert.strictEqual(sentF.length, 1, 'F已登記')
        assert.strictEqual(sentG.length, 1, 'G已登記')

        //只剩G在線: F被移除、G保留(兩者分開計, 錯留F而誤刪G亦須紅燈)
        h.wcs.emit('clientChange', [{ sendData: G }])
        sentF.length = 0
        sentG.length = 0
        await C.exec('pushQueue', { topic: tp, input: 'only-G' })
        assert.strictEqual(sentF.length, 0, 'F已不在連線陣列內,其登記須移除')
        assert.strictEqual(sentG.length, 1, 'G仍在連線陣列內,其登記須保留')
        assert.strictEqual(sentG[0].data.input, 'only-G')

        //全部離線
        h.wcs.emit('clientChange', [])
        sentF.length = 0
        sentG.length = 0
        await C.exec('pushQueue', { topic: tp, input: 'none' })
        assert.strictEqual(sentF.length, 0)
        assert.strictEqual(sentG.length, 0)
    })

    it('clientChange之引數非陣列時不拋錯且維持現有登記', async function() {
        let tp = t('bad-clientchange')
        let C = await h.connect()
        let sent = []
        assert.strictEqual(await subFake(tp, (data) => {
            sent.push(data)
        }), 'success')

        for (let v of [undefined, null, 'x', 1, {}]) {
            h.wcs.emit('clientChange', v)
        }

        await C.exec('pushQueue', { topic: tp, input: 'x12' })
        assert.strictEqual(sent.length, 1)
    })

    it('clientChange之連線陣列含無sendData者(剛連線尚未綁定)時不拋錯,在線連線之登記保留', async function() {
        let tp = t('no-senddata')
        let C = await h.connect()
        let sent = []
        let G = (data) => {
            sent.push(data)
        }
        assert.strictEqual(await subFake(tp, G), 'success')

        h.wcs.emit('clientChange', [null, undefined, {}, { sendData: 'not-a-function' }, { sendData: G }])

        await C.exec('pushQueue', { topic: tp, input: 'x13' })
        assert.strictEqual(sent.length, 1)
    })

    it('某主題之登記全數移除後,該主題之後可再被訂閱與派送', async function() {
        let tp = t('empty-topic')
        let C = await h.connect()
        let sent = []
        let F = (data) => {
            sent.push(data)
        }
        await subFake(tp, F)
        h.wcs.emit('clientChange', [])

        let G = (data) => {
            sent.push(data)
        }
        assert.strictEqual(await subFake(tp, G), 'success')
        await C.exec('pushQueue', { topic: tp, input: 'again' })
        assert.strictEqual(sent.length, 1)
    })

})
