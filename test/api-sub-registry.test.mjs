//訂閱登記表(連線×主題)之行為: 真w-conver-ws伺服器、真用戶端, 資料庫為記憶體假實作(見tools/fakeDbHook.mjs)
//規格出處: sgud/rule/rulebook.md R1、R2(訂閱由本庫自有之登記表以連線(clientId)×主題為單位管理)
import assert from 'assert'
import { importServer } from './tools/fakeDbHook.mjs'
import { startServer, emitExec, spyPushTo } from './tools/serverHarness.mjs'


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
            assert.strictEqual(await A.exec('subTopic', { topic: tp }), 'success')
            assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')
            await B.exec('unsubTopic', { topic: tp })

            assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'x2' }), 'success')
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
            assert.strictEqual(await A.exec('subTopic', { topic: tp }), 'success')
            assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')
            assert.strictEqual(await D.exec('subTopic', { topic: tp }), 'success')
            assert.strictEqual(await A.exec('unsubTopic', { topic: tp }), 'success')
            assert.strictEqual(await A.exec('unsubTopic', { topic: tp }), 'success')

            assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'x3' }), 'success')
            await h.flush(C, [A, B, D])

            assert.strictEqual(recv(A, tp).length, 0)
            assert.strictEqual(recv(B, tp).length, 1)
            assert.strictEqual(recv(D, tp).length, 1)
        })

        it('退訂後重新訂閱可再收到', async function() {
            let tp = t('resub')
            let A = await h.connect()
            let C = await h.connect()
            assert.strictEqual(await A.exec('subTopic', { topic: tp }), 'success')
            await A.exec('unsubTopic', { topic: tp })
            assert.strictEqual(await A.exec('subTopic', { topic: tp }), 'success')

            assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'x4' }), 'success')
            await h.flush(C, [A])

            assert.strictEqual(recv(A, tp).length, 1)
        })

        it('一條連線訂閱多個主題,退訂其一不影響其餘', async function() {
            let tp1 = t('multi-a')
            let tp2 = t('multi-b')
            let A = await h.connect()
            let C = await h.connect()
            assert.strictEqual(await A.exec('subTopic', { topic: tp1 }), 'success')
            assert.strictEqual(await A.exec('subTopic', { topic: tp2 }), 'success')
            await A.exec('unsubTopic', { topic: tp1 })

            assert.strictEqual(await C.exec('pushQueue', { topic: tp1, input: 'a' }), 'success')
            assert.strictEqual(await C.exec('pushQueue', { topic: tp2, input: 'b' }), 'success')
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
            assert.strictEqual(await A.exec('subTopic', { topic: tp1 }), 'success')

            assert.strictEqual(await C.exec('pushQueue', { topic: tp2, input: 'b' }), 'success')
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

            assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'x5' }), 'success')
            await h.flush(C, [A])
            assert.strictEqual(recv(A, tp).length, 1, '重複訂閱不得重複派送')

            await A.exec('unsubTopic', { topic: tp })
            assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'x6' }), 'success')
            await h.flush(C, [A])
            assert.strictEqual(recv(A, tp).length, 1, '一次退訂即完全退訂,不再收到')
        })

        it('退訂未訂閱之主題為成功之空操作,不影響他連線之訂閱', async function() {
            let tp = t('unsub-nothing')
            let A = await h.connect()
            let B = await h.connect()
            let C = await h.connect()
            assert.strictEqual(await A.exec('subTopic', { topic: tp }), 'success')

            assert.strictEqual(await B.exec('unsubTopic', { topic: tp }), 'success', 'B從未訂閱')
            assert.strictEqual(await B.exec('unsubTopic', { topic: t('never-existed') }), 'success', '無人訂閱過之主題')

            assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'x7' }), 'success')
            await h.flush(C, [A, B])

            assert.strictEqual(recv(A, tp).length, 1)
            assert.strictEqual(recv(B, tp).length, 0)
        })

    })


    describe('連線關閉即移除其全部登記', function() {

        //以攔截wcs.pushTo點算「派送是否仍嘗試送往已關閉之連線」: 登記若殘留, 派送會呼叫pushTo(clientId);
        //派送之pushTo於pushQueue回覆前呼叫, 故回覆後即可點算(不需等待)

        it('連線關閉後其登記被移除(以派送時pushTo之呼叫驗)', async function() {
            let tp = t('closed')
            let A = await h.connect() //將被關閉
            let B = await h.connect() //對照: 仍在線
            let C = await h.connect()
            assert.strictEqual(await A.exec('subTopic', { topic: tp }), 'success')
            assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')

            await A.close()
            await h.waitGone(A)
            let spy = spyPushTo(h.wcs)
            let nErr = h.errors.length
            try {
                assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'x8' }), 'success')
                assert.strictEqual(spy.of(A.clientId).length, 0, '已關閉連線之登記必須已移除,不得再被派送')
                assert.strictEqual(spy.of(B.clientId).length, 1, '對照: 在線連線被派送一次(證明計數有鑑別力)')
            }
            finally {
                spy.restore()
            }

            await h.flush(C, [B])
            assert.strictEqual(recv(B, tp).length, 1)
            assert.strictEqual(h.errors.length, nErr, '不得因已關閉之連線而通報派送失敗')
        })

        it('連線關閉後重新連線不繼承舊連線之訂閱', async function() {
            let tp = t('reconnect')
            let A = await h.connect()
            let C = await h.connect()
            assert.strictEqual(await A.exec('subTopic', { topic: tp }), 'success')
            await A.close()
            await h.waitGone(A)

            let A2 = await h.connect() //同一使用者之重連: 新連線,須自行重新訂閱
            assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'x9' }), 'success')
            await h.flush(C, [A2])
            assert.strictEqual(recv(A2, tp).length, 0, '新連線未訂閱前不得收到')

            assert.strictEqual(await A2.exec('subTopic', { topic: tp }), 'success')
            assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'x10' }), 'success')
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
            assert.strictEqual(await A.exec('subTopic', { topic: tp1 }), 'success')
            assert.strictEqual(await A.exec('subTopic', { topic: tp2 }), 'success')
            assert.strictEqual(await B.exec('subTopic', { topic: tp1 }), 'success')
            await A.close()
            await h.waitGone(A)

            let spy = spyPushTo(h.wcs)
            try {
                assert.strictEqual(await C.exec('pushQueue', { topic: tp1, input: 'a' }), 'success')
                assert.strictEqual(await C.exec('pushQueue', { topic: tp2, input: 'b' }), 'success')
                assert.strictEqual(spy.of(A.clientId).length, 0, 'A對兩個主題之登記皆須移除')
            }
            finally {
                spy.restore()
            }
            await h.flush(C, [B])
            assert.strictEqual(recv(B, tp1).length, 1)
        })

        it('反覆連線訂閱關閉,其後之派送不再送往任何已關閉連線(登記無殘留)', async function() {
            let tp = t('cycles')
            let C = await h.connect()
            let gone = []
            for (let i = 0; i < 5; i++) {
                let c = await h.connect()
                assert.strictEqual(await c.exec('subTopic', { topic: tp }), 'success')
                await c.close()
                await h.waitGone(c)
                gone.push(c)
            }

            let spy = spyPushTo(h.wcs)
            try {
                assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'x11' }), 'success')
                assert.deepStrictEqual(spy.calls, [])
            }
            finally {
                spy.restore()
            }
            assert.strictEqual(gone.length, 5)
        })

    })


    describe('派送內容與時點', function() {

        it('pushQueue成功後派送{ topic, id, input, output, state },input可為任意可序列化值', async function() {
            let tp = t('payload')
            let A = await h.connect()
            let C = await h.connect()
            assert.strictEqual(await A.exec('subTopic', { topic: tp }), 'success')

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
            assert.strictEqual(A.broadcasts.length, 0, '派送須為deliver模式,不得成為廣播')
        })

        it('modifyQueue成功後派送{ topic, id, input, output, state },並與寫入一致', async function() {
            let tp = t('modify')
            let A = await h.connect()
            let C = await h.connect()
            assert.strictEqual(await A.exec('subTopic', { topic: tp }), 'success')
            assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'job' }), 'success')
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
            assert.strictEqual(await A.exec('subTopic', { topic: tp }), 'success')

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

        it('execute之ctx無clientId(無連線)時subTopic回固定詞彙之{ err }且不登記,unsubTopic為空操作', async function() {
            let tp = t('no-connection')
            let C = await h.connect()
            for (let ctx of [undefined, {}, { clientId: '' }, { clientId: 5 }]) {
                assert.deepStrictEqual(await emitExec(h.wcs, 'subTopic', { topic: tp }, ctx), { err: 'can not find connection' })
                assert.strictEqual(await emitExec(h.wcs, 'unsubTopic', { topic: tp }, ctx), 'success')
            }

            //未登記: 推佇列時不得嘗試派送
            let spy = spyPushTo(h.wcs)
            try {
                assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'z' }), 'success')
                assert.deepStrictEqual(spy.calls, [])
            }
            finally {
                spy.restore()
            }
        })

    })

})


//以合成之connChange事件(與w-conver-ws交給監聽者之參數同形)驅動登記表之移除邏輯; 合成事件會改變夾具所記之在線清單, 故每案各用獨立之伺服器
describe('api-sub-registry(connChange合成事件)', function() {

    let WRunqwsServer = null
    let h = null
    let spy = null

    before(async function() {
        WRunqwsServer = await importServer()
    })

    beforeEach(async function() {
        h = await startServer(WRunqwsServer, { mongoCl: 'sub-registry-cc' })
        //'fake-'開頭之clientId不實際送出, 只記錄
        spy = spyPushTo(h.wcs, (clientId) => String(clientId).startsWith('fake-') ? Promise.resolve() : undefined)
    })

    afterEach(async function() {
        await h.stop()
    })

    //subFake, 以execute事件登記一個假連線
    let subFake = (topic, clientId) => {
        return emitExec(h.wcs, 'subTopic', { topic }, { clientId })
    }

    it('登記之連線不在connChange之在線清單時被移除,在清單內者保留', async function() {
        let tp = t('synthetic')
        let C = await h.connect()
        assert.strictEqual(await subFake(tp, 'fake-F'), 'success')
        assert.strictEqual(await subFake(tp, 'fake-G'), 'success')

        assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'both' }), 'success')
        assert.strictEqual(spy.of('fake-F').length, 1, 'F已登記')
        assert.strictEqual(spy.of('fake-G').length, 1, 'G已登記')

        //只剩G在線: F被移除、G保留(兩者分開計, 錯留F而誤刪G亦須紅燈)
        h.wcs.emit('connChange', ['fake-G'])
        spy.calls.length = 0
        assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'only-G' }), 'success')
        assert.strictEqual(spy.of('fake-F').length, 0, 'F已不在在線清單內,其登記須移除')
        assert.strictEqual(spy.of('fake-G').length, 1, 'G仍在在線清單內,其登記須保留')
        assert.strictEqual(spy.of('fake-G')[0].data.input, 'only-G')

        //全部離線
        h.wcs.emit('connChange', [])
        spy.calls.length = 0
        assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'none' }), 'success')
        assert.deepStrictEqual(spy.calls, [])
    })

    it('connChange之引數非陣列時不拋錯且維持現有登記', async function() {
        let tp = t('bad-connchange')
        let C = await h.connect()
        assert.strictEqual(await subFake(tp, 'fake-G'), 'success')

        for (let v of [undefined, null, 'x', 1, {}]) {
            h.wcs.emit('connChange', v)
        }

        assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'x12' }), 'success')
        assert.strictEqual(spy.of('fake-G').length, 1)
    })

    it('connChange之清單含非字串項時不拋錯,在線連線之登記保留', async function() {
        let tp = t('odd-items')
        let C = await h.connect()
        assert.strictEqual(await subFake(tp, 'fake-G'), 'success')

        h.wcs.emit('connChange', [null, undefined, {}, 1, 'fake-G'])

        assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'x13' }), 'success')
        assert.strictEqual(spy.of('fake-G').length, 1)
    })

    it('某主題之登記全數移除後,該主題之後可再被訂閱與派送', async function() {
        let tp = t('empty-topic')
        let C = await h.connect()
        await subFake(tp, 'fake-F')
        h.wcs.emit('connChange', [])

        assert.strictEqual(await subFake(tp, 'fake-G'), 'success')
        assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'again' }), 'success')
        assert.strictEqual(spy.of('fake-F').length, 0)
        assert.strictEqual(spy.of('fake-G').length, 1)
    })

})
