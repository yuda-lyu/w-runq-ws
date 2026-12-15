//派送不影響寫入結果: 派送位於寫入成功之後、then與catch之外; 任一連線送出失敗不影響其他連線,不改變pushQueue與modifyQueue之回傳,失敗經error事件通報安全摘要(不回顯酬載)
//規格出處: sgud/rule/rulebook.md R4(派送於寫入成功之後、失敗隔離); 診斷輸出之預設不輸出資料值與永不拋錯
import assert from 'assert'
import { importServer } from './tools/fakeDbHook.mjs'
import { startServer } from './tools/serverHarness.mjs'
import { getStore } from './tools/fakeWorm.mjs'


let SECRET = 'SECRET-SENTINEL-6620'

let seq = 0
let t = (name) => {
    seq++
    return `${name}-${seq}`
}

let recv = (c, topic) => {
    return c.deliveries.filter((d) => d && d.topic === topic)
}

//breakSend, 令該連線之send拋錯(模擬連線底層送出失敗), 拋出值之內容含機密字樣
let breakSend = (c, thrown) => {
    c.serverSocket.send = () => {
        throw thrown
    }
}


describe('api-deliver-isolation', function() {

    let h = null
    let st = null

    before(async function() {
        let WRunqwsServer = await importServer()
        h = await startServer(WRunqwsServer, { mongoCl: 'deliver-isolation' })
        st = getStore('mongodb://fake', 'wrunqws_test', 'deliver-isolation')
    })

    after(async function() {
        await h.stop()
    })


    describe('一條連線送出拋錯', function() {

        for (let pos of ['first', 'last']) {

            it(`${pos === 'first' ? '最先' : '最後'}登記之連線拋錯: 其他連線照收,pushQueue仍回success,資料已寫入`, async function() {
                let tp = t(`push-${pos}`)
                let X = await h.connect() //拋錯者
                let B = await h.connect()
                let D = await h.connect()
                let C = await h.connect()
                let order = pos === 'first' ? [X, B, D] : [B, D, X]
                for (let c of order) {
                    await c.exec('subTopic', { topic: tp })
                }
                breakSend(X, new Error(`boom ${SECRET}`))
                let n0 = st.rows.length
                let nErr = h.errors.length

                let r = await C.exec('pushQueue', { topic: tp, input: SECRET })

                assert.strictEqual(r, 'success', '寫入成功即回success,派送失敗不得改變回傳')
                assert.strictEqual(st.rows.length, n0 + 1, '資料已寫入')
                await h.flush(C, [B, D])
                assert.strictEqual(recv(B, tp).length, 1, '其他連線照收')
                assert.strictEqual(recv(D, tp).length, 1, '其他連線照收')
                assert.strictEqual(recv(X, tp).length, 0)

                //error事件: 一則, 固定詞彙加安全摘要, 不含酬載與拋出值之內容
                let es = h.errors.slice(nErr)
                assert.strictEqual(es.length, 1)
                assert.deepStrictEqual(es[0], { msg: 'can not deliver queue', err: { errType: 'Error' } })
                assert.ok(JSON.stringify(h.errors).indexOf(SECRET) < 0, 'error事件不得含酬載或拋出值之內容')
            })

        }

        it('modifyQueue同: 一條連線拋錯不影響其他連線,回傳success,寫入已完成', async function() {
            let tp = t('modify')
            let X = await h.connect()
            let B = await h.connect()
            let C = await h.connect()
            await X.exec('subTopic', { topic: tp })
            await B.exec('subTopic', { topic: tp })
            await C.exec('pushQueue', { topic: tp, input: 'job' })
            await h.flush(C, [X, B])
            let id = recv(B, tp)[0].id
            breakSend(X, new Error(`boom ${SECRET}`))
            let nErr = h.errors.length

            let r = await C.exec('modifyQueue', { topic: tp, id, input: 'job', output: SECRET, state: 'finish' })

            assert.strictEqual(r, 'success')
            let rows = st.rows.filter((x) => x.id === id)
            assert.strictEqual(rows.length, 1)
            assert.strictEqual(rows[0].state, 'finish', '已寫入')
            await h.flush(C, [B])
            assert.strictEqual(recv(B, tp).length, 2)
            assert.strictEqual(recv(B, tp)[1].state, 'finish')
            let es = h.errors.slice(nErr)
            assert.deepStrictEqual(es, [{ msg: 'can not deliver queue', err: { errType: 'Error' } }])
            assert.ok(JSON.stringify(h.errors).indexOf(SECRET) < 0)
        })

        it('多條連線皆拋錯: 每條各通報一則,回傳仍為success', async function() {
            let tp = t('all-fail')
            let X1 = await h.connect()
            let X2 = await h.connect()
            let C = await h.connect()
            await X1.exec('subTopic', { topic: tp })
            await X2.exec('subTopic', { topic: tp })
            breakSend(X1, new Error('a'))
            breakSend(X2, new TypeError('b'))
            let nErr = h.errors.length

            assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'z' }), 'success')

            let es = h.errors.slice(nErr)
            assert.deepStrictEqual(es.map((e) => e.err.errType).sort(), ['Error', 'TypeError'])
            assert.ok(es.every((e) => e.msg === 'can not deliver queue'))
        })

        it('拋出非Error值(字串、物件、null)亦只通報類型,不回顯內容', async function() {
            let tp = t('non-error')
            let C = await h.connect()
            let thrownList = [`str ${SECRET}`, { token: SECRET }, null]
            let xs = []
            for (let thrown of thrownList) {
                let X = await h.connect()
                await X.exec('subTopic', { topic: tp })
                breakSend(X, thrown)
                xs.push(X)
            }
            let nErr = h.errors.length

            assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'z' }), 'success')

            let es = h.errors.slice(nErr)
            assert.deepStrictEqual(es.map((e) => e.err.errType).sort(), ['null', 'object', 'string'])
            assert.ok(JSON.stringify(es).indexOf(SECRET) < 0)
        })

        it('拋錯之連線其後仍留在登記表(連線仍在線),恢復後可再收到', async function() {
            let tp = t('recover')
            let X = await h.connect()
            let C = await h.connect()
            await X.exec('subTopic', { topic: tp })
            let sendOrig = X.serverSocket.send
            breakSend(X, new Error('x'))
            await C.exec('pushQueue', { topic: tp, input: 'lost' })

            X.serverSocket.send = sendOrig
            await C.exec('pushQueue', { topic: tp, input: 'back' })
            await h.flush(C, [X])

            assert.deepStrictEqual(recv(X, tp).map((d) => d.input), ['back'])
        })

    })


    describe('error事件之監聽者拋錯', function() {

        it('error監聽者拋錯不影響派送與回傳,輸出之摘要不含酬載', async function() {
            let tp = t('error-listener-throws')
            let X = await h.connect()
            let B = await h.connect()
            let C = await h.connect()
            await X.exec('subTopic', { topic: tp })
            await B.exec('subTopic', { topic: tp })
            breakSend(X, new Error(`boom ${SECRET}`))

            let thrower = () => {
                throw new Error(`listener ${SECRET}`)
            }
            let logs = []
            let orig = console.error
            console.error = (...args) => {
                logs.push(args)
            }
            h.wcs.on('error', thrower)
            let r
            try {
                r = await C.exec('pushQueue', { topic: tp, input: SECRET })
            }
            finally {
                h.wcs.off('error', thrower)
                console.error = orig
            }

            assert.strictEqual(r, 'success')
            await h.flush(C, [B])
            assert.strictEqual(recv(B, tp).length, 1)
            assert.ok(logs.length >= 1, '拋錯之監聽者由安全出口輸出摘要')
            assert.ok(JSON.stringify(logs).indexOf(SECRET) < 0, '輸出不含酬載與拋出值')
            assert.ok(logs.some((a) => typeof a[0] === 'string' && a[0].indexOf('[wsemi w-runqws]') === 0), '輸出之label須帶本套件之tag(w-runqws), 以辨識來源')
        })

    })


    describe('寫入失敗', function() {

        it('pushQueue寫入失敗回{ err }且不派送', async function() {
            let tp = t('insert-fails')
            let B = await h.connect()
            let C = await h.connect()
            await B.exec('subTopic', { topic: tp })
            st.failNext.insert = new Error('db down')
            let nErr = h.errors.length
            let n0 = st.rows.length

            let r = await C.exec('pushQueue', { topic: tp, input: 'x' })

            assert.ok(r && typeof r === 'object' && 'err' in r, '回{ err }')
            assert.strictEqual(st.rows.length, n0)
            await h.flush(C, [B])
            assert.strictEqual(recv(B, tp).length, 0, '寫入失敗不得派送')
            assert.strictEqual(h.errors.length, nErr)
        })

        it('modifyQueue寫入失敗回{ err }且不派送', async function() {
            let tp = t('save-fails')
            let B = await h.connect()
            let C = await h.connect()
            await B.exec('subTopic', { topic: tp })
            st.failNext.save = new Error('db down')

            let r = await C.exec('modifyQueue', { topic: tp, id: 'some-id', input: 'x', output: 'y', state: 'finish' })

            assert.ok(r && typeof r === 'object' && 'err' in r)
            await h.flush(C, [B])
            assert.strictEqual(recv(B, tp).length, 0)
        })

        it('寫入失敗之後下一次寫入成功仍可派送(失敗不殘留狀態)', async function() {
            let tp = t('after-fail')
            let B = await h.connect()
            let C = await h.connect()
            await B.exec('subTopic', { topic: tp })
            st.failNext.insert = new Error('db down')
            await C.exec('pushQueue', { topic: tp, input: 'bad' })

            assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'good' }), 'success')
            await h.flush(C, [B])

            assert.deepStrictEqual(recv(B, tp).map((d) => d.input), ['good'])
        })

        it('modifyQueue缺id仍回can not find id且不派送(行為不變)', async function() {
            let tp = t('no-id')
            let B = await h.connect()
            let C = await h.connect()
            await B.exec('subTopic', { topic: tp })

            assert.deepStrictEqual(await C.exec('modifyQueue', { topic: tp, input: 'x', state: 'finish' }), { err: 'can not find id' })
            await h.flush(C, [B])

            assert.strictEqual(recv(B, tp).length, 0)
        })

    })


    describe('每個請求恰回覆一次', function() {

        //同一連線上之訊息依序抵達: 重複之回覆必先於其後之哨兵派送到達, 故flush之後dupReplies即為定值
        it('五個含topic之func與寫入失敗、派送失敗各路徑皆只回覆一次(不重複呼叫callback)', async function() {
            let tp = t('reply-once')
            let X = await h.connect() //其send拋錯, 令派送失敗路徑被走到
            let B = await h.connect()
            let C = await h.connect()
            await X.exec('subTopic', { topic: tp })
            assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')
            assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success') //冪等之重複訂閱
            breakSend(X, new Error('boom'))

            //成功路徑(含派送失敗)
            assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'job' }), 'success')
            await h.flush(C, [B])
            let id = recv(B, tp)[0].id
            assert.strictEqual(await C.exec('modifyQueue', { topic: tp, id, input: 'job', output: 'o', state: 'finish' }), 'success')

            //失敗路徑: 缺id、寫入失敗、無效topic
            assert.deepStrictEqual(await C.exec('modifyQueue', { topic: tp, input: 'x' }), { err: 'can not find id' })
            st.failNext.insert = new Error('db down')
            assert.ok('err' in await C.exec('pushQueue', { topic: tp, input: 'bad' }))
            st.failNext.save = new Error('db down')
            assert.ok('err' in await C.exec('modifyQueue', { topic: tp, id, input: 'x', output: 'y', state: 'finish' }))
            for (let func of ['pushQueue', 'modifyQueue', 'subTopic', 'unsubTopic', 'delQueueByTopic']) {
                assert.deepStrictEqual(await C.exec(func, { topic: '' }), { err: 'invalid topic: must be a non-empty string' })
            }

            //退訂與刪除
            assert.strictEqual(await B.exec('unsubTopic', { topic: tp }), 'success')
            assert.strictEqual(await B.exec('unsubTopic', { topic: tp }), 'success')
            assert.strictEqual(await C.exec('delQueueByTopic', { topic: tp }), 'success')

            await h.flush(C, [B])
            assert.strictEqual(C.dupReplies, 0, '發出請求之連線不得收到重複之回覆')
            assert.strictEqual(B.dupReplies, 0)
        })

    })

})
