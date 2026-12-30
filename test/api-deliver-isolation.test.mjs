//派送不影響寫入結果: 派送位於寫入成功之後、then與catch之外; 任一連線送出失敗(pushTo reject或拋錯)不影響其他連線,不改變pushQueue與modifyQueue之回傳,
//失敗經error事件通報安全摘要(不回顯酬載); 連線外送達上限('server busy')者重送而不丟棄
//規格出處: sgud/rule/rulebook.md R4(派送於寫入成功之後、失敗隔離); 診斷輸出之預設不輸出資料值與永不拋錯
import assert from 'assert'
import { importServer } from './tools/fakeDbHook.mjs'
import { startServer, emitExec, spyPushTo } from './tools/serverHarness.mjs'
import { delay, waitUntil } from './tools/rawClient.mjs'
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

//breakPush, 令派送給這些連線之pushTo以指定值reject(模擬該連線送出失敗), 拋出值之內容含機密字樣
let breakPush = (h, pairs) => {
    let m = new Map(pairs.map(([c, thrown]) => [c.clientId, { thrown }]))
    return spyPushTo(h.wcs, (clientId) => m.has(clientId) ? Promise.reject(m.get(clientId).thrown) : undefined)
}

//catchUnhandled, 收集期間之unhandledRejection(mocha本身亦會使該案失敗, 此處另行斷言以指出原因)
let catchUnhandled = () => {
    let list = []
    let f = (reason) => {
        list.push(reason)
    }
    process.on('unhandledRejection', f)
    return {
        list,
        off: () => {
            process.off('unhandledRejection', f)
        },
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


    describe('一條連線送出失敗', function() {

        for (let pos of ['first', 'last']) {

            it(`${pos === 'first' ? '最先' : '最後'}登記之連線失敗: 其他連線照收,pushQueue仍回success,資料已寫入`, async function() {
                let tp = t(`push-${pos}`)
                let X = await h.connect() //失敗者
                let B = await h.connect()
                let D = await h.connect()
                let C = await h.connect()
                let order = pos === 'first' ? [X, B, D] : [B, D, X]
                for (let c of order) {
                    assert.strictEqual(await c.exec('subTopic', { topic: tp }), 'success')
                }
                let spy = breakPush(h, [[X, new Error(`boom ${SECRET}`)]])
                let n0 = st.rows.length
                let nErr = h.errors.length
                try {
                    let r = await C.exec('pushQueue', { topic: tp, input: SECRET })

                    assert.strictEqual(r, 'success', '寫入成功即回success,派送失敗不得改變回傳')
                    assert.strictEqual(st.rows.length, n0 + 1, '資料已寫入')
                    await h.flush(C, [B, D])
                    assert.strictEqual(recv(B, tp).length, 1, '其他連線照收')
                    assert.strictEqual(recv(D, tp).length, 1, '其他連線照收')
                    assert.strictEqual(recv(X, tp).length, 0)
                }
                finally {
                    spy.restore()
                }

                //error事件: 一則, 固定詞彙加安全摘要, 不含酬載與拋出值之內容
                let es = h.errors.slice(nErr)
                assert.strictEqual(es.length, 1)
                assert.deepStrictEqual(es[0], { msg: 'can not deliver queue', err: { errType: 'Error' } })
                assert.ok(JSON.stringify(h.errors).indexOf(SECRET) < 0, 'error事件不得含酬載或拋出值之內容')
            })

        }

        it('pushTo同步拋錯亦同: 其他連線照收,回傳success,通報一則', async function() {
            let tp = t('sync-throw')
            let X = await h.connect()
            let B = await h.connect()
            let C = await h.connect()
            assert.strictEqual(await X.exec('subTopic', { topic: tp }), 'success')
            assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')
            let spy = spyPushTo(h.wcs, (clientId) => {
                if (clientId === X.clientId) {
                    throw new TypeError(`boom ${SECRET}`)
                }
            })
            let nErr = h.errors.length
            try {
                assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'z' }), 'success')
                await h.flush(C, [B])
            }
            finally {
                spy.restore()
            }
            assert.strictEqual(recv(B, tp).length, 1)
            assert.deepStrictEqual(h.errors.slice(nErr), [{ msg: 'can not deliver queue', err: { errType: 'TypeError' } }])
        })

        it('modifyQueue同: 一條連線失敗不影響其他連線,回傳success,寫入已完成', async function() {
            let tp = t('modify')
            let X = await h.connect()
            let B = await h.connect()
            let C = await h.connect()
            assert.strictEqual(await X.exec('subTopic', { topic: tp }), 'success')
            assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')
            assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'job' }), 'success')
            await h.flush(C, [X, B])
            let id = recv(B, tp)[0].id
            let spy = breakPush(h, [[X, new Error(`boom ${SECRET}`)]])
            let nErr = h.errors.length
            try {
                let r = await C.exec('modifyQueue', { topic: tp, id, input: 'job', output: SECRET, state: 'finish' })

                assert.strictEqual(r, 'success')
                let rows = st.rows.filter((x) => x.id === id)
                assert.strictEqual(rows.length, 1)
                assert.strictEqual(rows[0].state, 'finish', '已寫入')
                await h.flush(C, [B])
            }
            finally {
                spy.restore()
            }
            assert.strictEqual(recv(B, tp).length, 2)
            assert.strictEqual(recv(B, tp)[1].state, 'finish')
            let es = h.errors.slice(nErr)
            assert.deepStrictEqual(es, [{ msg: 'can not deliver queue', err: { errType: 'Error' } }])
            assert.ok(JSON.stringify(h.errors).indexOf(SECRET) < 0)
        })

        it('多條連線皆失敗: 每條各通報一則,回傳仍為success', async function() {
            let tp = t('all-fail')
            let X1 = await h.connect()
            let X2 = await h.connect()
            let C = await h.connect()
            assert.strictEqual(await X1.exec('subTopic', { topic: tp }), 'success')
            assert.strictEqual(await X2.exec('subTopic', { topic: tp }), 'success')
            let spy = breakPush(h, [[X1, new Error('a')], [X2, new TypeError('b')]])
            let nErr = h.errors.length
            try {
                assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'z' }), 'success')
                await waitUntil(() => h.errors.length >= nErr + 2, 5000, 'errors timeout')
            }
            finally {
                spy.restore()
            }

            let es = h.errors.slice(nErr)
            assert.deepStrictEqual(es.map((e) => e.err.errType).sort(), ['Error', 'TypeError'])
            assert.ok(es.every((e) => e.msg === 'can not deliver queue'))
        })

        it('reject非Error值(字串、物件、null)亦只通報類型,不回顯內容', async function() {
            let tp = t('non-error')
            let C = await h.connect()
            let thrownList = [`str ${SECRET}`, { token: SECRET }, null]
            let pairs = []
            for (let thrown of thrownList) {
                let X = await h.connect()
                assert.strictEqual(await X.exec('subTopic', { topic: tp }), 'success')
                pairs.push([X, thrown])
            }
            let spy = breakPush(h, pairs)
            let nErr = h.errors.length
            try {
                assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'z' }), 'success')
                await waitUntil(() => h.errors.length >= nErr + 3, 5000, 'errors timeout')
            }
            finally {
                spy.restore()
            }

            let es = h.errors.slice(nErr)
            assert.deepStrictEqual(es.map((e) => e.err.errType).sort(), ['null', 'object', 'string'])
            assert.ok(JSON.stringify(es).indexOf(SECRET) < 0)
        })

        it('失敗之連線其後仍留在登記表(連線仍在線),恢復後可再收到', async function() {
            let tp = t('recover')
            let X = await h.connect()
            let C = await h.connect()
            assert.strictEqual(await X.exec('subTopic', { topic: tp }), 'success')
            let spy = breakPush(h, [[X, new Error('x')]])
            try {
                assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'lost' }), 'success')
            }
            finally {
                spy.restore()
            }
            assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'back' }), 'success')
            await h.flush(C, [X])

            assert.deepStrictEqual(recv(X, tp).map((d) => d.input), ['back'])
        })

    })


    describe('pushTo之reject有處置', function() {

        it('真實之reject(已斷線之clientId): 通報一則disconnected之類型摘要,不成為未處理之拒絕,回傳success', async function() {
            let tp = t('real-disconnected')
            let C = await h.connect()
            assert.strictEqual(await emitExec(h.wcs, 'subTopic', { topic: tp }, { clientId: 'no-such-connection' }), 'success')
            let un = catchUnhandled()
            let nErr = h.errors.length
            try {
                assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: SECRET }), 'success')
                await waitUntil(() => h.errors.length > nErr, 5000, 'errors timeout')
                await delay(20) //unhandledRejection於微任務佇列清空後之下一輪發出
            }
            finally {
                un.off()
            }
            assert.deepStrictEqual(h.errors.slice(nErr), [{ msg: 'can not deliver queue', err: { errType: 'string' } }])
            assert.deepStrictEqual(un.list, [])
            await emitExec(h.wcs, 'unsubTopic', { topic: tp }, { clientId: 'no-such-connection' })
        })

        it('瞬間超過連線外送上限(server busy)者依序重送,全數送達、順序不變、不通報', async function() {
            let WRunqwsServer = await importServer()
            let h2 = await startServer(WRunqwsServer, { mongoCl: 'deliver-busy', server: { maxInflightPerConn: 1 } })
            try {
                let tp = t('burst')
                let A = await h2.connect()
                assert.strictEqual(await A.exec('subTopic', { topic: tp }), 'success')
                let nBusy = 0
                let spy = spyPushTo(h2.wcs)
                let orig = h2.wcs.pushTo
                let nCall = 0
                h2.wcs.pushTo = (...args) => {
                    //熔斷: 重送失控(遠超過任何合理次數)時停住而不佔住事件迴圈, 使本案以斷言失敗呈現
                    nCall++
                    if (nCall > 5000) {
                        return new Promise(() => {})
                    }
                    let r = orig(...args)
                    r.catch((err) => {
                        if (err === 'server busy') {
                            nBusy++
                        }
                    })
                    return r
                }

                //同一輪內直接發出20筆, 寫入皆先完成而派送接連呼叫, 必超過外送上限1
                let rs = await Promise.all(Array.from({ length: 20 }, (v, i) => emitExec(h2.wcs, 'pushQueue', { topic: tp, input: i }, { clientId: 'x' })))
                assert.deepStrictEqual(rs, Array(20).fill('success'))
                await waitUntil(() => recv(A, tp).length >= 20, 10000, 'burst deliver timeout')

                assert.ok(nBusy > 0, '控制組: 本案確實遇到server busy')
                assert.deepStrictEqual(recv(A, tp).map((d) => d.input), Array.from({ length: 20 }, (v, i) => i), '全數送達且順序不變')
                assert.deepStrictEqual(h2.errors, [])

                //待送列清空後回到直接送出
                spy.calls.length = 0
                assert.strictEqual(await emitExec(h2.wcs, 'pushQueue', { topic: tp, input: 'after' }, { clientId: 'x' }), 'success')
                await waitUntil(() => recv(A, tp).length >= 21, 5000, 'after deliver timeout')
                assert.deepStrictEqual(spy.calls.map((x) => x.data && x.data.input), ['after'], '清空後無其他重送')
            }
            finally {
                await h2.stop()
            }
        })

        it('超過用戶端組裝上限(too many pending)之大筆資料稍後重送,全數送達、順序不變、不通報', async function() {
            let WRunqwsServer = await importServer()
            let h2 = await startServer(WRunqwsServer, { mongoCl: 'deliver-pending', server: { chunkBytes: 16384 } })
            try {
                let tp = t('big-burst')
                let A = await h2.connect({ maxPendingPerConn: 1 }) //用戶端同時只能組裝1則多片訊息
                assert.strictEqual(await A.exec('subTopic', { topic: tp }), 'success')
                let nPending = 0
                let spy = spyPushTo(h2.wcs)
                let orig = h2.wcs.pushTo
                h2.wcs.pushTo = (...args) => {
                    let r = orig(...args)
                    r.catch((err) => {
                        if (err === 'too many pending') {
                            nPending++
                        }
                    })
                    return r
                }

                //同一輪內直接發出8筆各約100KB(chunkBytes為16384, 每筆多片), 派送接連呼叫, 超過用戶端組裝上限1
                let inputs = Array.from({ length: 8 }, (v, i) => `${i}:${'x'.repeat(100000)}`)
                let rs = await Promise.all(inputs.map((input) => emitExec(h2.wcs, 'pushQueue', { topic: tp, input }, { clientId: 'x' })))
                assert.deepStrictEqual(rs, Array(8).fill('success'))
                await waitUntil(() => recv(A, tp).length >= 8, 10000, 'big burst deliver timeout')

                assert.ok(nPending > 0, '控制組: 本案確實遇到too many pending')
                assert.deepStrictEqual(recv(A, tp).map((d) => d.input.split(':')[0]), inputs.map((v, i) => String(i)), '全數送達且順序不變')
                assert.ok(recv(A, tp).every((d, i) => d.input === inputs[i]), '內容完整')
                assert.deepStrictEqual(h2.errors, [])
                spy.restore()
            }
            finally {
                await h2.stop()
            }
        })

        it('持續暫拒時重送間隔逐次加倍(不以固定短間隔反覆送出),放行後照常送達', async function() {
            let tp = t('busy-backoff')
            let B = await h.connect()
            assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')

            let release = false
            let spy = spyPushTo(h.wcs, (clientId) => {
                return clientId === B.clientId && !release ? Promise.reject('server busy') : undefined
            })
            try {
                assert.strictEqual(await emitExec(h.wcs, 'pushQueue', { topic: tp, input: 'v' }, { clientId: 'x' }), 'success')
                await delay(700) //間隔本身即規格: 20毫秒起加倍, 700毫秒內送出約7次; 固定20毫秒以下者遠多於10次
                let n = spy.of(B.clientId).length
                assert.ok(n >= 4 && n <= 10, `700毫秒內之送出次數應隨退避遞減, 實際${n}`)
                release = true
                await waitUntil(() => recv(B, tp).length >= 1, 5000, 'deliver timeout')
            }
            finally {
                spy.restore()
            }
        })

        it('重送期間後到之資料排在待送者之後,不超車', async function() {
            let tp = t('busy-then-newer')
            let B = await h.connect()
            let C = await h.connect()
            assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')

            //第一筆持續回server busy直到放行; 放行前送第二筆(伺服端回覆前已呼叫派送)
            let release = false
            let spy = spyPushTo(h.wcs, (clientId, data) => {
                return clientId === B.clientId && data.input === 'first' && !release ? Promise.reject('server busy') : undefined
            })
            let nErr = h.errors.length
            try {
                assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'first' }), 'success')
                await waitUntil(() => spy.of(B.clientId).length >= 2, 5000, 'retry timeout')
                assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'second' }), 'success')
                release = true
                await waitUntil(() => recv(B, tp).length >= 2, 5000, 'deliver timeout')
            }
            finally {
                spy.restore()
            }
            assert.deepStrictEqual(recv(B, tp).map((d) => d.input), ['first', 'second'])
            assert.deepStrictEqual(h.errors.slice(nErr), [])
        })

        it('同一批遭拒者併入同一待送列,順序不變', async function() {
            let tp = t('busy-same-batch')
            let B = await h.connect()
            assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')

            //第一筆持續回server busy直到放行, 第二筆只在首次回server busy
            let release = false
            let nSecond = 0
            let nFirst = 0
            let spy = spyPushTo(h.wcs, (clientId, data) => {
                if (clientId !== B.clientId) {
                    return undefined
                }
                if (data.input === 'first') {
                    nFirst++
                    return release ? undefined : Promise.reject('server busy')
                }
                nSecond++
                return nSecond === 1 ? Promise.reject('server busy') : undefined
            })
            try {
                let rs = await Promise.all(['first', 'second'].map((input) => emitExec(h.wcs, 'pushQueue', { topic: tp, input }, { clientId: 'x' })))
                assert.deepStrictEqual(rs, ['success', 'success'])
                await waitUntil(() => nFirst >= 4, 5000, 'retry timeout') //第二筆若另成一列, 此時早已重送
                release = true
                await waitUntil(() => recv(B, tp).length >= 2, 5000, 'deliver timeout')
            }
            finally {
                spy.restore()
            }
            assert.deepStrictEqual(recv(B, tp).map((d) => d.input), ['first', 'second'])
        })

        it('重送期間之非busy失敗只通報並略過該筆,其後者照送', async function() {
            let tp = t('busy-then-fail')
            let B = await h.connect()
            let C = await h.connect()
            assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')

            //第1次對B回server busy(進入待送列), 第2次(重送同一筆)回其他錯誤, 其後交給原函數
            let n = 0
            let spy = spyPushTo(h.wcs, (clientId) => {
                if (clientId !== B.clientId) {
                    return undefined
                }
                n++
                if (n === 1) {
                    return Promise.reject('server busy')
                }
                if (n === 2) {
                    return Promise.reject(new RangeError(SECRET))
                }
                return undefined
            })
            let nErr = h.errors.length
            try {
                assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'first' }), 'success')
                assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'second' }), 'success')
                await waitUntil(() => recv(B, tp).some((d) => d.input === 'second'), 5000, 'second deliver timeout')
            }
            finally {
                spy.restore()
            }
            assert.deepStrictEqual(recv(B, tp).map((d) => d.input), ['second'])
            assert.deepStrictEqual(h.errors.slice(nErr), [{ msg: 'can not deliver queue', err: { errType: 'RangeError' } }])
        })

        it('重送期間連線關閉: 該筆以disconnected通報後結束,不持續重送', async function() {
            let tp = t('busy-then-gone')
            let B = await h.connect()
            let C = await h.connect()
            assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')
            let gone = false
            let spy = spyPushTo(h.wcs, (clientId) => {
                return clientId === B.clientId && !gone ? Promise.reject('server busy') : undefined
            })
            let nErr = h.errors.length
            try {
                assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'stuck' }), 'success')
                await waitUntil(() => spy.of(B.clientId).length >= 2, 5000, 'retry timeout')
                await B.close()
                await h.waitGone(B)
                gone = true //其後之重送交給原函數: 真實之'disconnected'
                await waitUntil(() => h.errors.length > nErr, 5000, 'errors timeout')
                let n1 = spy.of(B.clientId).length
                await delay(100)
                assert.strictEqual(spy.of(B.clientId).length, n1, '通報後不得再重送')
            }
            finally {
                spy.restore()
            }
            assert.deepStrictEqual(h.errors.slice(nErr), [{ msg: 'can not deliver queue', err: { errType: 'string' } }])
        })

        it('多筆待重送時連線關閉: 每筆皆以disconnected通報, 通報後不再重送', async function() {
            let tp = t('busy-many-then-gone')
            let B = await h.connect()
            let C = await h.connect()
            assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')
            let gone = false
            let spy = spyPushTo(h.wcs, (clientId) => {
                return clientId === B.clientId && !gone ? Promise.reject('server busy') : undefined
            })
            let inputs = ['p1', 'p2', 'p3', 'p4']
            let nErr = h.errors.length
            try {
                for (let input of inputs) {
                    assert.strictEqual(await C.exec('pushQueue', { topic: tp, input }), 'success')
                }
                await waitUntil(() => spy.of(B.clientId).length >= 2, 5000, 'retry timeout')
                //控制組: 只有首筆被送出(含重送), 其後3筆皆在待送列中, 尚未送出
                assert.deepStrictEqual([...new Set(spy.of(B.clientId).map((x) => x.data.input))], ['p1'])
                await B.close()
                await h.waitGone(B)
                gone = true //其後之重送交給原函數: 真實之'disconnected'
                //逾時不在此拋, 由下列斷言指出通報筆數
                await waitUntil(() => h.errors.length >= nErr + inputs.length, 5000).catch(() => {})
                assert.strictEqual(h.errors.length - nErr, inputs.length, '通報筆數須等於待送筆數')
                let n1 = spy.of(B.clientId).length
                await delay(100)
                assert.strictEqual(spy.of(B.clientId).length, n1, '通報後不得再重送')
            }
            finally {
                spy.restore()
            }
            assert.deepStrictEqual(h.errors.slice(nErr), Array(inputs.length).fill({ msg: 'can not deliver queue', err: { errType: 'string' } }))
        })

    })


    describe('error事件之監聽者拋錯', function() {

        it('error監聽者拋錯不影響派送與回傳,輸出之摘要不含酬載', async function() {
            let tp = t('error-listener-throws')
            let X = await h.connect()
            let B = await h.connect()
            let C = await h.connect()
            assert.strictEqual(await X.exec('subTopic', { topic: tp }), 'success')
            assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')
            let spy = breakPush(h, [[X, new Error(`boom ${SECRET}`)]])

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
                await waitUntil(() => logs.length >= 1, 5000, 'log timeout')
            }
            finally {
                h.wcs.off('error', thrower)
                console.error = orig
                spy.restore()
            }

            assert.strictEqual(r, 'success')
            await h.flush(C, [B])
            assert.strictEqual(recv(B, tp).length, 1)
            assert.ok(logs.length >= 1, '拋錯之監聽者由安全出口輸出摘要')
            assert.ok(JSON.stringify(logs).indexOf(SECRET) < 0, '輸出不含酬載與拋出值')
            assert.ok(logs.some((a) => typeof a[0] === 'string' && a[0].indexOf('[wsemi w-runq-ws]') === 0), '輸出之label須帶本套件之tag(w-runq-ws), 以辨識來源')
        })

    })


    describe('寫入失敗', function() {

        it('pushQueue寫入失敗回{ err }且不派送', async function() {
            let tp = t('insert-fails')
            let B = await h.connect()
            let C = await h.connect()
            assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')
            st.failNext.insert = new Error('db down')
            let nErr = h.errors.length
            let n0 = st.rows.length

            let r = await C.exec('pushQueue', { topic: tp, input: 'x' })

            assert.deepStrictEqual(r, { err: 'can not push queue' }, '回{ err }(以resolve回傳, 非reject)')
            assert.strictEqual(st.rows.length, n0)
            await h.flush(C, [B])
            assert.strictEqual(recv(B, tp).length, 0, '寫入失敗不得派送')
            assert.deepStrictEqual(h.errors.slice(nErr).map((e) => e.msg), ['can not push queue'], '只通報寫入失敗, 無派送失敗')
        })

        it('modifyQueue寫入失敗回{ err }且不派送', async function() {
            let tp = t('save-fails')
            let B = await h.connect()
            let C = await h.connect()
            assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')
            st.rows.push({ topic: tp, id: 'save-fails-id', input: 'x', output: null, state: 'ready' })
            st.failNext.save = new Error('db down')

            let r = await C.exec('modifyQueue', { topic: tp, id: 'save-fails-id', input: 'x', output: 'y', state: 'finish' })

            assert.deepStrictEqual(r, { err: 'can not modify queue' })
            await h.flush(C, [B])
            assert.strictEqual(recv(B, tp).length, 0)
        })

        it('寫入失敗之後下一次寫入成功仍可派送(失敗不殘留狀態)', async function() {
            let tp = t('after-fail')
            let B = await h.connect()
            let C = await h.connect()
            assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')
            st.failNext.insert = new Error('db down')
            assert.deepStrictEqual(await C.exec('pushQueue', { topic: tp, input: 'bad' }), { err: 'can not push queue' })

            assert.strictEqual(await C.exec('pushQueue', { topic: tp, input: 'good' }), 'success')
            await h.flush(C, [B])

            assert.deepStrictEqual(recv(B, tp).map((d) => d.input), ['good'])
        })

        it('modifyQueue缺id回id之固定詞彙且不派送(R9)', async function() {
            let tp = t('no-id')
            let B = await h.connect()
            let C = await h.connect()
            assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')

            assert.deepStrictEqual(await C.exec('modifyQueue', { topic: tp, input: 'x', state: 'finish' }), { err: 'invalid id: must be a non-empty string' })
            await h.flush(C, [B])

            assert.strictEqual(recv(B, tp).length, 0)
        })

    })


    describe('每個請求恰落定一次', function() {

        //countSettle, 直接驅動execute並計pm之落定次數; 首次落定後再等一輪事件迴圈, 讓任何多餘之呼叫得以發生
        let countSettle = async (func, input) => {
            let n = { resolve: 0, reject: 0 }
            let done = new Promise((resolve) => {
                h.wcs.emit('execute', func, input, {
                    resolve: () => {
                        n.resolve++
                        resolve()
                    },
                    reject: () => {
                        n.reject++
                        resolve()
                    },
                }, { clientId: 'count' })
            })
            await done
            await new Promise(setImmediate)
            return n
        }

        it('各func與寫入失敗、派送失敗各路徑皆以resolve落定恰一次', async function() {
            let tp = t('settle-once')
            let B = await h.connect()
            assert.strictEqual(await B.exec('subTopic', { topic: tp }), 'success')
            let spy = breakPush(h, [[B, new Error('boom')]]) //派送失敗路徑
            st.rows.push({ topic: tp, id: 'x', input: 'job', output: null, state: 'ready' }) //modifyQueue之寫入與派送路徑須有既有紀錄
            try {
                let one = { resolve: 1, reject: 0 }
                let cases = [
                    ['pushQueue', { topic: tp, input: 'job' }],
                    ['modifyQueue', { topic: tp, id: 'x', input: 'job', output: 'o', state: 'finish' }],
                    ['modifyQueue', { topic: tp, id: 'nope', state: 'finish' }],
                    ['modifyQueue', { topic: 'other', id: 'x', state: 'finish' }],
                    ['modifyQueue', { topic: tp, id: 'x' }],
                    ['modifyQueue', { topic: tp, input: 'x' }],
                    ['subTopic', { topic: tp }],
                    ['unsubTopic', { topic: tp }],
                    ['delQueueByTopic', { topic: tp }],
                    ['delQueueByID', { id: 'x' }],
                    ['delQueueByID', {}],
                    ['delQueueByIDs', { ids: ['x'] }],
                    ['delQueueByMatches', { find: { id: 'x' } }],
                    ['getQueueByTopic', { topic: tp }],
                    ['getQueueByID', { id: 'x' }],
                    ['getQueueByID', {}],
                    ['getQueueByIDs', { ids: ['x'] }],
                    ['getQueueByMatches', { find: { id: 'x' } }],
                ]
                for (let func of ['pushQueue', 'modifyQueue', 'subTopic', 'unsubTopic', 'delQueueByTopic']) {
                    cases.push([func, { topic: '' }])
                }
                for (let [func, input] of cases) {
                    assert.deepStrictEqual(await countSettle(func, input), one, func)
                }
                st.rows.push({ topic: tp, id: 'x', input: 'job', output: null, state: 'ready' })
                for (let [name, func] of [['insert', 'pushQueue'], ['save', 'modifyQueue'], ['select', 'modifyQueue'], ['delAll', 'delQueueByTopic'], ['select', 'getQueueByTopic']]) {
                    st.failNext[name] = new Error('db down')
                    assert.deepStrictEqual(await countSettle(func, { topic: tp, id: 'x', state: 'finish' }), one, `${func}(db ${name} fail)`)
                    assert.ok(!(name in st.failNext), `${func}: 注入之${name}失敗須已被使用`)
                }
            }
            finally {
                spy.restore()
            }
        })

        it('非本套件之func不落定(留給使用端自掛之execute監聽)', async function() {
            let got = []
            let user = (func, input, pm, ctx) => {
                if (func === 'add') {
                    got.push(ctx.clientId)
                    pm.resolve(input.a + input.b)
                }
            }
            h.wcs.on('execute', user)
            let C = await h.connect()
            try {
                assert.strictEqual(await C.exec('add', { a: 1, b: 2 }), 3)
                assert.deepStrictEqual(got, [C.clientId])
            }
            finally {
                h.wcs.off('execute', user)
            }
        })

    })

})
