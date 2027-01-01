//用戶端之取件列: queueChange之監聽者失敗(同步拋錯、Promise被拒絕)時通報並釋放名額, 無監聽者亦不停滯, cb只生效一次, 大量積壓逐筆交付, 排入者為快照
//以用戶端物件自身之serverPush事件(與傳輸層交給監聽者之參數同形)驅動, 不需伺服端
//規格出處: sgud/rule/rulebook.md R7、R12
import assert from 'assert'
import { importClient } from './tools/fakeDbHook.mjs'
import { delay, waitUntil } from './tools/rawClient.mjs'


let SECRET = 'PAYLOAD-SENTINEL-1819'


describe('api-client-queue', function() {
    this.timeout(30000)

    let WRunqwsClient = null
    let un = []
    let onUn = (r) => {
        un.push(r)
    }

    before(async function() {
        WRunqwsClient = await importClient()
    })

    beforeEach(function() {
        un = []
        process.on('unhandledRejection', onUn)
    })

    afterEach(function() {
        process.off('unhandledRejection', onUn)
    })


    //mk, 建立已關閉之用戶端(不連線), error為是否掛error監聽
    let mk = async (opt = {}, error = true) => {
        let wo = new WRunqwsClient({ url: 'ws://127.0.0.1:1', reconnection: false, funLog: () => {}, ...opt })
        let errs = []
        let f = (e) => {
            errs.push(e)
        }
        wo.on('error', f)
        await wo.close()
        errs.length = 0
        if (!error) {
            wo.off('error', f)
        }
        return { wo, errs }
    }

    //push, 收到一筆派送
    let push = (wo, input) => {
        wo.emit('serverPush', { topic: 't', id: `id-${String(input)}`, input, output: null, state: 'ready' }, { mode: 'deliver' })
    }


    describe('監聽者失敗', function() {

        for (let [label, mkThrow] of [
            ['同步拋錯', (err) => () => {
                throw err
            }],
            ['非同步拒絕', (err) => async () => {
                throw err
            }],
        ]) {

            it(`${label}: takeNumLimit為1時釋放名額而交下一筆, 每次失敗以error事件通報一則, 無未處理之拒絕`, async function() {
                let { wo, errs } = await mk({ takeNumLimit: 1 })
                let boom = new Error('boom')
                let got = []
                wo.on('queueChange', (topic, id, input, output, state, cb) => {
                    got.push(input)
                    if (input === 'B') {
                        cb()
                        return undefined
                    }
                    return mkThrow(boom)()
                })
                for (let v of ['A', 'B', 'C', 'D']) {
                    push(wo, v)
                }
                await waitUntil(() => got.length >= 4 && errs.length >= 3)
                await delay(20)

                assert.deepStrictEqual(got, ['A', 'B', 'C', 'D'])
                assert.deepStrictEqual(errs.map((e) => Object.keys(e)), Array(3).fill(['msg', 'err']))
                assert.deepStrictEqual(errs.map((e) => e.msg), Array(3).fill('queueChange listener threw'))
                assert.ok(errs.every((e) => e.err === boom), 'err為監聽者所拋之值')
                assert.deepStrictEqual(un, [])
            })

            it(`${label}於cb之後: 名額只釋放一次, 處理中之筆數不超過takeNumLimit`, async function() {
                let { wo, errs } = await mk({ takeNumLimit: 1 })
                let got = []
                wo.on('queueChange', (topic, id, input, output, state, cb) => {
                    got.push(input)
                    if (input !== 'A') { //A以外者不呼叫cb, 即處理中
                        return undefined
                    }
                    cb()
                    return mkThrow(new Error('late'))()
                })
                for (let v of ['A', 'B', 'C']) {
                    push(wo, v)
                }
                await waitUntil(() => errs.length >= 1)
                await delay(20)

                assert.deepStrictEqual(got, ['A', 'B'], 'B處理中, 不得交付C')
                assert.strictEqual(errs.length, 1)
            })

        }

        it('同步拋錯者中止其後之監聽者, 名額只釋放一次', async function() {
            let { wo, errs } = await mk({ takeNumLimit: 1 })
            let first = []
            let second = []
            wo.on('queueChange', (topic, id, input) => {
                first.push(input)
                if (input === 'A') {
                    throw new Error('boom')
                }
            })
            wo.on('queueChange', (topic, id, input) => {
                second.push(input)
            })
            for (let v of ['A', 'B', 'C']) {
                push(wo, v)
            }
            await delay(20)

            assert.deepStrictEqual([first, second], [['A', 'B'], ['B']])
            assert.strictEqual(errs.length, 1)
        })

        it('error監聽者自身拋錯: 仍釋放名額而交下一筆, 每次各輸出一則含本套件名稱之摘要', async function() {
            let { wo } = await mk({ takeNumLimit: 1 })
            let orig = console.error
            let logs = []
            console.error = (...args) => logs.push(String(args[0]))
            let got = []
            try {
                wo.on('error', () => {
                    throw new Error('in error listener')
                })
                wo.on('queueChange', (topic, id, input) => {
                    got.push(input)
                    throw new Error('boom')
                })
                push(wo, 'A')
                push(wo, 'B')
                await delay(20)
            }
            finally {
                console.error = orig
            }
            assert.deepStrictEqual(got, ['A', 'B'])
            assert.deepStrictEqual(un, [])
            assert.strictEqual(logs.length, 2)
            assert.ok(logs.every((l) => l.includes('w-runq-ws')), JSON.stringify(logs))
        })

        it('無error監聽者: 以opt.funLog輸出本套件之安全摘要, 不含任務內容; 仍釋放名額', async function() {
            let logs = []
            let { wo } = await mk({ takeNumLimit: 1, funLog: (label, safe) => logs.push({ label, safe }) }, false)
            logs.length = 0
            let got = []
            wo.on('queueChange', (topic, id, input) => {
                got.push(input)
                throw new TypeError(`boom ${input}`)
            })
            push(wo, SECRET)
            push(wo, 'B')
            await delay(20)

            assert.deepStrictEqual(got, [SECRET, 'B'])
            assert.strictEqual(logs.length, 2)
            assert.ok(logs.every((l) => l.label.indexOf('w-runq-ws') >= 0 && l.safe.errType === 'TypeError'), JSON.stringify(logs))
            assert.ok(JSON.stringify(logs).indexOf(SECRET) < 0)
        })

        it('無error監聽者且未給funLog: 輸出於console.error, opt.logDetail為true時含錯誤訊息', async function() {
            for (let [logDetail, want] of [[false, false], [true, true]]) {
                let { wo } = await mk({ funLog: undefined, logDetail }, false)
                let logs = []
                let orig = console.error
                console.error = (...args) => {
                    logs.push(args.map((v) => (typeof v === 'string' ? v : JSON.stringify(v, (k, x) => (x instanceof Error ? x.message : x)))).join(' '))
                }
                try {
                    wo.on('queueChange', () => {
                        throw new Error('boom-detail')
                    })
                    push(wo, 'A')
                    await delay(5)
                }
                finally {
                    console.error = orig
                }
                assert.strictEqual(logs.length, 1)
                assert.strictEqual(logs[0].indexOf('boom-detail') >= 0, want, `logDetail=${logDetail}: ${logs[0]}`)
            }
        })

    })


    describe('名額', function() {

        for (let limit of [1, 2]) {

            it(`takeNumLimit為${limit}: 每筆重複呼叫cb三次, 同時處理中之筆數恆不超過${limit}, 全數依序交付`, async function() {
                let { wo } = await mk({ takeNumLimit: limit })
                let now = 0
                let max = 0
                let got = []
                wo.on('queueChange', (topic, id, input, output, state, cb) => {
                    got.push(input)
                    now++
                    max = Math.max(max, now)
                    setTimeout(() => {
                        now--
                        cb()
                        cb()
                        cb()
                    }, 1)
                })
                let all = Array.from({ length: 20 }, (v, i) => i)
                for (let v of all) {
                    push(wo, v)
                }
                await waitUntil(() => got.length >= 20 && now === 0)

                assert.strictEqual(max, limit)
                assert.deepStrictEqual(got, all)
            })

        }

        it('監聽者回傳之Promise完成而未呼叫cb者不釋放名額', async function() {
            let { wo, errs } = await mk({ takeNumLimit: 1 })
            let got = []
            let cbs = []
            wo.on('queueChange', async (topic, id, input, output, state, cb) => {
                got.push(input)
                cbs.push(cb)
            })
            push(wo, 'A')
            push(wo, 'B')
            await delay(20)
            assert.deepStrictEqual(got, ['A'])
            cbs[0]()
            assert.deepStrictEqual(got, ['A', 'B'])
            assert.deepStrictEqual(errs, [])
        })

        it('多個監聽者共用同一個cb: 任一者呼叫即釋放名額, 其餘再呼叫不計', async function() {
            let { wo } = await mk({ takeNumLimit: 1 })
            let first = []
            let cbs = []
            wo.on('queueChange', (topic, id, input) => {
                first.push(input)
            })
            wo.on('queueChange', (topic, id, input, output, state, cb) => {
                cbs.push(cb)
            })
            wo.on('queueChange', (topic, id, input, output, state, cb) => {
                cbs.push(cb)
            })
            for (let v of ['A', 'B', 'C']) {
                push(wo, v)
            }
            cbs[0]()
            assert.deepStrictEqual(first, ['A', 'B'])
            cbs[1]()
            assert.deepStrictEqual(first, ['A', 'B'], 'A之第二次cb不得釋放B之名額')
            cbs[2]()
            assert.deepStrictEqual(first, ['A', 'B', 'C'])
        })

        it('無queueChange監聽者時不停滯: 其間之資料不保留, 其後掛上監聽者照常收到新資料', async function() {
            let { wo, errs } = await mk({ takeNumLimit: 1 })
            push(wo, 'A')
            push(wo, 'B')
            let got = []
            wo.on('queueChange', (topic, id, input, output, state, cb) => {
                got.push(input)
                cb()
            })
            push(wo, 'C')

            assert.deepStrictEqual(got, ['C'])
            assert.deepStrictEqual(errs, [])
        })

        it('積壓2萬筆後以同步cb處理: 全數依序交付, 無一失敗', async function() {
            let { wo, errs } = await mk({ takeNumLimit: 1 })
            let n = 20000
            let bad = 0
            let got = 0
            let hold = null
            wo.on('queueChange', (topic, id, input, output, state, cb) => {
                if (input !== got) {
                    bad++
                }
                got++
                if (hold === null) {
                    hold = cb
                    return
                }
                cb()
            })
            for (let i = 0; i < n; i++) {
                push(wo, i)
            }
            assert.strictEqual(got, 1, '控制組: 首筆處理中, 其餘積壓')
            hold()

            assert.deepStrictEqual([got, bad, errs.length], [n, 0, 0])

            //處理完後照常收下一筆
            push(wo, n)
            assert.strictEqual(got, n + 1)
        })

        //assertOneSlot, 名額為1者: 推2筆只交1筆, cb後才交下一筆, 同一cb再呼叫不多放一筆
        let assertOneSlot = (wo) => {
            let got = []
            let cbs = []
            wo.on('queueChange', (topic, id, input, output, state, cb) => {
                got.push(input)
                cbs.push(cb)
            })
            push(wo, 'x')
            push(wo, 'y')
            push(wo, 'z')
            assert.deepStrictEqual(got, ['x'])
            cbs[0]()
            cbs[0]()
            assert.deepStrictEqual(got, ['x', 'y'])
            cbs[1]()
            assert.deepStrictEqual(got, ['x', 'y', 'z'])
        }

        it('積壓2萬筆後監聽者移除: 積壓者逐筆釋放名額而清空, 堆疊不溢位, 名額數不變', async function() {
            let { wo, errs } = await mk({ takeNumLimit: 1 })
            let n = 20000
            let got = []
            let hold = null
            let f = (topic, id, input, output, state, cb) => {
                got.push(input)
                hold = cb
            }
            wo.on('queueChange', f)
            for (let i = 0; i < n; i++) {
                push(wo, i)
            }
            assert.deepStrictEqual(got, [0], '控制組: 首筆處理中, 其餘積壓')
            wo.off('queueChange', f)
            hold()

            assert.deepStrictEqual([got, errs.length], [[0], 0])
            assertOneSlot(wo)
        })

        it('積壓2萬筆後監聽者每筆同步拋錯: 全數依序交付並各通報一則, 堆疊不溢位, 名額數不變', async function() {
            let { wo, errs } = await mk({ takeNumLimit: 1 })
            let n = 20000
            let got = []
            let hold = null
            let boom = new Error('boom')
            let f = (topic, id, input, output, state, cb) => {
                got.push(input)
                if (hold === null) {
                    hold = cb
                    return
                }
                throw boom
            }
            wo.on('queueChange', f)
            for (let i = 0; i < n; i++) {
                push(wo, i)
            }
            assert.deepStrictEqual(got, [0], '控制組: 首筆處理中, 其餘積壓')
            hold()

            assert.deepStrictEqual(got, Array.from({ length: n }, (v, i) => i))
            assert.strictEqual(errs.length, n - 1)
            assert.ok(errs.every((e) => e.err === boom))
            wo.off('queueChange', f)
            assertOneSlot(wo)
        })

        it('takeNumLimit為0(預設)不限: 不呼叫cb亦逐筆交付', async function() {
            let { wo } = await mk()
            let got = []
            wo.on('queueChange', (topic, id, input) => {
                got.push(input)
            })
            for (let v of ['A', 'B', 'C']) {
                push(wo, v)
            }
            assert.deepStrictEqual(got, ['A', 'B', 'C'])
        })

        it('takeNumLimit之數字字串以其數值生效; 無效者取預設0(不限), 不拋錯', async function() {
            for (let [v, want] of [['2', 2], [2, 2], [-1, 5], ['abc', 5], [1.5, 5], [NaN, 5], [null, 5], [{}, 5], [true, 5]]) {
                let { wo } = await mk({ takeNumLimit: v })
                let got = []
                wo.on('queueChange', (topic, id, input) => {
                    got.push(input)
                })
                for (let i = 0; i < 5; i++) {
                    push(wo, i)
                }
                assert.strictEqual(got.length, want, `takeNumLimit=${JSON.stringify(v)}`)
            }
        })

    })


    describe('排入者為快照', function() {

        for (let limit of [0, 1]) {

            it(`takeNumLimit為${limit}: 使用端於serverPush監聽者內改寫資料, 不影響queueChange(含等候中者)`, async function() {
                let { wo } = await mk({ takeNumLimit: limit })
                let got = []
                let cbs = []
                wo.on('queueChange', (topic, id, input, output, state, cb) => {
                    got.push([topic, id, input.v, input.list, Number(input.bin[0]), state])
                    cbs.push(cb)
                })
                wo.on('serverPush', (data) => {
                    data.topic = 'x'
                    data.id = 'x'
                    data.state = 'x'
                    data.input.v = 'mutated'
                    data.input.list.push(9)
                    data.input.bin[0] = 9n
                })
                for (let v of ['A', 'B']) {
                    wo.emit('serverPush', { topic: 't', id: v, input: { v, list: [1], bin: new BigInt64Array([1n]) }, output: null, state: 'ready' }, { mode: 'deliver' })
                }
                cbs[0]()

                assert.deepStrictEqual(got, [['t', 'A', 'A', [1], 1, 'ready'], ['t', 'B', 'B', [1], 1, 'ready']])
            })

        }

        it('與serverPush之先後: 有名額時queueChange在先, 因名額已滿而等候者在後', async function() {
            let { wo } = await mk({ takeNumLimit: 1 })
            let seq = []
            let cbs = []
            wo.on('serverPush', (data) => {
                seq.push(`serverPush ${data.input}`)
            })
            wo.on('queueChange', (topic, id, input, output, state, cb) => {
                seq.push(`queueChange ${input}`)
                cbs.push(cb)
            })
            push(wo, 'A')
            push(wo, 'B')
            cbs[0]()
            assert.deepStrictEqual(seq, ['queueChange A', 'serverPush A', 'serverPush B', 'queueChange B'])
        })

        it('queueChange監聽者改寫input, 不影響其後之serverPush監聽者', async function() {
            let { wo } = await mk()
            let seen = []
            wo.on('queueChange', (topic, id, input) => {
                input.v = 'mutated'
            })
            wo.on('serverPush', (data) => {
                seen.push(data.input.v)
            })
            wo.emit('serverPush', { topic: 't', id: '1', input: { v: 'A' }, output: null, state: 'ready' }, { mode: 'deliver' })
            assert.deepStrictEqual(seen, ['A'])
        })

    })

})
