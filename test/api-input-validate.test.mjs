//用戶端傳入之條件值: id、ids、find、state、查詢類之topic只收規格之形態, 不合者回固定詞彙之{ err }(不回顯值), 不呼叫資料庫、不派送;
//字串含NUL或孤立代理碼元者, 收與不收與資料庫層之條件檢核(cvOrmFind)一致
//modifyQueue以資料庫中之紀錄為準(紀錄須存在、主題須相符, 派送之主題與input取自紀錄)
//規格出處: sgud/rule/rulebook.md R3、R9、R10
import assert from 'assert'
import cvOrmFind from 'wsemi/src/cvOrmFind.mjs'
import { importServer } from './tools/fakeDbHook.mjs'
import { startServer, emitExec } from './tools/serverHarness.mjs'
import { getStore } from './tools/fakeWorm.mjs'


let SENT = 'VALUE-SENTINEL-1273'

let ERR_TOPIC = { err: 'invalid topic: must be a non-empty string' }
let ERR_ID = { err: 'invalid id: must be a non-empty string' }
let ERR_IDS = { err: 'invalid ids: must be an array of non-empty strings' }
let ERR_FIND_OBJ = { err: 'invalid find: must be a plain object' }
let ERR_FIND_EMPTY = { err: 'invalid find: must have at least one key' }
let ERR_FIND_KEY = { err: 'invalid find: keys must be queue fields' }
let ERR_FIND_VALUE = { err: 'invalid find: values must be string, number, boolean or null' }
let ERR_STATE = { err: 'invalid state: must be a non-empty string' }
let ERR_CHAR = (name) => ({ err: `invalid ${name}: must not contain NUL or lone surrogates` })
let ERR_FIND_CHAR = { err: 'invalid find: values must not contain NUL or lone surrogates' }
let ERR_NOT_FOUND = { err: 'can not find id' }
let ERR_MISMATCH = { err: 'topic does not match id' }

//佇列資料之欄位(pushQueue寫入者), 即find可用之鍵
let FIND_KEYS = ['topic', 'id', 'input', 'output', 'transData', 'timeStart', 'timeExp', 'timeTakeStart', 'timeTakeExp', 'state']

//非字串或空字串之形態(undefined以省略該鍵表示); 供id、ids整體、topic
let BAD_SCALARS = [
    ['缺', undefined],
    ['null', null],
    ['數字0', 0],
    ['數字1', 1],
    ['true', true],
    ['false', false],
    ['空陣列', []],
    ['字串陣列', [SENT]],
    ['空物件', {}],
    ['一般物件', { a: SENT }],
    ['$ne運算子', { $ne: null }],
    ['$gt運算子', { $gt: '' }],
    ['$in運算子', { $in: [SENT] }],
    ['$regex運算子', { $regex: SENT }],
    ['空字串', ''],
]

//字串之內容形態, 每列[說明, 值]; 是否收取以cvOrmFind之實際行為為準
let STRS = [
    ['一般', 'abc'],
    ['純空白', '   '],
    ['定位與換行', 'a\tb\nc'],
    ['控制字元U+0001', 'a\u0001b'],
    ['U+FFFD', '\uFFFD'],
    ['U+FFFF', '\uFFFF'],
    ['成對代理', 'a\uD83D\uDE00b'],
    ['開頭為$', '$ne'],
    ['只有NUL', '\u0000'],
    ['NUL在開頭', `\u0000${SENT}`],
    ['NUL在中間', `${SENT}\u0000b`],
    ['NUL在結尾', `${SENT}\u0000`],
    ['孤立高代理在結尾', `${SENT}\uD800`],
    ['孤立高代理在中間', `${SENT}\uD83Dx`],
    ['孤立低代理在開頭', `\uDC00${SENT}`],
    ['代理順序顛倒', `${SENT}\uDE00\uD83D`],
    ['成對之後另有孤立者', `\uD83D\uDE00\uDE00${SENT}`],
]

//isOrmGood, 資料庫層之條件檢核是否收取該字串
let isOrmGood = (v) => {
    try {
        cvOrmFind({ topic: v })
        return true
    }
    catch (err) {
        return false
    }
}

//ids非陣列(空陣列為合法之無作為, 另案)
let BAD_IDS = [
    ...BAD_SCALARS.filter(([label]) => label !== '空陣列' && label !== '字串陣列'),
    ['非空字串', SENT],
    ['以序號為鍵之物件', { 0: SENT }],
    ['元素為null', [null]],
    ['元素為數字', [1]],
    ['元素為布林', [true]],
    ['元素為空字串', ['']],
    ['元素為物件', [{}]],
    ['元素為$ne', [{ $ne: null }]],
    ['元素為陣列', [[SENT]]],
    ['首位合格而次位$gt', ['q1', { $gt: '' }]],
    ['首位合格而次位空字串', ['q1', '']],
    ['末位null', ['q1', 'q3', null]],
]

//find各類之無效形態, 每列[說明, 值, 期望]
let BAD_FINDS = [
    ['缺', undefined, ERR_FIND_OBJ],
    ['null', null, ERR_FIND_OBJ],
    ['數字', 5, ERR_FIND_OBJ],
    ['布林', true, ERR_FIND_OBJ],
    ['字串', SENT, ERR_FIND_OBJ],
    ['空字串', '', ERR_FIND_OBJ],
    ['純空白', '   ', ERR_FIND_OBJ],
    ['空陣列', [], ERR_FIND_OBJ],
    ['條件陣列', [{ id: SENT }], ERR_FIND_OBJ],
    ['空物件', {}, ERR_FIND_EMPTY],
    ['鍵$ne', { $ne: null }, ERR_FIND_KEY],
    ['鍵$where', { $where: '1' }, ERR_FIND_KEY],
    ['鍵$or', { $or: [{ id: 'q1' }] }, ERR_FIND_KEY],
    ['鍵$and', { $and: [{ id: 'q1' }] }, ERR_FIND_KEY],
    ['白名單外鍵', { xx: SENT }, ERR_FIND_KEY],
    ['鍵_id', { _id: SENT }, ERR_FIND_KEY],
    ['點路徑鍵', { 'transData.a': SENT }, ERR_FIND_KEY],
    ['鍵constructor', { constructor: SENT }, ERR_FIND_KEY],
    ['合格鍵與白名單外鍵並存', { id: 'q1', xx: 1 }, ERR_FIND_KEY],
    ['值$ne', { id: { $ne: null } }, ERR_FIND_VALUE],
    ['值$gt', { id: { $gt: '' } }, ERR_FIND_VALUE],
    ['值$in', { topic: { $in: ['t1', 't2'] } }, ERR_FIND_VALUE],
    ['值空物件', { id: {} }, ERR_FIND_VALUE],
    ['值巢狀物件', { transData: { a: 1 } }, ERR_FIND_VALUE],
    ['值陣列', { id: [SENT] }, ERR_FIND_VALUE],
    ['值空陣列', { state: [] }, ERR_FIND_VALUE],
    ['合格鍵值與運算子並存', { state: 'ready', id: { $ne: null } }, ERR_FIND_VALUE],
]


let SEED = () => [
    { topic: 't1', id: 'q1', input: 'in1', output: null, transData: null, state: 'ready' },
    { topic: 't2', id: 'q2', input: 'in2', output: null, transData: null, state: 'ready' },
    { topic: 't1', id: 'q3', input: 'in3', output: null, transData: null, state: 'ready' },
]


describe('api-input-validate', function() {

    let h = null
    let st = null
    let C = null

    before(async function() {
        let WRunqwsServer = await importServer()
        h = await startServer(WRunqwsServer, { mongoCl: 'input-validate' })
        st = getStore('mongodb://fake', 'wrunqws_test', 'input-validate')
        C = await h.connect()
    })

    after(async function() {
        await h.stop()
    })

    beforeEach(function() {
        st.rows = SEED()
        st.failNext = {}
        st.beforeSave = null
    })


    //withKey, 值為undefined者省略該鍵
    let withKey = (base, key, v) => {
        return v === undefined ? { ...base } : { ...base, [key]: v }
    }

    //rows, 佇列資料(不含flush哨兵), 供「未變更」之比對
    let rows = () => {
        return st.rows.filter((r) => !String(r.topic).startsWith('__flush__')).map((r) => ({ ...r }))
    }

    //ids, 查詢結果之id
    let idsOf = (list) => {
        return list.map((r) => r.id)
    }

    //expectRejected, 回固定詞彙、不含輸入值, 不呼叫資料庫, 資料不變, 無error事件
    let expectRejected = async (func, input, expected) => {
        let calls = { ...st.calls }
        let before = rows()
        let nErr = h.errors.length

        let r = await C.exec(func, input)

        assert.deepStrictEqual(r, expected)
        assert.ok(JSON.stringify(r).indexOf(SENT) < 0, '回應不得回顯輸入值')
        assert.deepStrictEqual(st.calls, calls, '不得呼叫資料庫')
        assert.deepStrictEqual(rows(), before, '資料不得變更')
        assert.strictEqual(h.errors.length, nErr, '不得產生error事件')
    }


    describe('id須為非空字串', function() {

        for (let func of ['modifyQueue', 'delQueueByID', 'getQueueByID']) {
            for (let [label, id] of BAD_SCALARS) {
                it(`${func}: id為${label}`, async function() {
                    await expectRejected(func, withKey({ topic: 't1', input: 'in1', output: 'o', state: 'finish' }, 'id', id), ERR_ID)
                })
            }
        }

        it('純空白字串仍為非空字串(依isestr): 查無資料而不擴大命中', async function() {
            let before = rows()
            assert.deepStrictEqual(await C.exec('getQueueByID', { id: '   ' }), [])
            assert.strictEqual(await C.exec('delQueueByID', { id: '   ' }), 'success')
            assert.deepStrictEqual(await C.exec('modifyQueue', { topic: 't1', id: '   ', output: 'o', state: 'finish' }), ERR_NOT_FOUND)
            assert.deepStrictEqual(rows(), before)
        })

    })


    describe('ids須為非空字串之陣列', function() {

        for (let func of ['delQueueByIDs', 'getQueueByIDs']) {
            for (let [label, ids] of BAD_IDS) {
                it(`${func}: ids為${label}`, async function() {
                    await expectRejected(func, withKey({}, 'ids', ids), ERR_IDS)
                })
            }
        }

        it('空陣列為合法之無作為: 刪除回success、查詢回[], 不呼叫資料庫', async function() {
            let calls = { ...st.calls }
            let before = rows()
            assert.strictEqual(await C.exec('delQueueByIDs', { ids: [] }), 'success')
            assert.deepStrictEqual(await C.exec('getQueueByIDs', { ids: [] }), [])
            assert.deepStrictEqual(st.calls, calls)
            assert.deepStrictEqual(rows(), before)
        })

        it('純空白元素仍為非空字串: 查無資料而不擴大命中', async function() {
            let before = rows()
            assert.deepStrictEqual(await C.exec('getQueueByIDs', { ids: ['   '] }), [[]])
            assert.strictEqual(await C.exec('delQueueByIDs', { ids: ['   '] }), 'success')
            assert.deepStrictEqual(rows(), before)
        })

    })


    describe('find須為白名單欄位與原始值之一般物件', function() {

        for (let func of ['delQueueByMatches', 'getQueueByMatches']) {
            for (let [label, find, expected] of BAD_FINDS) {
                it(`${func}: find為${label}`, async function() {
                    await expectRejected(func, withKey({}, 'find', find), expected)
                })
            }
        }

        it('自有鍵__proto__屬白名單外(以execute事件直接驅動, 不經傳輸之序列化)', async function() {
            let find = JSON.parse('{"__proto__":"x"}')
            assert.deepStrictEqual(Object.keys(find), ['__proto__']) //前提: 為自有鍵
            let calls = { ...st.calls }
            assert.deepStrictEqual(await emitExec(h.wcs, 'delQueueByMatches', { find }, { clientId: 'direct' }), ERR_FIND_KEY)
            assert.deepStrictEqual(st.calls, calls)
        })

        for (let key of FIND_KEYS) {
            it(`佇列欄位${key}可為find之鍵`, async function() {
                let calls = { ...st.calls }
                assert.deepStrictEqual(await C.exec('getQueueByMatches', { find: { [key]: 'no-such-value' } }), [])
                assert.strictEqual(await C.exec('delQueueByMatches', { find: { [key]: 'no-such-value' } }), 'success')
                assert.strictEqual(st.calls.select, calls.select + 1)
                assert.strictEqual(st.calls.delAll, calls.delAll + 1)
            })
        }

        it('原始值(字串、數字、布林、null)皆可查詢, 多鍵為AND', async function() {
            st.rows = [
                { topic: 't1', id: 'n1', input: 5, output: true, state: 'ready' },
                { topic: 't1', id: 'n2', input: 6, output: null, state: 'ready' },
                { topic: 't1', id: 'n3', input: 5, output: false, state: 'ready' },
            ]
            let get = async (find) => idsOf(await C.exec('getQueueByMatches', { find }))
            assert.deepStrictEqual(await get({ input: 5 }), ['n1', 'n3'])
            assert.deepStrictEqual(await get({ output: true }), ['n1'])
            assert.deepStrictEqual(await get({ output: false }), ['n3'])
            assert.deepStrictEqual(await get({ output: null }), ['n2'])
            assert.deepStrictEqual(await get({ input: 5, output: false }), ['n3'])
            assert.deepStrictEqual(await get({ topic: 't1', state: 'ready' }), ['n1', 'n2', 'n3'])
        })

    })


    describe('查詢類之topic須為非空字串', function() {

        for (let [label, topic] of BAD_SCALARS) {
            it(`getQueueByTopic: topic為${label}`, async function() {
                await expectRejected('getQueueByTopic', withKey({}, 'topic', topic), ERR_TOPIC)
            })
        }

        it('純空白字串仍為非空字串: 查無資料', async function() {
            assert.deepStrictEqual(await C.exec('getQueueByTopic', { topic: '   ' }), [])
        })

    })


    describe('state須為非空字串', function() {

        for (let [label, state] of BAD_SCALARS) {
            it(`modifyQueue: state為${label}`, async function() {
                await expectRejected('modifyQueue', withKey({ topic: 't1', id: 'q1', output: 'o' }, 'state', state), ERR_STATE)
            })
        }

        it('任意非空字串(含純空白、中文)皆可寫入', async function() {
            for (let state of ['   ', '處理中', 'ready', 'finish']) {
                assert.strictEqual(await C.exec('modifyQueue', { topic: 't1', id: 'q1', output: 'o', state }), 'success')
                assert.strictEqual(st.rows.find((r) => r.id === 'q1').state, state)
            }
        })

    })


    describe('字串含NUL或孤立代理碼元', function() {

        it('前提: 比對表兼有資料庫層收取者與不收取者', function() {
            let goods = STRS.filter(([, v]) => isOrmGood(v)).length
            assert.deepStrictEqual([goods, STRS.length - goods], [8, 9])
        })

        //各站: [說明, 函數, 以該字串產生輸入, 不收取時之回覆]
        let SITES = [
            ...['pushQueue', 'modifyQueue', 'subTopic', 'unsubTopic', 'getQueueByTopic', 'delQueueByTopic'].map((func) => {
                return [`${func}之topic`, func, (v) => ({ topic: v, id: 'q1', input: 'x', output: 'o', state: 'finish' }), ERR_CHAR('topic')]
            }),
            ...['modifyQueue', 'getQueueByID', 'delQueueByID'].map((func) => {
                return [`${func}之id`, func, (v) => ({ topic: 't1', id: v, output: 'o', state: 'finish' }), ERR_CHAR('id')]
            }),
            ...['getQueueByIDs', 'delQueueByIDs'].flatMap((func) => [
                [`${func}之ids唯一元素`, func, (v) => ({ ids: [v] }), ERR_CHAR('ids')],
                [`${func}之ids末位元素`, func, (v) => ({ ids: ['q1', 'q3', v] }), ERR_CHAR('ids')],
            ]),
            ...['getQueueByMatches', 'delQueueByMatches'].flatMap((func) => [
                [`${func}之find唯一鍵`, func, (v) => ({ find: { topic: v } }), ERR_FIND_CHAR],
                [`${func}之find末位鍵`, func, (v) => ({ find: { topic: 't1', input: v } }), ERR_FIND_CHAR],
            ]),
            ['modifyQueue之state', 'modifyQueue', (v) => ({ topic: 't1', id: 'q1', output: 'o', state: v }), ERR_CHAR('state')],
        ]

        for (let [label, func, mk, expected] of SITES) {
            it(`${label}: 收取與否同資料庫層之條件檢核, 不收者回固定詞彙且不呼叫資料庫`, async function() {
                for (let [name, v] of STRS) {
                    if (isOrmGood(v)) {
                        st.rows = SEED()
                        let r = await C.exec(func, mk(v))
                        assert.ok(!(r && /^invalid /.test(r.err)), `${name}: ${JSON.stringify(r)}`)
                        await C.exec('unsubTopic', { topic: v })
                    }
                    else {
                        await expectRejected(func, mk(v), expected)
                    }
                }
            })
        }

        it('多項同時無效時依topic、id、state之次序回報首項', async function() {
            await expectRejected('modifyQueue', { topic: 'a\u0000', id: '', state: '' }, ERR_CHAR('topic'))
            await expectRejected('modifyQueue', { topic: 't1', id: 'a\u0000', state: '' }, ERR_CHAR('id'))
        })

    })


    describe('合法輸入之行為不變', function() {

        it('查詢: getQueueByID、getQueueByIDs、getQueueByMatches、getQueueByTopic之回傳形狀', async function() {
            let [q1, q2, q3] = SEED()
            assert.deepStrictEqual(await C.exec('getQueueByID', { id: 'q1' }), [q1])
            assert.deepStrictEqual(await C.exec('getQueueByIDs', { ids: ['q1', 'q2'] }), [[q1], [q2]])
            assert.deepStrictEqual(await C.exec('getQueueByIDs', { ids: ['q1', 'zz'] }), [[q1], []])
            assert.deepStrictEqual(await C.exec('getQueueByMatches', { find: { state: 'ready' } }), [q1, q2, q3])
            assert.deepStrictEqual(await C.exec('getQueueByTopic', { topic: 't1' }), [q1, q3])
        })

        it('刪除: 只刪命中者(delQueueByID、delQueueByIDs、delQueueByMatches)', async function() {
            assert.strictEqual(await C.exec('delQueueByID', { id: 'q1' }), 'success')
            assert.deepStrictEqual(idsOf(rows()), ['q2', 'q3'])
            st.rows = SEED()
            assert.strictEqual(await C.exec('delQueueByIDs', { ids: ['q1', 'q3'] }), 'success')
            assert.deepStrictEqual(idsOf(rows()), ['q2'])
            st.rows = SEED()
            assert.strictEqual(await C.exec('delQueueByMatches', { find: { input: 'in2' } }), 'success')
            assert.deepStrictEqual(idsOf(rows()), ['q1', 'q3'])
        })

    })


    describe('modifyQueue以資料庫中之紀錄為準', function() {

        //subscribeTwo, 一名訂閱t1、另一名訂閱t2
        let subscribeTwo = async () => {
            let S1 = await h.connect()
            let S2 = await h.connect()
            assert.strictEqual(await S1.exec('subTopic', { topic: 't1' }), 'success')
            assert.strictEqual(await S2.exec('subTopic', { topic: 't2' }), 'success')
            return [S1, S2]
        }
        let recv = (c) => c.deliveries.filter((d) => d && !String(d.topic).startsWith('__flush__'))

        let expectNoWrite = async (input, expected) => {
            let [S1, S2] = await subscribeTwo()
            let calls = { ...st.calls }
            let before = rows()

            assert.deepStrictEqual(await C.exec('modifyQueue', input), expected)

            assert.strictEqual(st.calls.save, calls.save, '不得寫入')
            assert.deepStrictEqual(rows(), before, '資料不得變更或新增')
            await h.flush(C, [S1, S2])
            assert.deepStrictEqual([recv(S1), recv(S2)], [[], []], '不得派送')
        }

        it('id不存在回can not find id, 不寫入、不新增、不派送', async function() {
            await expectNoWrite({ topic: 't2', id: 'nope', input: 'x', output: 'o', state: 'finish' }, ERR_NOT_FOUND)
        })

        it('自報他主題回topic does not match id, 不寫入、不派送(他主題與本主題皆不)', async function() {
            await expectNoWrite({ topic: 't2', id: 'q1', input: 'x', output: 'o', state: 'finish' }, ERR_MISMATCH)
        })

        it('紀錄無topic(舊版誤增之列)者視為主題不符', async function() {
            st.rows = [{ id: 'orphan', output: null, state: 'ready' }]
            let calls = { ...st.calls }
            assert.deepStrictEqual(await C.exec('modifyQueue', { topic: 't1', id: 'orphan', output: 'o', state: 'finish' }), ERR_MISMATCH)
            assert.strictEqual(st.calls.save, calls.save)
            assert.strictEqual(st.rows[0].state, 'ready')
        })

        it('成功: 派送給紀錄之主題, topic與input取紀錄值、output與state取本次寫入值', async function() {
            let [S1, S2] = await subscribeTwo()

            assert.strictEqual(await C.exec('modifyQueue', { topic: 't1', id: 'q1', input: 'CLIENT-INPUT', output: { a: 1 }, state: 'finish' }), 'success')
            await h.flush(C, [S1, S2])

            assert.deepStrictEqual(recv(S1), [{ topic: 't1', id: 'q1', input: 'in1', output: { a: 1 }, state: 'finish' }])
            assert.deepStrictEqual(recv(S2), [])
            let q1 = st.rows.find((r) => r.id === 'q1')
            assert.deepStrictEqual([q1.topic, q1.input, q1.output, q1.state], ['t1', 'in1', { a: 1 }, 'finish'])
        })

        it('用戶端未給input、output: 派送之input仍取紀錄值, output寫入並派送null', async function() {
            st.rows.find((r) => r.id === 'q3').output = 'old'
            let [S1] = await subscribeTwo()

            assert.strictEqual(await C.exec('modifyQueue', { topic: 't1', id: 'q3', state: 'finish' }), 'success')
            await h.flush(C, [S1])

            assert.deepStrictEqual(recv(S1), [{ topic: 't1', id: 'q3', input: 'in3', output: null, state: 'finish' }])
            assert.strictEqual(st.rows.find((r) => r.id === 'q3').output, null)
        })

        it('state無效者不寫入、不派送', async function() {
            await expectNoWrite({ topic: 't1', id: 'q1', input: 'x', output: 'o' }, ERR_STATE)
        })

        it('output為任意JSON值(0、false、空字串、null、陣列、物件): 原樣寫入並派送', async function() {
            let outputs = [0, false, '', null, [], [1, null], {}, { a: { b: [1] } }, 'a\u0000b']
            let [S1] = await subscribeTwo()
            for (let output of outputs) {
                assert.strictEqual(await C.exec('modifyQueue', { topic: 't1', id: 'q1', output, state: 'finish' }), 'success')
                assert.deepStrictEqual(st.rows.find((r) => r.id === 'q1').output, output)
            }
            await h.flush(C, [S1])
            assert.deepStrictEqual(recv(S1).map((d) => d.output), outputs)
        })

        it('紀錄之input為任意JSON值(物件)時原樣派送', async function() {
            st.rows = [{ topic: 't1', id: 'obj', input: { n: 1, list: [1, 2] }, output: null, state: 'ready' }]
            let [S1] = await subscribeTwo()

            assert.strictEqual(await C.exec('modifyQueue', { topic: 't1', id: 'obj', output: 'o', state: 'finish' }), 'success')
            await h.flush(C, [S1])

            assert.deepStrictEqual(recv(S1)[0].input, { n: 1, list: [1, 2] })
        })

        it('紀錄無input欄位者: 派送之input為null(不缺鍵, 不取用戶端之input)', async function() {
            st.rows = [{ topic: 't1', id: 'noinput', output: null, state: 'ready' }]
            let [S1] = await subscribeTwo()

            assert.strictEqual(await C.exec('modifyQueue', { topic: 't1', id: 'noinput', input: 'CLIENT-INPUT', output: 'o', state: 'finish' }), 'success')
            await h.flush(C, [S1])

            assert.deepStrictEqual(recv(S1), [{ topic: 't1', id: 'noinput', input: null, output: 'o', state: 'finish' }])
        })

        it('讀取紀錄失敗回can not modify queue, 不寫入、不派送', async function() {
            st.failNext.select = new Error('db down')
            await expectNoWrite({ topic: 't1', id: 'q1', output: 'o', state: 'finish' }, { err: 'can not modify queue' })
        })

        it('讀取與寫入之間紀錄被刪除: 回can not find id, 不新增、不派送', async function() {
            st.beforeSave = () => {
                st.rows = st.rows.filter((r) => r.id !== 'q1')
            }
            let [S1] = await subscribeTwo()

            assert.deepStrictEqual(await C.exec('modifyQueue', { topic: 't1', id: 'q1', output: 'o', state: 'finish' }), ERR_NOT_FOUND)
            st.beforeSave = null
            await h.flush(C, [S1])

            assert.deepStrictEqual(idsOf(rows()), ['q2', 'q3'])
            assert.deepStrictEqual(recv(S1), [])
        })

    })

})
