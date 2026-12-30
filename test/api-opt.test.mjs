//建構選項: opt須為一般物件(null、undefined視為未給); 連線與寫入目標(伺服端mongoUrl、mongoDb、mongoCl, 用戶端url)未給取預設, 給了而無效同步拋固定詞彙;
//傳輸之選項先檢測再建立資料庫物件; 兩端只轉交傳輸之鍵, 且不漏傳輸層所讀之鍵
//規格出處: sgud/rule/rulebook.md R6、R13; 輸入參數之檢測機制(連線目標給了而無效即拒、不回顯值、檢測先於副作用)
import assert from 'assert'
import WConverwsServer from 'w-conver-ws/src/WConverwsServer.mjs'
import WConverwsClient from 'w-conver-ws/src/WConverwsClient.mjs'
import { importServer, importServerSpy, importClient, importClientSpy } from './tools/fakeDbHook.mjs'
import { created } from './tools/fakeWorm.mjs'
import { calls as callsServer, parses } from './tools/spyConverwsServer.mjs'
import { calls as callsClient } from './tools/spyConverwsClient.mjs'


let SENT = 'OPT-SENTINEL-1819'

let ERR_OPT = 'invalid opt: must be a readable object'
let ERR_URL = 'invalid opt.mongoUrl: must be a mongodb: or mongodb+srv: connection string'
let ERR_WS = 'invalid opt.url: must be a ws: or wss: URL string without a fragment'

//各鍵皆無效之值
let BADS = [
    ['空字串', ''],
    ['數字0', 0],
    ['false', false],
    ['NaN', NaN],
    ['數字123', 123],
    ['true', true],
    ['空物件', {}],
    ['空陣列', []],
    ['字串陣列', [SENT]],
    ['函數', () => SENT],
]

//strOf, 取拋出之訊息, 未拋者為null
let msgOf = (fn) => {
    try {
        fn()
    }
    catch (err) {
        assert.strictEqual(err.constructor.name, 'Error')
        return err.message
    }
    return null
}

//readKeys, 傳輸層解析設定時所讀之全部鍵: 以代理物件記錄其取描述子之鍵(讀取器對每個鍵只取描述子)
let readKeys = (parseOpt) => {
    let keys = new Set()
    parseOpt(new Proxy({}, {
        getOwnPropertyDescriptor(t, k) {
            keys.add(k)
            return Reflect.getOwnPropertyDescriptor(t, k)
        },
    }))
    return Array.from(keys)
}


describe('api-opt', function() {

    let S = null //假資料庫、假傳輸之伺服端
    let SReal = null //假資料庫、真傳輸之伺服端
    let C = null //假傳輸之用戶端
    let CReal = null //真傳輸之用戶端

    before(async function() {
        S = await importServerSpy()
        SReal = await importServer()
        C = await importClientSpy()
        CReal = await importClient()
    })

    beforeEach(function() {
        created.length = 0
        callsServer.length = 0
        parses.length = 0
        callsClient.length = 0
    })


    describe('opt本身', function() {

        class Conf {
            constructor() {
                this.mongoDb = SENT
            }
        }

        for (let [side, get] of [['伺服端', () => S], ['用戶端', () => C]]) {

            it(`${side}: 未給、undefined、null、空物件、無原型之物件皆取預設`, function() {
                let F = get()
                for (let args of [[], [undefined], [null], [{}], [Object.create(null)]]) {
                    assert.strictEqual(msgOf(() => new F(...args)), null)
                }
                assert.strictEqual((side === '伺服端' ? callsServer : callsClient).length, 5)
            })

            it(`${side}: 非一般物件者拋固定詞彙, 不建立任何物件`, function() {
                let F = get()
                for (let [label, opt] of [['數字', 5], ['字串', SENT], ['布林', true], ['陣列', []], ['函數', () => SENT], ['類別實例', new Conf()], ['繼承之物件', Object.create({ mongoDb: SENT })], ['Map', new Map()]]) {
                    assert.strictEqual(msgOf(() => new F(opt)), ERR_OPT, label)
                }
                assert.deepStrictEqual([created.length, callsServer.length, callsClient.length], [0, 0, 0])
            })

        }

        it('不改寫呼叫端之opt(可為凍結物件), 每個存取器鍵只取值一次', function() {
            let n = { mongoUrl: 0, mongoDb: 0, mongoCl: 0, port: 0, url: 0, takeNumLimit: 0 }
            let v = { mongoUrl: 'mongodb://fake', mongoDb: 'd', mongoCl: 'c', port: 0, url: 'ws://h', takeNumLimit: 1 }
            let mk = (keys) => Object.freeze(Object.defineProperties({}, Object.fromEntries(keys.map((k) => [k, {
                enumerable: true,
                get: () => {
                    n[k]++
                    return v[k]
                },
            }]))))
            new S(mk(['mongoUrl', 'mongoDb', 'mongoCl', 'port']))
            new C(mk(['url', 'takeNumLimit']))
            assert.deepStrictEqual(n, { mongoUrl: 1, mongoDb: 1, mongoCl: 1, port: 1, url: 1, takeNumLimit: 1 })
            assert.deepStrictEqual(callsServer, [{ port: 0 }])
            assert.deepStrictEqual(callsClient, [{ url: 'ws://h' }])
        })

        it('opt.debug為true時提示未宣告之鍵, 已宣告者不提示', function() {
            for (let [F, opt, tag] of [
                [S, { mongoUrl: 'mongodb://fake', mongoDb: 'd', mongoCl: 'c', port: 0 }, 'w-runq-ws WRunqwsServer'],
                [C, { url: 'ws://h', takeNumLimit: 1 }, 'w-runq-ws WRunqwsClient'],
            ]) {
                let msgs = []
                new F({ ...opt, typoKey1819: SENT, debug: true, funLog: (msg) => msgs.push(msg) })
                assert.deepStrictEqual(msgs, [`[${tag}] invalid opt.typoKey1819: unknown option, ignored`])
            }
        })

    })


    describe('伺服端: 連線與寫入目標', function() {

        it('未給(含null、undefined)取預設', function() {
            let def = { url: 'mongodb://127.0.0.1:27017', db: 'wqws', cl: 'queues' }
            for (let opt of [{}, { mongoUrl: undefined, mongoDb: undefined, mongoCl: undefined }, { mongoUrl: null, mongoDb: null, mongoCl: null }]) {
                new S(opt)
            }
            assert.deepStrictEqual(created, [def, def, def])
        })

        it('有效者原樣使用', function() {
            for (let url of ['mongodb://127.0.0.1:27017', 'mongodb://u:p@h1:1,h2:2/db?replicaSet=r&w=1', 'mongodb+srv://h.example.com/']) {
                new S({ mongoUrl: url, mongoDb: 'db1', mongoCl: 'cl1' })
                assert.deepStrictEqual(created.pop(), { url, db: 'db1', cl: 'cl1' })
            }
        })

        let ERR_NAME = (k) => `invalid opt.${k}: must be a non-empty string without NUL or lone surrogates`
        let bads = [
            ...BADS.flatMap(([label, v]) => [['mongoUrl', label, v, ERR_URL], ['mongoDb', label, v, ERR_NAME('mongoDb')], ['mongoCl', label, v, ERR_NAME('mongoCl')]]),
            ['mongoUrl', '他種協定', `http://${SENT}/x`, ERR_URL],
            ['mongoUrl', '無協定', `${SENT}:27017`, ERR_URL],
            ['mongoUrl', '協定大寫', `MONGODB://${SENT}`, ERR_URL],
            ['mongoUrl', '開頭有空白', ` mongodb://${SENT}`, ERR_URL],
            ['mongoUrl', '含NUL', `mongodb://${SENT}\u0000`, ERR_URL],
            ['mongoUrl', '含孤立代理碼元', `mongodb://${SENT}\uD800`, ERR_URL],
            ['mongoDb', '含NUL', `${SENT}\u0000`, ERR_NAME('mongoDb')],
            ['mongoCl', '含孤立代理碼元', `${SENT}\uDC00`, ERR_NAME('mongoCl')],
        ]
        for (let [k, label, v, msg] of bads) {
            it(`${k}為${label}: 同步拋固定詞彙(不含給定值), 不建立資料庫物件與伺服器`, function() {
                assert.strictEqual(msgOf(() => new S({ [k]: v })), msg)
                assert.deepStrictEqual([created.length, callsServer.length], [0, 0])
            })
        }

        it('取值即拋錯者同給了而無效: 拋固定詞彙, 不含所拋之內容', function() {
            let opt = {
                get mongoUrl() {
                    throw new Error(SENT)
                },
            }
            assert.strictEqual(msgOf(() => new S(opt)), ERR_URL)
        })

    })


    describe('用戶端: 連線目標', function() {

        for (let [label, v] of [...BADS, ['他種協定', `http://${SENT}`], ['含片段', `ws://${SENT}/#x`], ['非網址', SENT]]) {
            it(`url為${label}: 同步拋固定詞彙(不含給定值)`, function() {
                assert.strictEqual(msgOf(() => new CReal({ url: v, reconnection: false })), ERR_WS)
            })
        }

        it('url未給(含null、undefined)取預設ws://localhost:8080', function() {
            assert.strictEqual(WConverwsClient.parseOpt({}).url, 'ws://localhost:8080', '前提: 傳輸層之預設')
            for (let opt of [{}, { url: undefined }, { url: null }]) {
                new C(opt)
            }
            assert.deepStrictEqual(callsClient.map((o) => WConverwsClient.parseOpt(o).url), Array(3).fill('ws://localhost:8080'))
        })

    })


    describe('傳輸之選項', function() {

        it('伺服端: 傳輸之選項無效時拋傳輸層之固定詞彙, 不建立資料庫物件', function() {
            for (let [k, v, msg] of [
                ['port', SENT, 'invalid opt.port: must be an integer from 0 to 65535'],
                ['host', '', 'invalid opt.host: must be a non-blank string'],
                ['maxPayload', 1, 'invalid opt.maxPayload: removed, use opt.chunkBytes'],
            ]) {
                assert.strictEqual(msgOf(() => new SReal({ mongoUrl: 'mongodb://fake', [k]: v })), msg)
                assert.strictEqual(created.length, 0, k)
            }
        })

        it('伺服端: 檢測與建立所用之設定為同一份', function() {
            new S({ port: 0, host: '127.0.0.1', mongoDb: 'd' })
            assert.deepStrictEqual(parses, [{ port: 0, host: '127.0.0.1' }])
            assert.strictEqual(callsServer[0], parses[0])
        })

        //傳輸層改版而增讀鍵時, 本套件之鍵表須隨之增列, 否則使用端給了亦不生效
        for (let [side, parseOpt, get, calls, own] of [
            ['伺服端', WConverwsServer.parseOpt, () => S, callsServer, { mongoUrl: 'mongodb://fake', mongoDb: 'd', mongoCl: 'c' }],
            ['用戶端', WConverwsClient.parseOpt, () => C, callsClient, { takeNumLimit: 1 }],
        ]) {
            it(`${side}: 傳輸層所讀之鍵全數轉交(值原樣), 本套件自身之鍵與其他鍵不轉交`, function() {
                let keys = readKeys(parseOpt)
                assert.ok(keys.length >= 15 && keys.includes('verifyConn') === (side === '伺服端') && keys.includes('url') === (side === '用戶端'), `前提: 讀得到鍵, 實為${keys}`)
                let given = Object.fromEntries(keys.map((k) => [k, `v-${k}`]))
                let F = get()
                new F({ ...own, custom: SENT, ...given })
                assert.deepStrictEqual(Object.keys(calls[0]).sort(), Object.keys(given).sort())
                assert.deepStrictEqual({ ...calls[0] }, given)
            })
        }

        it('用戶端: 已移除之鍵(token、strSplitLength、maxPending、maxPayload)給了即拋錯', function() {
            for (let k of ['token', 'strSplitLength', 'maxPending', 'maxPayload']) {
                assert.match(msgOf(() => new CReal({ url: 'ws://127.0.0.1:1', reconnection: false, [k]: 1 })), new RegExp(`^invalid opt\\.${k}: removed, use opt\\.`))
            }
        })

    })

})
