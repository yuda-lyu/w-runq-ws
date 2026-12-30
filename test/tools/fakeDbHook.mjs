//解析掛鉤: 載入網址帶查詢字串fakedb=1之模組(如../src/WRunqwsServer.mjs?fakedb=1)時, 其對w-orm-mongodb之匯入改指向記憶體之假實作;
//另帶spyws=1者, 其對傳輸層(伺服端、用戶端)之匯入改指向只記錄設定之假物件
//只影響父模組網址帶上列字樣者, 不帶者(真實資料庫之端對端測試)與其他模組之解析皆不受影響; 帶查詢字串之載入是獨立之模組實例, 與不帶者互不快取
//環境變數RQ_SERVER_SRC、RQ_CLIENT_SRC可指定被測之伺服端、用戶端檔案(絕對路徑或相對於行程工作目錄), 供以改前之副本重跑測試(先紅後綠); 未設時為本套件之src
import { registerHooks } from 'module'
import { pathToFileURL } from 'url'
import path from 'path'


let REAL = 'w-orm-mongodb/src/WOrmMongodb.mjs'
let FAKE_URL = pathToFileURL(path.resolve(import.meta.dirname, 'fakeWorm.mjs')).href

//SPIES, 傳輸層之匯入 -> 假物件
let SPIES = new Map(['Server', 'Client'].map((k) => {
    return [`w-conver-ws/src/WConverws${k}.mjs`, pathToFileURL(path.resolve(import.meta.dirname, `spyConverws${k}.mjs`)).href]
}))


let installed = false


//install, 同一行程只掛一次
function install() {
    if (installed) {
        return
    }
    installed = true
    registerHooks({
        resolve(specifier, context, nextResolve) {
            let p = context.parentURL
            if (specifier === REAL && typeof p === 'string' && p.indexOf('?fakedb=1') >= 0) {
                return { url: FAKE_URL, shortCircuit: true }
            }
            if (SPIES.has(specifier) && typeof p === 'string' && p.indexOf('&spyws=1') >= 0) {
                return { url: SPIES.get(specifier), shortCircuit: true }
            }
            return nextResolve(specifier, context)
        },
    })
}


//getSrc, 被測檔案之路徑
function getSrc(env, name) {
    let p = process.env[env]
    if (typeof p === 'string' && p !== '') {
        return path.resolve(p)
    }
    return path.resolve(import.meta.dirname, '..', '..', 'src', name)
}
let getServerSrc = () => getSrc('RQ_SERVER_SRC', 'WRunqwsServer.mjs')
let getClientSrc = () => getSrc('RQ_CLIENT_SRC', 'WRunqwsClient.mjs')


//load, 載入被測檔案之預設匯出
async function load(src, query) {
    if (query !== '') {
        install()
    }
    let m = await import(pathToFileURL(src).href + query)
    return m.default
}


//importServer, 載入假資料庫版之伺服端, 回傳WRunqwsServer建構函數
async function importServer() {
    return load(getServerSrc(), '?fakedb=1')
}


//importServerReal, 載入真實資料庫版之伺服端(不經掛鉤)
async function importServerReal() {
    return load(getServerSrc(), '')
}


//importServerSpy, 載入假資料庫版且傳輸層換為記錄設定之假物件(見spyConverwsServer.mjs)之伺服端
async function importServerSpy() {
    return load(getServerSrc(), '?fakedb=1&spyws=1')
}


//importClient, 載入用戶端(真傳輸), 回傳WRunqwsClient建構函數
async function importClient() {
    return load(getClientSrc(), '')
}


//importClientSpy, 載入傳輸層換為記錄設定之假物件(見spyConverwsClient.mjs)之用戶端
async function importClientSpy() {
    return load(getClientSrc(), '?fakedb=1&spyws=1')
}


export { install, importServer, importServerReal, importServerSpy, importClient, importClientSpy, getServerSrc, getClientSrc }
