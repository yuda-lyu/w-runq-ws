//解析掛鉤: 載入網址帶查詢字串fakedb=1之模組(如../src/WRunqwsServer.mjs?fakedb=1)時, 其對w-orm-mongodb之匯入改指向記憶體之假實作
//只影響父模組網址帶fakedb=1者, 不帶者(真實資料庫之端對端測試)與其他模組之解析皆不受影響; 帶查詢字串之載入是獨立之模組實例, 與不帶者互不快取
//環境變數RQ_SERVER_SRC可指定被測之伺服端檔案(絕對路徑或相對於行程工作目錄), 供以改前之副本重跑測試(先紅後綠); 未設時為本套件之src/WRunqwsServer.mjs
import { registerHooks } from 'module'
import { pathToFileURL } from 'url'
import path from 'path'


let REAL = 'w-orm-mongodb/src/WOrmMongodb.mjs'
let FAKE_URL = pathToFileURL(path.resolve(import.meta.dirname, 'fakeWorm.mjs')).href
let REAL_WS = 'w-conver-ws/src/WConverwsServer.mjs'
let SPY_WS_URL = pathToFileURL(path.resolve(import.meta.dirname, 'spyConverwsServer.mjs')).href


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
            if (specifier === REAL_WS && typeof p === 'string' && p.indexOf('&spyws=1') >= 0) {
                return { url: SPY_WS_URL, shortCircuit: true }
            }
            return nextResolve(specifier, context)
        },
    })
}


//getServerSrc, 被測伺服端檔案之路徑
function getServerSrc() {
    let p = process.env.RQ_SERVER_SRC
    if (typeof p === 'string' && p !== '') {
        return path.resolve(p)
    }
    return path.resolve(import.meta.dirname, '..', '..', 'src', 'WRunqwsServer.mjs')
}


//importServer, 載入假資料庫版之伺服端, 回傳WRunqwsServer建構函數
async function importServer() {
    install()
    let m = await import(pathToFileURL(getServerSrc()).href + '?fakedb=1')
    return m.default
}


//importServerReal, 載入真實資料庫版之伺服端(不經掛鉤)
async function importServerReal() {
    let m = await import(pathToFileURL(getServerSrc()).href)
    return m.default
}


//importServerSpy, 載入假資料庫版且傳輸層換為記錄設定之假物件(見spyConverwsServer.mjs)之伺服端
async function importServerSpy() {
    install()
    let m = await import(pathToFileURL(getServerSrc()).href + '?fakedb=1&spyws=1')
    return m.default
}


export { install, importServer, importServerReal, importServerSpy, getServerSrc }
