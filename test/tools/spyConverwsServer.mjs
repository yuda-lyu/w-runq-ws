//傳輸層之假物件: 只記錄WRunqwsServer交給WConverwsServer之設定, 不監聽任何埠(經fakeDbHook.mjs之解析掛鉤取代w-conver-ws/src/WConverwsServer.mjs)
//parseOpt只記錄收到之設定而不檢測(真實之檢測另以真傳輸驗)
import Evem from 'wsemi/src/evem.mjs'


let calls = []
let parses = []


function SpyConverwsServer(opt) {
    calls.push(opt)
    return new Evem()
}
SpyConverwsServer.parseOpt = function(opt) {
    parses.push(opt)
}


export { calls, parses }
export default SpyConverwsServer
