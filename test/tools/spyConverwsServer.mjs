//傳輸層之假物件: 只記錄WRunqwsServer交給WConverwsServer之設定, 不監聽任何埠(經fakeDbHook.mjs之解析掛鉤取代w-conver-ws/src/WConverwsServer.mjs)
import Evem from 'wsemi/src/evem.mjs'


let calls = []


function SpyConverwsServer(opt) {
    calls.push(opt)
    return new Evem()
}


export { calls }
export default SpyConverwsServer
