//傳輸層之假物件: 只記錄WRunqwsClient交給WConverwsClient之設定, 不連線(經fakeDbHook.mjs之解析掛鉤取代w-conver-ws/src/WConverwsClient.mjs)
import Evem from 'wsemi/src/evem.mjs'


let calls = []


function SpyConverwsClient(opt) {
    calls.push(opt)
    return new Evem()
}


export { calls }
export default SpyConverwsClient
