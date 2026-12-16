import WRunqwsClient from './src/WRunqwsClient.mjs'
//import WRunqwsClient from './dist/w-runqws-client.umd.js'
import genID from 'wsemi/src/genID.mjs'

//client: Producer

let opt = {
    url: 'ws://127.0.0.1:8080',
    getToken: () => 'demo-token', //伺服器以verifyConn驗證身分時給
}

let missionTopic = 'merge|texts'

//new
let wo = new WRunqwsClient(opt)

wo.on('connOpen', function() {
    console.log('client nodejs[port:8080]: connOpen')

    //pid
    let pid = genID()

    //subTopic
    wo.subTopic(missionTopic)
        .catch(function(err) {
            console.log('client nodejs[port:8080]: subTopic failed', err)
        })

    function addMission(n, num) {

        //input
        let input = {
            pid: pid,
            label: '#' + String.fromCharCode(n + 64),
            n: n,
            num: num
        }

        //option
        let option = {}

        //pushQueue
        wo.pushQueue(missionTopic, input, option)
            .catch(function(err) {
                console.log('client nodejs[port:8080]: pushQueue failed', err)
            })

    }

    //mission
    let n = 0
    let num = 26
    let t = setInterval(function() {
        n += 1
        addMission(n, num)
        if (n === num) {
            clearInterval(t)
        }
    }, 1)

})
wo.on('connClose', function(reason) {
    console.log('client nodejs[port:8080]: connClose', reason)
})
wo.on('error', function(msg) {
    console.log('client nodejs[port:8080]: error', msg)
})
wo.on('connReconnect', function() {
    console.log('client nodejs[port:8080]: connReconnect')
})
wo.on('serverPush', function(data, ctx) {
    //console.log('client nodejs[port:8080]: serverPush', ctx.mode, data)
})
wo.on('queueChange', function(topic, id, input, output, state) {
    //console.log('client nodejs[port:8080]: queueChange', topic, id, input, output, state)

    //finish queue
    if (topic === missionTopic && state === 'finish') {

        //show result
        console.log('result: ', output.result)

        //getQueueByTopic
        wo.getQueueByTopic(missionTopic)
            .then(function(qs) {
                //console.log('getQueueByTopic', qs)

                //ids
                let ids = qs.map(function(q) {
                    return q.id
                })

                //delQueueByIDs
                return wo.delQueueByIDs(ids)
            })
            .then(function(msg) {
                console.log('delQueueByIDs', msg)
            })
            .catch(function(err) {
                console.log('client nodejs[port:8080]: delQueueByIDs failed', err)
            })

    }

})
