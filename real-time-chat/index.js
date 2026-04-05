import { createServer } from 'node:http'
import staticHandler from 'serve-handler' // v6.1.6
import { WebSocketServer } from 'ws' // v8.18.2

const server = createServer((req, res) => {
    return staticHandler(req, res, {public: 'web'})
})

const wss = new WebSocketServer({server})
wss.on('connection', client => {
    console.log('connected')
    client.on('message', (msg) => {
        console.log(`{msg}`)
        broadcast(msg)
    })
})

function broadcast(msg) {
  for (const client of wss.clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(msg)
    }
  }
}

server.listen(process.argv[2]||8080)