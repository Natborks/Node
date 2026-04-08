import { createServer } from 'node:http'
import staticHandler from 'serve-handler'
import { WebSocketServer } from 'ws' 
import { Kafka } from 'kafkajs'

const httpPort = process.argv[2] || 8080

// serve static files
const server = createServer((req, res) => {
  return staticHandler(req, res, { public: 'web' })
})

const kafka = new Kafka({
  clientId: 'chat-app',
  brokers: ['0.0.0.0:9092']
})

const producer = kafka.producer()
await producer.connect()

const wss = new WebSocketServer({ server })
wss.on('connection', async client => {
    console.log('websocket connected')
    client.on('message', async msg => {
        console.log(`sending message: ${msg}`)
        await producer.send({
          topic: 'chat',
          messages: [
            { value: msg.toString() },
          ],
        })
    })
})

const consumer = kafka.consumer({groupId: 'chat-consumer'})
await consumer.connect()
consumer.subscribe({topic: 'chat', fromBeginning: true})
consumer.run({
  eachMessage: async ({topic, partition, message}) => {
    console.log(`Broadcasting message: ${message.value.toString()}`)
    const msg = {
        text: message.value.toString(),
        timestamp: Date.now(),
      }
    broadcast(JSON.stringify(msg))
  }
})

function broadcast(msg) {
  for (const client of wss.clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(msg)
    }
  }
}

server.listen(httpPort)