import amqp from 'amqplib' // v0.10.8
import { nanoid } from 'nanoid' // v5.1.5
import { setTimeout as delay } from 'node:timers/promises'

export class AmqpRequest {
  #pendingConnection = null
  #connected = false
  #commandsQueue = []

  constructor() {
    this.correlationMap = new Map()
  }

  async initialize() {
    if (this.#pendingConnection) {
      return this.#pendingConnection
    }

    await delay(4000)

    this.#pendingConnection = true
    this.connection = await amqp.connect('amqp://localhost')
    this.channel = await this.connection.createChannel()
    const { queue } = await this.channel.assertQueue('', { exclusive: true })
    this.replyQueue = queue

    this.channel.consume(
      this.replyQueue,
      msg => {
        const correlationId = msg.properties.correlationId
        const handler = this.correlationMap.get(correlationId)
        if (handler) {
          handler(JSON.parse(msg.content.toString()))
        }
      },
      { noAck: true }
    )

    this.#pendingConnection = false
    this.#connected = true

    while (this.#commandsQueue.length > 0) {
      const command = this.#commandsQueue.shift()
      await command()
    }
  }

  send(queue, message) {
    if (!this.#connected) {
      console.log('queueing request')
      return new Promise((resolve, reject) => {
        const command = () => {
          this.send(queue, message).then(resolve, reject)
        }

        this.#commandsQueue.push(command)
      })
    }

    return new Promise((resolve, reject) => {
      const id = nanoid()
      const replyTimeout = setTimeout(() => {
        this.correlationMap.delete(id)
        reject(new Error('Request timeout'))
      }, 10000)

      this.correlationMap.set(id, replyData => {
        this.correlationMap.delete(id)
        clearTimeout(replyTimeout)
        resolve(replyData)
      })

      this.channel.sendToQueue(queue, Buffer.from(JSON.stringify(message)), {
        correlationId: id,
        replyTo: this.replyQueue,
      })
    })
  }

  destroy() {
    this.channel.close()
    this.connection.close()
    this.#connected = false
  }
}
