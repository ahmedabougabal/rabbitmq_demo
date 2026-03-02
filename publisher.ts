import { AMQPClient, type AMQPChannel } from "@cloudamqp/amqp-client";
import "dotenv/config";
import { withTimeout } from "./utils/timeout.ts";

const CLOUD_AMQP_URL = process.env.CLOUDAMQP_URL;
const EXCHANGE = "myExchange";
const QUEUE = "my_messages.notifications";
const ROUTING_KEY = "notification";

type NotificationPayload = {
  type: "notification";
  email: string;
  name: string;
  message: string;
};

async function sendToQueue(channel: AMQPChannel, payload: NotificationPayload) {
  await channel.basicPublish(EXCHANGE, ROUTING_KEY, JSON.stringify(payload), {
    contentType: "application/json",
    deliveryMode: 2,
  });
}

async function startPublisher() {
  if (!CLOUD_AMQP_URL) {
    throw new Error("Missing CLOUDAMQP_URL in .env");
  }

  const client = new AMQPClient(CLOUD_AMQP_URL);
  const connection = await withTimeout(client.connect(), 5000, "RabbitMQ connect");
  const channel = await connection.channel();

  try {
    await channel.exchangeDeclare(EXCHANGE, "direct", { durable: true });
    const queue = await channel.queue(QUEUE, { durable: true });
    await queue.bind(EXCHANGE, ROUTING_KEY);

    const messages: NotificationPayload[] = [
      {
        type: "notification",
        email: "example@example.com",
        name: "Jane Doe",
        message: "The product is back in stock",
      },
      {
        type: "notification",
        email: "example2@example.com",
        name: "hamo",
        message: "The product is gone",
      },
      {
        type: "notification",
        email: "example3@example.com",
        name: "mezo",
        message: "The product is out of stock",
      },
    ];

    for (const payload of messages) {
      await sendToQueue(channel, payload);
      console.log(`Message sent to queue for ${payload.email}`);
    }
  } finally {
    await connection.close();
  }
}

startPublisher().catch((error) => {
  console.error("Publisher failed:", error);
  process.exitCode = 1;
});
