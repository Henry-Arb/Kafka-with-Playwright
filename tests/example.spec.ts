import { test, expect } from "@playwright/test";
import { Kafka, Producer, Consumer } from "kafkajs";
import { env } from "process";
import { AsyncQueue } from "../utils/asyncQueue";

test.describe.configure({ mode: "parallel" });

test.describe("Testing Kafka", () => {
  let producer: Producer;
  let consumer: Consumer;
  const queue = new AsyncQueue<string>();

  test.beforeAll(async () => {
    const kafka = new Kafka({
      clientId: env.KAFKA_CLIENT_ID ?? "my-app",
      brokers: env.KAFKA_BROKERS
        ? env.KAFKA_BROKERS.split(",").map((b) => b.trim())
        : [],
    });

    producer = kafka.producer();
    await producer.connect();

    consumer = kafka.consumer({ groupId: "test-group" });
    await consumer.connect();
    await consumer.subscribe({ topic: "test-topic", fromBeginning: false });

    consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const value = message.value?.toString() ?? "";
        console.log(`Received message: ${value}`);
        if (value) queue.push(value);
      },
    });
  });

  test.afterAll(async () => {
    await producer.disconnect();
    await consumer.disconnect();
  });

  test("Should connect to Kafka and push a message and consumer should receive it", async () => {
    await producer.send({
      topic: "test-topic",
      messages: [{ value: "Hello Kafka!" }, { value: "Not Kafka!" }],
    });

    const receivedMessage = await queue.popIf((msg) => msg === "Not Kafka!");
    expect(receivedMessage).toBe("Not Kafka!");
  });

  test("Messages should still be available (in cases of parallel playwright runs)", async () => {
    await producer.send({
      topic: "test-topic",
      messages: [{ value: "Hello Kafka!" }],
    });

    const receivedMessage = await queue.popIf((msg) => msg === "Hello Kafka!");
    expect(receivedMessage).toBe("Hello Kafka!");
  });
});
