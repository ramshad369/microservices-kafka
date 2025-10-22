import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "topic-setup",
  brokers: ["kafka:9092"], // match docker service name + port
});

const topics = [
  // user events
  { topic: "user-events" },

  // order workflow topics
  { topic: "cart-validated" },
  { topic: "order-created" },
  { topic: "payment-success" },
  { topic: "payment-failed" },
  { topic: "order-cancelled" },
  { topic: "inventory-updated" },
];

async function createTopics() {
  const admin = kafka.admin();
  await admin.connect();

  const existing = await admin.listTopics();
  const toCreate = topics.filter(t => !existing.includes(t.topic));

  if (toCreate.length > 0) {
    await admin.createTopics({
      topics: toCreate.map(t => ({ topic: t.topic, numPartitions: 1 })),
    });
    console.log("✅ Created Kafka topics:", toCreate.map(t => t.topic));
  } else {
    console.log("✅ All Kafka topics already exist");
  }

  await admin.disconnect();
}

createTopics().catch(console.error);
