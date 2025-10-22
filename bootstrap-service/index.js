import { Kafka } from "kafkajs";
import dotenv from "dotenv";
dotenv.config();

const topicsToCreate = [
  "user-events",
  "product-events",
  "order-events",
  "payment-events",
  "inventory-events",
  "inventory-commands",
];

const kafka = new Kafka({
  clientId: "admin-client",
  // CHANGED: Updated the fallback broker address to use the standard local port (localhost:9092)
  brokers: [process.env.KAFKA_BROKER || "localhost:9092"],
});

const admin = kafka.admin();

async function createTopics() {
  console.log("Starting Kafka Admin client...");
  try {
    await admin.connect();
    console.log("Kafka Admin connected.");

    const existingTopics = await admin.listTopics();
    // Filter out topics that already exist
    const topicsToFilter = topicsToCreate.filter(topic => !existingTopics.includes(topic));

    if (topicsToFilter.length === 0) {
      console.log("✅ All required topics already exist.");
      return;
    }
    
    console.log(`Attempting to create ${topicsToFilter.length} new topics: ${topicsToFilter.join(", ")}`);

    await admin.createTopics({
      topics: topicsToFilter.map((topic) => ({
        topic,
        numPartitions: 1, // Simple single partition for microservices
        replicationFactor: 1, // Single replica for local development
      })),
      waitForLeaders: true,
    });
    console.log("✅ Topics created successfully!");
  } catch (err) {
    console.error("❌ Error creating topics:", err.message);
    if (err.name === 'KafkaJSTopicExistsError') {
      console.log("Some topics may have already existed. Continuing...");
    }
  } finally {
    await admin.disconnect();
    console.log("Kafka Admin disconnected.");
  }
}

createTopics();
