// inventory-service/index.js
const express = require('express');
const redis = require('redis');
const { Kafka } = require('kafkajs');

const app = express();
app.use(express.json());

const PORT = process.env.PORT || 3005;

// Redis Connection (using Redis as primary database for inventory)
const redisClient = redis.createClient({
  url: process.env.REDIS_URL,
});
redisClient.connect();

// Kafka Setup
const kafka = new Kafka({
  clientId: 'inventory-service',
  brokers: [process.env.KAFKA_BROKER],
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'inventory-service-group' });

// Kafka Producer
async function publishEvent(topic, message) {
  await producer.send({
    topic,
    messages: [{ value: JSON.stringify(message) }],
  });
}

// Kafka Consumer - Listen to product and order events
async function setupConsumer() {
  await consumer.connect();
  await consumer.subscribe({ topics: ['product-events', 'order-events'], fromBeginning: false });
  
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const event = JSON.parse(message.value.toString());
      
      if (event.type === 'PRODUCT_CREATED') {
        // Initialize inventory for new product
        const { productId, quantity } = event.data;
        await redisClient.hSet(`inventory:${productId}`, {
          quantity: quantity,
          reserved: '0',
          available: '0',
          lastUpdated: new Date().toISOString(),
        });
        console.log(`Inventory initialized for product ${productId}`);
      } else if (event.type === 'ORDER_CREATED') {
        // Reserve inventory for order
        const { items, orderId } = event.data;
        for (const item of items) {
          await reserveInventory(item.productId, item.quantity, orderId);
        }
      }
    },
  });
}

// Reserve inventory for an order
async function reserveInventory(productId, quantity, orderId) {
  const available = await redisClient.hGet(`inventory:${productId}`, 'available');
  
  if (parseInt(available) >= quantity) {
    await redisClient.hIncrBy(`inventory:${productId}`, 'reserved', quantity);
    await redisClient.hIncrBy(`inventory:${productId}`, 'available', -quantity);
    await redisClient.hSet(`inventory:${productId}`, 'lastUpdated', new Date().toISOString());
    
    // Store reservation
    await redisClient.hSet(`reservation:${orderId}`, productId, quantity.toString());
    
    console.log(`Reserved ${quantity} units of product ${productId} for order ${orderId}`);
  } else {
    console.log(`Insufficient inventory for product ${productId}`);
    await publishEvent('inventory-events', {
      type: 'INVENTORY_INSUFFICIENT',
      data: { productId, orderId, requested: quantity, available },
    });
  }
}

// Routes
app.post('/api/inventory/:productId', async (req, res) => {
  try {
    const { productId } = req.params;
    const { quantity } = req.body;
    
    // Check if inventory exists
    const exists = await redisClient.exists(`inventory:${productId}`);
    
    if (!exists) {
      // Create new inventory record
      await redisClient.hSet(`inventory:${productId}`, {
        quantity: quantity.toString(),
        reserved: '0',
        available: quantity.toString(),
        lastUpdated: new Date().toISOString(),
      });
    } else {
      // Update existing inventory
      await redisClient.hIncrBy(`inventory:${productId}`, 'quantity', quantity);
      await redisClient.hIncrBy(`inventory:${productId}`, 'available', quantity);
      await redisClient.hSet(`inventory:${productId}`, 'lastUpdated', new Date().toISOString());
    }
    
    const inventory = await redisClient.hGetAll(`inventory:${productId}`);
    
    await publishEvent('inventory-events', {
      type: 'INVENTORY_UPDATED',
      data: { productId, quantity: inventory.quantity },
    });
    
    res.json(inventory);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.get('/api/inventory/:productId', async (req, res) => {
  try {
    const { productId } = req.params;
    
    const inventory = await redisClient.hGetAll(`inventory:${productId}`);
    
    if (Object.keys(inventory).length === 0) {
      return res.status(404).json({ error: 'Inventory not found' });
    }
    
    res.json(inventory);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.get('/api/inventory', async (req, res) => {
  try {
    const keys = await redisClient.keys('inventory:*');
    const inventories = [];
    
    for (const key of keys) {
      const productId = key.replace('inventory:', '');
      const inventory = await redisClient.hGetAll(key);
      inventories.push({ productId, ...inventory });
    }
    
    res.json(inventories);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.post('/api/inventory/:productId/adjust', async (req, res) => {
  try {
    const { productId } = req.params;
    const { adjustment } = req.body; // Can be positive or negative
    
    await redisClient.hIncrBy(`inventory:${productId}`, 'quantity', adjustment);
    await redisClient.hIncrBy(`inventory:${productId}`, 'available', adjustment);
    await redisClient.hSet(`inventory:${productId}`, 'lastUpdated', new Date().toISOString());
    
    const inventory = await redisClient.hGetAll(`inventory:${productId}`);
    
    await publishEvent('inventory-events', {
      type: 'INVENTORY_ADJUSTED',
      data: { productId, adjustment, newQuantity: inventory.quantity },
    });
    
    res.json(inventory);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.post('/api/inventory/reserve', async (req, res) => {
  try {
    const { productId, quantity, orderId } = req.body;
    
    await reserveInventory(productId, quantity, orderId);
    
    const inventory = await redisClient.hGetAll(`inventory:${productId}`);
    
    res.json({ success: true, inventory });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.post('/api/inventory/release', async (req, res) => {
  try {
    const { orderId } = req.body;
    
    // Get all reservations for this order
    const reservations = await redisClient.hGetAll(`reservation:${orderId}`);
    
    for (const [productId, quantity] of Object.entries(reservations)) {
      await redisClient.hIncrBy(`inventory:${productId}`, 'reserved', -parseInt(quantity));
      await redisClient.hIncrBy(`inventory:${productId}`, 'available', parseInt(quantity));
      await redisClient.hSet(`inventory:${productId}`, 'lastUpdated', new Date().toISOString());
    }
    
    // Delete reservation
    await redisClient.del(`reservation:${orderId}`);
    
    res.json({ success: true, message: 'Inventory released' });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.post('/api/inventory/confirm', async (req, res) => {
  try {
    const { orderId } = req.body;
    
    // Get all reservations for this order
    const reservations = await redisClient.hGetAll(`reservation:${orderId}`);
    
    for (const [productId, quantity] of Object.entries(reservations)) {
      await redisClient.hIncrBy(`inventory:${productId}`, 'reserved', -parseInt(quantity));
      await redisClient.hIncrBy(`inventory:${productId}`, 'quantity', -parseInt(quantity));
      await redisClient.hSet(`inventory:${productId}`, 'lastUpdated', new Date().toISOString());
    }
    
    // Delete reservation
    await redisClient.del(`reservation:${orderId}`);
    
    await publishEvent('inventory-events', {
      type: 'INVENTORY_CONFIRMED',
      data: { orderId },
    });
    
    res.json({ success: true, message: 'Inventory confirmed' });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.get('/api/inventory/low-stock', async (req, res) => {
  try {
    const { threshold = 10 } = req.query;
    const keys = await redisClient.keys('inventory:*');
    const lowStock = [];
    
    for (const key of keys) {
      const productId = key.replace('inventory:', '');
      const inventory = await redisClient.hGetAll(key);
      
      if (parseInt(inventory.available) < threshold) {
        lowStock.push({ productId, ...inventory });
      }
    }
    
    res.json(lowStock);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// Start server
async function start() {
  await producer.connect();
  await setupConsumer();
  
  app.listen(PORT, () => {
    console.log(`Inventory service listening on port ${PORT}`);
  });
}

start().catch(console.error);