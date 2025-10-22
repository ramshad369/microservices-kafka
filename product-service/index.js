// product-service/index.js
const express = require('express');
const mongoose = require('mongoose');
const redis = require('redis');
const { Kafka } = require('kafkajs');

const app = express();
app.use(express.json());

const PORT = process.env.PORT || 3002;

// MongoDB Connection
mongoose.connect(process.env.MONGO_URL);

// Product Schema
const productSchema = new mongoose.Schema({
  name: { type: String, required: true },
  description: String,
  price: { type: Number, required: true },
  category: String,
  stock: { type: Number, default: 0 },
  createdAt: { type: Date, default: Date.now },
});

const Product = mongoose.model('Product', productSchema);

// Redis Connection
const redisClient = redis.createClient({
  url: process.env.REDIS_URL,
});
redisClient.connect();

// Kafka Setup
const kafka = new Kafka({
  clientId: 'product-service',
  brokers: [process.env.KAFKA_BROKER],
});

const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'product-service-group' });

// Kafka Producer
async function publishEvent(topic, message) {
  await producer.send({
    topic,
    messages: [{ value: JSON.stringify(message) }],
  });
}

// Kafka Consumer - Listen to order events
async function setupConsumer() {
  await consumer.connect();
  await consumer.subscribe({ topic: 'order-events', fromBeginning: false });
  
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const event = JSON.parse(message.value.toString());
      
      if (event.type === 'ORDER_CREATED') {
        // Update product stock when order is created
        const { items } = event.data;
        for (const item of items) {
          await Product.findByIdAndUpdate(item.productId, {
            $inc: { stock: -item.quantity },
          });
          // Invalidate cache
          await redisClient.del(`product:${item.productId}`);
        }
        console.log('Product stock updated for order');
      }
    },
  });
}

// Routes
app.post('/api/products', async (req, res) => {
  try {
    const product = new Product(req.body);
    await product.save();
    
    // Cache the product
    await redisClient.setEx(`product:${product._id}`, 3600, JSON.stringify(product));
    
    // Publish event
    await publishEvent('product-events', {
      type: 'PRODUCT_CREATED',
      data: { productId: product._id, name: product.name, quantity:product.stock },
    });
    
    res.status(201).json(product);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.get('/api/products', async (req, res) => {
  try {
    const { category } = req.query;
    const query = category ? { category } : {};
    
    const products = await Product.find(query);
    res.json(products);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.get('/api/products/:id', async (req, res) => {
  try {
    const { id } = req.params;
    
    // Check cache first
    const cached = await redisClient.get(`product:${id}`);
    if (cached) {
      return res.json(JSON.parse(cached));
    }
    
    const product = await Product.findById(id);
    
    if (!product) {
      return res.status(404).json({ error: 'Product not found' });
    }
    
    // Cache the result
    await redisClient.setEx(`product:${id}`, 3600, JSON.stringify(product));
    
    res.json(product);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.put('/api/products/:id', async (req, res) => {
  try {
    const { id } = req.params;
    const product = await Product.findByIdAndUpdate(id, req.body, { new: true });
    
    if (!product) {
      return res.status(404).json({ error: 'Product not found' });
    }
    
    // Invalidate cache
    await redisClient.del(`product:${id}`);
    
    // Publish event
    await publishEvent('product-events', {
      type: 'PRODUCT_UPDATED',
      data: { productId: product._id, quantity:product.stock },
    });
    
    res.json(product);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.delete('/api/products/:id', async (req, res) => {
  try {
    const { id } = req.params;
    await Product.findByIdAndDelete(id);
    
    // Invalidate cache
    await redisClient.del(`product:${id}`);
    
    // Publish event
    await publishEvent('product-events', {
      type: 'PRODUCT_DELETED',
      data: { productId: id },
    });
    
    res.json({ message: 'Product deleted successfully' });
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

app.post('/api/products/:id/stock', async (req, res) => {
  try {
    const { id } = req.params;
    const { quantity } = req.body;
    
    const product = await Product.findByIdAndUpdate(
      id,
      { $inc: { stock: quantity } },
      { new: true }
    );
    
    if (!product) {
      return res.status(404).json({ error: 'Product not found' });
    }
    
    // Invalidate cache
    await redisClient.del(`product:${id}`);
    
    res.json(product);
  } catch (error) {
    res.status(500).json({ error: error.message });
  }
});

// Start server
async function start() {
  await producer.connect();
  await setupConsumer();
  
  app.listen(PORT, () => {
    console.log(`Product service listening on port ${PORT}`);
  });
}

start().catch(console.error);