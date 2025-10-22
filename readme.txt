# Microservices E-Commerce Platform

A complete microservices architecture built with Node.js, Express, Docker, Kafka, and multiple databases.

## Architecture Overview

### Services
- **User Service** - PostgreSQL database for user management
- **Product Service** - MongoDB for product catalog
- **Order Service** - MySQL for order management
- **Payment Service** - MySQL for payment processing
- **Inventory Service** - Redis for real-time inventory tracking

### Infrastructure
- **Nginx** - API Gateway for routing requests
- **Kafka** - Event-driven communication between services
- **Redis** - Caching layer across all services
- **Zookeeper** - Kafka coordination

## Project Structure

```
microservices-ecommerce/
├── docker-compose.yml
├── nginx/
│   └── nginx.conf
├── user-service/
│   ├── Dockerfile
│   ├── package.json
│   └── index.js
├── product-service/
│   ├── Dockerfile
│   ├── package.json
│   └── index.js
├── order-service/
│   ├── Dockerfile
│   ├── package.json
│   └── index.js
├── payment-service/
│   ├── Dockerfile
│   ├── package.json
│   └── index.js
└── inventory-service/
    ├── Dockerfile
    ├── package.json
    └── index.js
```

## Setup Instructions

### Prerequisites
- Docker & Docker Compose installed
- Node.js 18+ (for local development)
- Git

### Step 1: Create Project Structure

```bash
mkdir microservices-ecommerce
cd microservices-ecommerce

# Create service directories
mkdir -p user-service product-service order-service payment-service inventory-service nginx
```

### Step 2: Add Files to Each Directory

**For each service directory**, create:
1. `Dockerfile` (use the template provided)
2. `package.json` (use the service-specific version)
3. `index.js` (use the service-specific code)

**For nginx directory**, create:
1. `nginx.conf` (use the provided configuration)

**In the root directory**, create:
1. `docker-compose.yml`

### Step 3: Update Dockerfile Ports

Edit the Dockerfile in each service to expose the correct port:
- user-service: `EXPOSE 3001`
- product-service: `EXPOSE 3002`
- order-service: `EXPOSE 3003`
- payment-service: `EXPOSE 3004`
- inventory-service: `EXPOSE 3005`

### Step 4: Build and Run

```bash
# Build all services
docker-compose build

# Start all services
docker-compose up -d

# View logs
docker-compose logs -f

# Check service status
docker-compose ps
```

### Step 5: Verify Services

```bash
# Check if all services are running
curl http://localhost/health

# Test user service
curl -X POST http://localhost/api/users/register \
  -H "Content-Type: application/json" \
  -d '{"name":"John Doe","email":"john@example.com","password":"password123"}'

# Test product service
curl -X POST http://localhost/api/products \
  -H "Content-Type: application/json" \
  -d '{"name":"Laptop","description":"High-end laptop","price":1299.99,"category":"Electronics","stock":50}'

# Get all products
curl http://localhost/api/products
```

## API Endpoints

### User Service (Port 3001)
- `POST /api/users/register` - Register new user
- `POST /api/users/login` - User login
- `GET /api/users/:id` - Get user by ID
- `GET /api/users` - Get all users
- `PUT /api/users/:id` - Update user
- `DELETE /api/users/:id` - Delete user

### Product Service (Port 3002)
- `POST /api/products` - Create product
- `GET /api/products` - Get all products
- `GET /api/products/:id` - Get product by ID
- `PUT /api/products/:id` - Update product
- `DELETE /api/products/:id` - Delete product
- `POST /api/products/:id/stock` - Update stock

### Order Service (Port 3003)
- `POST /api/orders` - Create order
- `GET /api/orders/:id` - Get order by ID
- `GET /api/orders/user/:userId` - Get orders by user
- `GET /api/orders` - Get all orders
- `PUT /api/orders/:id/status` - Update order status

### Payment Service (Port 3004)
- `POST /api/payments` - Process payment
- `GET /api/payments/:id` - Get payment by ID
- `GET /api/payments/order/:orderId` - Get payments by order
- `GET /api/payments` - Get all payments
- `POST /api/payments/:id/refund` - Refund payment

### Inventory Service (Port 3005)