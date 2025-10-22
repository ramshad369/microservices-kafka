# Use this Dockerfile in each service directory
FROM node:18-alpine

WORKDIR /app

COPY package*.json ./

RUN npm install

COPY . .

EXPOSE 3001

COPY scripts/wait-for-it.sh ./ 
RUN chmod +x ./wait-for-it.sh

CMD ["sh", "./wait-for-it.sh", "kafka:9092", "--", "node", "index.js"]
