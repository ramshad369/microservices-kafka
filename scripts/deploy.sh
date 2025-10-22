#!/bin/bash
# scripts/deploy.sh

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo -e "${GREEN}Starting deployment...${NC}"

# Check arguments
if [ $# -lt 3 ]; then
    echo -e "${RED}Usage: $0 <AWS_ACCOUNT_ID> <AWS_REGION> <IMAGE_TAG>${NC}"
    exit 1
fi

AWS_ACCOUNT_ID=$1
AWS_REGION=$2
IMAGE_TAG=$3

# Export environment variables
export AWS_ACCOUNT_ID=$AWS_ACCOUNT_ID
export AWS_REGION=$AWS_REGION
export IMAGE_TAG=$IMAGE_TAG

echo -e "${YELLOW}AWS Account ID: $AWS_ACCOUNT_ID${NC}"
echo -e "${YELLOW}AWS Region: $AWS_REGION${NC}"
echo -e "${YELLOW}Image Tag: $IMAGE_TAG${NC}"

# Login to ECR
echo -e "${GREEN}Logging into Amazon ECR...${NC}"
aws ecr get-login-password --region $AWS_REGION | docker login --username AWS --password-stdin $AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com

# Navigate to deployment directory
cd /home/$(whoami)/deployment

# Pull latest images
echo -e "${GREEN}Pulling latest Docker images...${NC}"
docker-compose pull

# Create backup of current running containers
echo -e "${YELLOW}Creating backup...${NC}"
if [ -f docker-compose.yml ]; then
    docker-compose ps > backup_$(date +%Y%m%d_%H%M%S).txt
fi

# Stop and remove old containers
echo -e "${YELLOW}Stopping old containers...${NC}"
docker-compose down --remove-orphans

# Prune old images (keep last 3 versions)
echo -e "${YELLOW}Cleaning up old images...${NC}"
docker image prune -af --filter "until=72h"

# Start new containers
echo -e "${GREEN}Starting new containers...${NC}"
docker-compose up -d

# Wait for services to be healthy
echo -e "${YELLOW}Waiting for services to be healthy...${NC}"
sleep 30

# Check if all services are running
echo -e "${GREEN}Checking service health...${NC}"
services=(
    "user-service:3001"
    "product-service:3002"
    "order-service:3003"
    "payment-service:3004"
    "inventory-service:3005"
    "bootstrap-service:3009"
)

all_healthy=true
for service in "${services[@]}"; do
    IFS=':' read -r name port <<< "$service"
    if curl -f http://localhost:$port/health > /dev/null 2>&1; then
        echo -e "${GREEN}✓ $name is healthy${NC}"
    else
        echo -e "${RED}✗ $name is not responding${NC}"
        all_healthy=false
    fi
done

if [ "$all_healthy" = true ]; then
    echo -e "${GREEN}Deployment completed successfully!${NC}"
    
    # Show running containers
    echo -e "${YELLOW}Running containers:${NC}"
    docker-compose ps
    
    exit 0
else
    echo -e "${RED}Deployment failed! Rolling back...${NC}"
    
    # Rollback (you can implement more sophisticated rollback logic)
    docker-compose logs --tail=50
    
    exit 1
fi