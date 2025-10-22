#!/bin/bash
# scripts/monitor.sh
# Comprehensive monitoring script for microservices

set -e

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

# Configuration
LOG_FILE=~/logs/monitor.log
ALERT_EMAIL=""  # Set your email for alerts

echo -e "${BLUE}=== Microservices Health Monitor ===${NC}"
echo "Timestamp: $(date)"
echo ""

# Function to check service health
check_service_health() {
    local service_name=$1
    local port=$2
    local endpoint=${3:-/health}
    
    if curl -sf http://localhost:$port$endpoint > /dev/null 2>&1; then
        echo -e "${GREEN}✓ $service_name (port $port) - HEALTHY${NC}"
        return 0
    else
        echo -e "${RED}✗ $service_name (port $port) - UNHEALTHY${NC}"
        return 1
    fi
}

# Function to check container status
check_container() {
    local container_name=$1
    local status=$(docker inspect -f '{{.State.Status}}' $container_name 2>/dev/null)
    
    if [ "$status" == "running" ]; then
        echo -e "${GREEN}✓ Container $container_name - RUNNING${NC}"
        return 0
    else
        echo -e "${RED}✗ Container $container_name - $status${NC}"
        return 1
    fi
}

# Function to check resource usage
check_resources() {
    echo -e "${YELLOW}Resource Usage:${NC}"
    
    # CPU Usage
    cpu_usage=$(top -bn1 | grep "Cpu(s)" | awk '{print $2}' | cut -d'%' -f1)
    echo "  CPU: ${cpu_usage}%"
    
    # Memory Usage
    mem_usage=$(free | grep Mem | awk '{printf("%.2f", $3/$2 * 100.0)}')
    echo "  Memory: ${mem_usage}%"
    
    # Disk Usage
    disk_usage=$(df -h / | awk 'NR==2 {print $5}' | cut -d'%' -f1)
    echo "  Disk: ${disk_usage}%"
    
    # Docker disk usage
    echo ""
    echo -e "${YELLOW}Docker Storage:${NC}"
    docker system df
    
    # Alert if resources are critical
    if (( $(echo "$cpu_usage > 80" | bc -l) )); then
        echo -e "${RED}WARNING: High CPU usage!${NC}"
    fi
    
    if (( $(echo "$mem_usage > 80" | bc -l) )); then
        echo -e "${RED}WARNING: High memory usage!${NC}"
    fi
    
    if [ "$disk_usage" -gt 80 ]; then
        echo -e "${RED}WARNING: High disk usage!${NC}"
    fi
}

# Function to check database connections
check_databases() {
    echo ""
    echo -e "${YELLOW}Database Status:${NC}"
    
    # PostgreSQL
    if docker exec postgres pg_isready -U user_app > /dev/null 2>&1; then
        echo -e "${GREEN}✓ PostgreSQL - READY${NC}"
    else
        echo -e "${RED}✗ PostgreSQL - NOT READY${NC}"
    fi
    
    # MongoDB
    if docker exec mongo mongosh --eval "db.adminCommand('ping')" > /dev/null 2>&1; then
        echo -e "${GREEN}✓ MongoDB - READY${NC}"
    else
        echo -e "${RED}✗ MongoDB - NOT READY${NC}"
    fi
    
    # MySQL (Order)
    if docker exec mysql mysqladmin ping -h localhost -u root -ppassword > /dev/null 2>&1; then
        echo -e "${GREEN}✓ MySQL (Order) - READY${NC}"
    else
        echo -e "${RED}✗ MySQL (Order) - NOT READY${NC}"
    fi
    
    # MySQL (Payment)
    if docker exec mysql-payment mysqladmin ping -h localhost -u root -ppassword > /dev/null 2>&1; then
        echo -e "${GREEN}✓ MySQL (Payment) - READY${NC}"
    else
        echo -e "${RED}✗ MySQL (Payment) - NOT READY${NC}"
    fi
    
    # Redis
    if docker exec redis redis-cli ping > /dev/null 2>&1; then
        echo -e "${GREEN}✓ Redis - READY${NC}"
    else
        echo -e "${RED}✗ Redis - NOT READY${NC}"
    fi
}

# Function to check Kafka
check_kafka() {
    echo ""
    echo -e "${YELLOW}Kafka Status:${NC}"
    
    # Check Zookeeper
    if docker exec zookeeper zkServer.sh status > /dev/null 2>&1; then
        echo -e "${GREEN}✓ Zookeeper - RUNNING${NC}"
    else
        echo -e "${RED}✗ Zookeeper - NOT RUNNING${NC}"
    fi
    
    # Check Kafka broker
    if docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092 > /dev/null 2>&1; then
        echo -e "${GREEN}✓ Kafka Broker - READY${NC}"
    else
        echo -e "${RED}✗ Kafka Broker - NOT READY${NC}"
    fi
}

# Function to show recent errors
show_recent_errors() {
    echo ""
    echo -e "${YELLOW}Recent Errors (last 10):${NC}"
    
    for service in user-service product-service order-service payment-service inventory-service; do
        errors=$(docker logs $service 2>&1 | grep -i "error\|exception\|failed" | tail -5)
        if [ ! -z "$errors" ]; then
            echo -e "${RED}$service:${NC}"
            echo "$errors"
            echo ""
        fi
    done
}

# Function to check network connectivity
check_network() {
    echo ""
    echo -e "${YELLOW}Network Status:${NC}"
    
    # Check internet connectivity
    if ping -c 1 google.com > /dev/null 2>&1; then
        echo -e "${GREEN}✓ Internet connectivity - OK${NC}"
    else
        echo -e "${RED}✗ Internet connectivity - FAILED${NC}"
    fi
    
    # Check Docker network
    if docker network inspect microservices-network > /dev/null 2>&1; then
        echo -e "${GREEN}✓ Docker network - EXISTS${NC}"
    else
        echo -e "${RED}✗ Docker network - MISSING${NC}"
    fi
}

# Main monitoring routine
main() {
    echo -e "${BLUE}1. Checking Services...${NC}"
    echo ""
    
    all_healthy=true
    
    # Check all microservices
    check_service_health "User Service" 3001 || all_healthy=false
    check_service_health "Product Service" 3002 || all_healthy=false
    check_service_health "Order Service" 3003 || all_healthy=false
    check_service_health "Payment Service" 3004 || all_healthy=false
    check_service_health "Inventory Service" 3005 || all_healthy=false
    check_service_health "Bootstrap Service" 3009 || all_healthy=false
    
    echo ""
    echo -e "${BLUE}2. Checking Containers...${NC}"
    echo ""
    
    # Check container status
    for container in nginx user-service product-service order-service payment-service inventory-service bootstrap-service; do
        check_container $container || all_healthy=false
    done
    
    echo ""
    echo -e "${BLUE}3. Checking Databases...${NC}"
    check_databases
    
    echo ""
    echo -e "${BLUE}4. Checking Message Queue...${NC}"
    check_kafka
    
    echo ""
    echo -e "${BLUE}5. Checking Network...${NC}"
    check_network
    
    echo ""
    echo -e "${BLUE}6. Checking Resources...${NC}"
    echo ""
    check_resources
    
    # Show errors if any
    if [ "$all_healthy" = false ]; then
        show_recent_errors
    fi
    
    echo ""
    echo -e "${BLUE}==================================${NC}"
    
    # Final status
    if [ "$all_healthy" = true ]; then
        echo -e "${GREEN}Overall Status: ALL SYSTEMS OPERATIONAL${NC}"
        exit 0
    else
        echo -e "${RED}Overall Status: ISSUES DETECTED${NC}"
        echo "Check the logs above for details"
        exit 1
    fi
}

# Run monitoring
main 2>&1 | tee -a $LOG_FILE

# Optional: Send email alert if issues detected
if [ $? -ne 0 ] && [ ! -z "$ALERT_EMAIL" ]; then
    echo "Sending alert email..."
    tail -50 $LOG_FILE | mail -s "Microservices Health Alert" $ALERT_EMAIL
fi