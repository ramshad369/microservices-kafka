#!/bin/bash
# scripts/rollback.sh
# Rollback to a previous deployment

set -e

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

echo -e "${BLUE}=== Deployment Rollback Tool ===${NC}"
echo ""

# Check if running in deployment directory
if [ ! -f "docker-compose.yml" ]; then
    echo -e "${RED}Error: Must run from deployment directory${NC}"
    exit 1
fi

# Function to list available image tags
list_available_versions() {
    echo -e "${YELLOW}Available versions for rollback:${NC}"
    echo ""
    
    # Get AWS account ID and region from environment or prompt
    AWS_ACCOUNT_ID=${AWS_ACCOUNT_ID:-$(aws sts get-caller-identity --query Account --output text)}
    AWS_REGION=${AWS_REGION:-us-east-1}
    
    services=("user-service" "product-service" "order-service" "payment-service" "inventory-service" "bootstrap-service")
    
    echo "Fetching image tags from ECR..."
    for service in "${services[@]}"; do
        echo ""
        echo -e "${BLUE}$service:${NC}"
        aws ecr describe-images \
            --repository-name $service \
            --region $AWS_REGION \
            --query 'sort_by(imageDetails,& imagePushedAt)[*].[imageTags[0], imagePushedAt]' \
            --output table | tail -10
    done
}

# Function to get current versions
get_current_versions() {
    echo -e "${YELLOW}Current running versions:${NC}"
    echo ""
    
    docker-compose ps --format "table {{.Service}}\t{{.Image}}" | grep -v "IMAGE"
}

# Function to create backup before rollback
create_backup() {
    local backup_dir=~/backups/rollback_$(date +%Y%m%d_%H%M%S)
    mkdir -p $backup_dir
    
    echo -e "${YELLOW}Creating backup...${NC}"
    
    # Backup current compose file
    cp docker-compose.yml $backup_dir/
    
    # Backup current container list
    docker-compose ps > $backup_dir/containers_backup.txt
    
    # Backup logs
    for service in user-service product-service order-service payment-service inventory-service; do
        docker logs $service > $backup_dir/${service}_backup.log 2>&1 || true
    done
    
    echo -e "${GREEN}Backup created at: $backup_dir${NC}"
    echo $backup_dir
}

# Function to perform rollback
perform_rollback() {
    local image_tag=$1
    
    if [ -z "$image_tag" ]; then
        echo -e "${RED}Error: Image tag is required${NC}"
        return 1
    fi
    
    echo -e "${YELLOW}Rolling back to version: $image_tag${NC}"
    echo ""
    
    # Confirm rollback
    read -p "Are you sure you want to rollback? (yes/no): " confirm
    if [ "$confirm" != "yes" ]; then
        echo "Rollback cancelled"
        return 1
    fi
    
    # Create backup
    backup_dir=$(create_backup)
    
    # Update environment variable
    export IMAGE_TAG=$image_tag
    export AWS_ACCOUNT_ID=${AWS_ACCOUNT_ID:-$(aws sts get-caller-identity --query Account --output text)}
    export AWS_REGION=${AWS_REGION:-us-east-1}
    
    # Login to ECR
    echo -e "${YELLOW}Logging into ECR...${NC}"
    aws ecr get-login-password --region $AWS_REGION | \
        docker login --username AWS --password-stdin \
        $AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com
    
    # Pull images
    echo -e "${YELLOW}Pulling images...${NC}"
    docker-compose pull
    
    # Stop current containers
    echo -e "${YELLOW}Stopping current containers...${NC}"
    docker-compose down
    
    # Start with old images
    echo -e "${YELLOW}Starting containers with version $image_tag...${NC}"
    docker-compose up -d
    
    # Wait for services to start
    echo -e "${YELLOW}Waiting for services to start...${NC}"
    sleep 30
    
    # Health check
    echo -e "${YELLOW}Performing health check...${NC}"
    if ~/scripts/health-check.sh; then
        echo -e "${GREEN}Rollback successful!${NC}"
        echo ""
        echo "Current status:"
        docker-compose ps
        return 0
    else
        echo -e "${RED}Rollback failed! Health check did not pass.${NC}"
        echo "Backup location: $backup_dir"
        echo "You may need to investigate and restore manually."
        return 1
    fi
}

# Function to rollback specific service
rollback_service() {
    local service_name=$1
    local image_tag=$2
    
    if [ -z "$service_name" ] || [ -z "$image_tag" ]; then
        echo -e "${RED}Error: Service name and image tag are required${NC}"
        return 1
    fi
    
    echo -e "${YELLOW}Rolling back $service_name to version: $image_tag${NC}"
    
    # Confirm rollback
    read -p "Rollback $service_name? (yes/no): " confirm
    if [ "$confirm" != "yes" ]; then
        echo "Rollback cancelled"
        return 1
    fi
    
    # Get image URL
    AWS_ACCOUNT_ID=${AWS_ACCOUNT_ID:-$(aws sts get-caller-identity --query Account --output text)}
    AWS_REGION=${AWS_REGION:-us-east-1}
    IMAGE_URL="$AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com/$service_name:$image_tag"
    
    # Stop service
    docker-compose stop $service_name
    
    # Pull old image
    docker pull $IMAGE_URL
    
    # Update and restart service
    docker-compose up -d $service_name
    
    # Wait and check
    sleep 10
    if docker-compose ps $service_name | grep -q "Up"; then
        echo -e "${GREEN}Service $service_name rolled back successfully!${NC}"
        return 0
    else
        echo -e "${RED}Service $service_name failed to start!${NC}"
        docker-compose logs $service_name
        return 1
    fi
}

# Function to show rollback history
show_history() {
    echo -e "${YELLOW}Recent backups:${NC}"
    echo ""
    ls -lht ~/backups/ | head -10
}

# Main menu
show_menu() {
    echo -e "${BLUE}Rollback Options:${NC}"
    echo "1. List available versions"
    echo "2. Show current versions"
    echo "3. Rollback all services"
    echo "4. Rollback specific service"
    echo "5. Show rollback history"
    echo "6. Exit"
    echo ""
}

# Main script
main() {
    while true; do
        show_menu
        read -p "Select option (1-6): " option
        
        case $option in
            1)
                list_available_versions
                echo ""
                ;;
            2)
                get_current_versions
                echo ""
                ;;
            3)
                read -p "Enter image tag to rollback to: " tag
                perform_rollback $tag
                echo ""
                ;;
            4)
                read -p "Enter service name: " service
                read -p "Enter image tag: " tag
                rollback_service $service $tag
                echo ""
                ;;
            5)
                show_history
                echo ""
                ;;
            6)
                echo "Exiting..."
                exit 0
                ;;
            *)
                echo -e "${RED}Invalid option${NC}"
                echo ""
                ;;
        esac
    done
}

# If arguments provided, use them directly
if [ $# -eq 1 ]; then
    # Rollback all to specific version
    perform_rollback $1
elif [ $# -eq 2 ]; then
    # Rollback specific service
    rollback_service $1 $2
else
    # Show interactive menu
    main
fi