#!/bin/bash
# scripts/setup-ecr.sh
# Run this script once to create ECR repositories

set -e

# Configuration
AWS_REGION="us-east-1"
SERVICES=(
    "user-service"
    "product-service"
    "order-service"
    "payment-service"
    "inventory-service"
    "bootstrap-service"
)

echo "Creating ECR repositories in region: $AWS_REGION"

for service in "${SERVICES[@]}"; do
    echo "Creating repository for $service..."
    
    # Create repository if it doesn't exist
    aws ecr describe-repositories --repository-names $service --region $AWS_REGION 2>/dev/null || \
    aws ecr create-repository \
        --repository-name $service \
        --region $AWS_REGION \
        --image-scanning-configuration scanOnPush=true \
        --encryption-configuration encryptionType=AES256
    
    # Set lifecycle policy to keep only last 10 images
    aws ecr put-lifecycle-policy \
        --repository-name $service \
        --region $AWS_REGION \
        --lifecycle-policy-text '{
            "rules": [
                {
                    "rulePriority": 1,
                    "description": "Keep only last 10 images",
                    "selection": {
                        "tagStatus": "any",
                        "countType": "imageCountMoreThan",
                        "countNumber": 10
                    },
                    "action": {
                        "type": "expire"
                    }
                }
            ]
        }'
    
    echo "✓ Repository $service created/verified"
done

echo ""
echo "All ECR repositories are set up!"
echo ""
echo "Repository URLs:"
AWS_ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
for service in "${SERVICES[@]}"; do
    echo "  $service: $AWS_ACCOUNT_ID.dkr.ecr.$AWS_REGION.amazonaws.com/$service"
done