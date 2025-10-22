#!/bin/bash
# scripts/setup-ec2.sh
# Run this script on your EC2 instance to set it up for deployment

set -e

echo "Setting up EC2 instance for microservices deployment..."

# Update system packages
echo "Updating system packages..."
sudo apt-get update
sudo apt-get upgrade -y

# Install Docker
echo "Installing Docker..."
if ! command -v docker &> /dev/null; then
    curl -fsSL https://get.docker.com -o get-docker.sh
    sudo sh get-docker.sh
    sudo usermod -aG docker $USER
    rm get-docker.sh
    echo "Docker installed successfully"
else
    echo "Docker is already installed"
fi

# Install Docker Compose
echo "Installing Docker Compose..."
if ! command -v docker-compose &> /dev/null; then
    sudo curl -L "https://github.com/docker/compose/releases/latest/download/docker-compose-$(uname -s)-$(uname -m)" -o /usr/local/bin/docker-compose
    sudo chmod +x /usr/local/bin/docker-compose
    echo "Docker Compose installed successfully"
else
    echo "Docker Compose is already installed"
fi

# Install AWS CLI
echo "Installing AWS CLI..."
if ! command -v aws &> /dev/null; then
    curl "https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip" -o "awscliv2.zip"
    sudo apt-get install -y unzip
    unzip awscliv2.zip
    sudo ./aws/install
    rm -rf aws awscliv2.zip
    echo "AWS CLI installed successfully"
else
    echo "AWS CLI is already installed"
fi

# Install other useful tools
echo "Installing additional tools..."
sudo apt-get install -y curl wget git htop vim

# Configure AWS CLI (you'll need to run aws configure manually)
echo "Please run 'aws configure' to set up your AWS credentials"

# Create directories
echo "Creating application directories..."
mkdir -p ~/deployment
mkdir -p ~/scripts
mkdir -p ~/logs

# Set up log rotation
echo "Setting up log rotation..."
sudo tee /etc/logrotate.d/docker-containers > /dev/null <<EOF
/home/$USER/logs/*.log {
    daily
    rotate 7
    compress
    delaycompress
    missingok
    notifempty
    create 0644 $USER $USER
}
EOF

# Configure Docker daemon for production
echo "Configuring Docker daemon..."
sudo mkdir -p /etc/docker
sudo tee /etc/docker/daemon.json > /dev/null <<EOF
{
    "log-driver": "json-file",
    "log-opts": {
        "max-size": "10m",
        "max-file": "3"
    },
    "storage-driver": "overlay2"
}
EOF

sudo systemctl restart docker

# Enable Docker to start on boot
sudo systemctl enable docker

# Set up firewall (UFW)
echo "Configuring firewall..."
sudo ufw --force enable
sudo ufw allow 22/tcp    # SSH
sudo ufw allow 80/tcp    # HTTP
sudo ufw allow 443/tcp   # HTTPS
sudo ufw reload

# Create a systemd service for automatic container restart
echo "Creating systemd service for container management..."
sudo tee /etc/systemd/system/microservices.service > /dev/null <<EOF
[Unit]
Description=Microservices Docker Compose Application
Requires=docker.service
After=docker.service

[Service]
Type=oneshot
RemainAfterExit=yes
WorkingDirectory=/home/$USER/deployment
ExecStart=/usr/local/bin/docker-compose up -d
ExecStop=/usr/local/bin/docker-compose down
TimeoutStartSec=0

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl daemon-reload
sudo systemctl enable microservices.service

# Create health check script
cat > ~/scripts/health-check.sh << 'EOF'
#!/bin/bash
services=("3001" "3002" "3003" "3004" "3005" "3009")
all_healthy=true

for port in "${services[@]}"; do
    if curl -f http://localhost:$port/health > /dev/null 2>&1; then
        echo "✓ Service on port $port is healthy"
    else
        echo "✗ Service on port $port is down"
        all_healthy=false
    fi
done

if [ "$all_healthy" = false ]; then
    exit 1
fi
EOF

chmod +x ~/scripts/health-check.sh

# Add cron job for health checks
echo "Setting up health check cron job..."
(crontab -l 2>/dev/null; echo "*/5 * * * * ~/scripts/health-check.sh >> ~/logs/health-check.log 2>&1") | crontab -

echo ""
echo "=========================================="
echo "EC2 Setup Complete!"
echo "=========================================="
echo ""
echo "Next steps:"
echo "1. Run 'aws configure' to set up AWS credentials"
echo "2. Log out and log back in for Docker group changes to take effect"
echo "3. Test Docker: docker run hello-world"
echo "4. Set up GitHub Actions secrets with this EC2 instance details"
echo ""
echo "Installed versions:"
docker --version
docker-compose --version
aws --version
echo ""