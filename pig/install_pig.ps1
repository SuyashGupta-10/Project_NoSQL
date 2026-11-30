# Install Apache Pig inside the logetl-namenode container (Windows PowerShell)
# Run ONCE after `docker compose up -d`
# After this, the Pig pipeline will be available in the logetl menu.

$CONTAINER = "logetl-namenode"
$PIG_VERSION = "0.17.0"
$PIG_MIRROR = "https://downloads.apache.org/pig/pig-${PIG_VERSION}/pig-${PIG_VERSION}.tar.gz"
$PIG_INSTALL_DIR = "/opt/pig"

Write-Host "==> Installing Apache Pig $PIG_VERSION into container '$CONTAINER'..."

$script = @"
set -e
if command -v pig > /dev/null 2>&1; then
  echo 'Pig already installed: '
  pig -version 2>&1 | head -1
  exit 0
fi
echo 'Downloading Apache Pig $PIG_VERSION...'
cd /tmp
curl -fsSL '$PIG_MIRROR' -o pig.tar.gz
tar -xzf pig.tar.gz
mv pig-$PIG_VERSION $PIG_INSTALL_DIR
rm pig.tar.gz
ln -sf $PIG_INSTALL_DIR/bin/pig /usr/local/bin/pig
echo 'Pig installed successfully.'
pig -version 2>&1 | head -1
"@

docker exec $CONTAINER bash -c $script

Write-Host "==> Done. Verify with: docker exec $CONTAINER pig -version"
Write-Host "==> You can now run: python -m logetl run --pipeline pig --batch-size 500000"
