#!/usr/bin/env bash
# =============================================================================
# install_pig.sh  –  Install Apache Pig inside the logetl-namenode container
#
# Run this ONCE after `docker compose up -d`:
#   bash pig/install_pig.sh
#
# This is needed because the apache/hadoop:3 base image does not ship Pig.
# After running this script, `docker exec logetl-namenode pig -version` should work.
# =============================================================================
set -euo pipefail

CONTAINER="logetl-namenode"
PIG_VERSION="0.17.0"
PIG_MIRROR="https://downloads.apache.org/pig/pig-${PIG_VERSION}/pig-${PIG_VERSION}.tar.gz"
PIG_INSTALL_DIR="/opt/pig"

echo "==> Installing Apache Pig ${PIG_VERSION} into container '${CONTAINER}'..."

# Download and extract Pig into the container
docker exec "${CONTAINER}" bash -c "
  set -e
  if command -v pig &>/dev/null; then
    echo 'Pig already installed: '$(pig -version 2>&1 | head -1)
    exit 0
  fi
  echo 'Downloading Apache Pig ${PIG_VERSION}...'
  cd /tmp
  curl -fsSL '${PIG_MIRROR}' -o pig.tar.gz
  tar -xzf pig.tar.gz
  mv pig-${PIG_VERSION} ${PIG_INSTALL_DIR}
  rm pig.tar.gz
  # Create symlink so 'pig' is on PATH
  ln -sf ${PIG_INSTALL_DIR}/bin/pig /usr/local/bin/pig
  echo 'Pig installed successfully.'
  pig -version 2>&1 | head -1
"

echo "==> Done. Verify with: docker exec ${CONTAINER} pig -version"
