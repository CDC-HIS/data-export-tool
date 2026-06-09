#!/bin/bash
set -euo pipefail

# Build ExportTool as a single-file AppImage targeting Ubuntu 20.04.
# Requires: docker, internet (only at build time; users run the AppImage offline).

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

IMAGE_NAME="export-tool-appimage"
APPIMAGE_NAME="ExportTool-1.0-x86_64.AppImage"

cd "$PROJECT_ROOT"

# Clean previous outputs
rm -f "$APPIMAGE_NAME"
rm -rf AppDir

echo "==> Building Docker image (this may take several minutes on first run)..."
docker build -f scripts/Dockerfile.appimage -t "$IMAGE_NAME" .

echo "==> Running build inside container..."
CONTAINER_ID=$(docker create "$IMAGE_NAME")
docker start -a "$CONTAINER_ID"

echo "==> Copying AppImage out of container..."
docker cp "$CONTAINER_ID:/app/$APPIMAGE_NAME" "./$APPIMAGE_NAME"

# Clean up
docker rm "$CONTAINER_ID" > /dev/null 2>&1

chmod +x "./$APPIMAGE_NAME"
sudo chown "$USER:$USER" "./$APPIMAGE_NAME" 2>/dev/null || true

echo ""
echo "==> Build complete."
echo "    Output: $PROJECT_ROOT/$APPIMAGE_NAME"
echo ""
echo "Distribute this single file to users. To run:"
echo "    chmod +x $APPIMAGE_NAME"
echo "    ./$APPIMAGE_NAME"
