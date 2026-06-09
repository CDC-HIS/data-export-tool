#!/bin/bash

# Get absolute path to the current directory
CURRENT_DIR=$(pwd)
ICON_PATH="$CURRENT_DIR/moh.png"
EXEC_PATH="$CURRENT_DIR/dist/ExportTool"
DESKTOP_FILE="$CURRENT_DIR/ExportTool.desktop"

# Check if the executable exists
if [ ! -f "$EXEC_PATH" ]; then
    echo "Error: Executable not found at $EXEC_PATH"
    echo "Please run ./scripts/legacy/build_docker.sh first."
    exit 1
fi

# Create the .desktop file
cat > "$DESKTOP_FILE" <<EOF
[Desktop Entry]
Name=Export Tool
Comment=Data Extraction Tool
Exec=$EXEC_PATH
Icon=$ICON_PATH
Terminal=false
Type=Application
Categories=Utility;Application;
EOF

# Make it executable (trusted)
chmod +x "$DESKTOP_FILE"

echo "Desktop shortcut created at: $DESKTOP_FILE"
echo "You can double-click this file to launch the application with the icon."
echo "To install it to your system menu, run:"
echo "cp $DESKTOP_FILE ~/.local/share/applications/"
