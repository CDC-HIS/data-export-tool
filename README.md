# ExportTool

A Tkinter-based data export tool, packaged as a single-file Linux AppImage.

## Building the AppImage (Ubuntu 20.04 target)

The build runs inside Docker, so it works on any host with Docker installed.
Internet is only required **at build time** — the resulting AppImage runs
fully offline on end-user machines.

```bash
./scripts/appimage_build.sh
```

The output is a single file: `ExportTool-1.0-x86_64.AppImage`.

## Distributing to users

Upload the single `.AppImage` file to a file share, USB drive, or wherever
users fetch it. Users do **not** need internet, admin rights, or to install
anything.

### User steps

1. Save `ExportTool-1.0-x86_64.AppImage` somewhere on the machine.
2. Make it executable:
   - In a file manager: right-click → Properties → Permissions → check "Allow executing file as program"
   - Or in a terminal: `chmod +x ExportTool-1.0-x86_64.AppImage`
3. Double-click it, or run `./ExportTool-1.0-x86_64.AppImage` from a terminal.

### Troubleshooting

- **"FUSE not found" or AppImage won't start on Ubuntu 22.04+**:
  Ubuntu 22.04 and later removed `libfuse2` from the default install.
  Either install it (`sudo apt install libfuse2`) or run with
  `./ExportTool-1.0-x86_64.AppImage --appimage-extract-and-run`.
- **Untrusted-launcher prompt on first run**: this is normal for any
  downloaded executable on Linux; the user accepts it once.

## Other build options

The repo also keeps the original build scripts as fallbacks:

- `./scripts/legacy/build_local.sh` — build the `export_distributable/` folder locally with cx_Freeze.
- `./scripts/legacy/build_docker.sh` — build `export_distributable/` inside an Ubuntu 20.04 container.
- `./scripts/legacy/build_pyinstaller.sh` — build a PyInstaller single-file executable (Windows-style; glibc tied to host).

## Original cx_Freeze build (no Docker)

```bash
sudo apt install python3-tk
pip install cx_Freeze
python setup.py build
```

The `export_distributable/` directory will be created.
