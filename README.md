<!--
    telax-node
    README.md    2026-12-31
     ______     __  __     ______     ______     __     __
    /\  ___\   /\ \_\ \   /\  ___\   /\___  \   /\ \  _ \ \
    \ \___  \  \ \  __ \  \ \  __\   \/_/  /__  \ \ \/ ".\ \
     \/\_____\  \ \_\ \_\  \ \_____\   /\_____\  \ \__/".~\_\
      \/_____/   \/_/\/_/   \/_____/   \/_____/   \/_/   \/_/.com

    @link    : https://github.com/shezw/telax-node
    @author  : shezw
    @email   : hello@shezw.com
-->

# telax-node

Multi-GPU Compute Worker Daemon, Hermetic Capability Pack Runner, and LAN `16 MiB` Chunked P2P Model/Asset Seeder for **TelaX Studio**.

## Supported Worker Targets (`CGO_ENABLED=0`)

- `windows/amd64` (`windows-x64` — NVIDIA CUDA)
- `darwin/arm64` (`macos-arm64` — Apple Silicon MPS / Metal)
- `linux/amd64` (`linux-x64` — NVIDIA CUDA / AMD ROCm)

## Quick Start

```sh
# Pair with TelaX Hub using a 6-digit PIN or personalized telax-pair:// URI and enable LAN model seeding
go run ./cmd/telax-node join --hub 192.168.100.10:8788 --pin 482-915 --share-dir ./shared_models
```
