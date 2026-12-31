/*
   telax-node
   internal/infrastructure/hardware/probe.go    2026-12-31
    ______     __  __     ______     ______     __     __
   /\  ___\   /\ \_\ \   /\  ___\   /\___  \   /\ \  _ \ \
   \ \___  \  \ \  __ \  \ \  __\   \/_/  /__  \ \ \/ ".\ \
    \/\_____\  \ \_\ \_\  \ \_____\   /\_____\  \ \__/".~\_\
     \/_____/   \/_/\/_/   \/_____/   \/_____/   \/_/   \/_/.com

   @link    : https://github.com/shezw/telax-node
   @author  : shezw
   @email   : hello@shezw.com
*/

// Package hardware probes physical NVIDIA CUDA or Apple Silicon Metal accelerators without CGO.
package hardware

import (
	"context"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/shezw/telax-proto/protocol"
)

// ProbeGPUs detects local GPUs via nvidia-smi (Windows/Linux) or sysctl unified memory (macOS arm64).
func ProbeGPUs(parent context.Context) []protocol.GPUDevice {
	ctx, cancel := context.WithTimeout(parent, 3*time.Second)
	defer cancel()

	if out, err := exec.CommandContext(
		ctx,
		"nvidia-smi",
		"--query-gpu=index,name,memory.total,memory.free",
		"--format=csv,noheader,nounits",
	).Output(); err == nil {
		var gpus []protocol.GPUDevice
		for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
			parts := strings.Split(line, ",")
			if len(parts) < 4 {
				continue
			}
			idx, _ := strconv.Atoi(strings.TrimSpace(parts[0]))
			tot, _ := strconv.ParseInt(strings.TrimSpace(parts[2]), 10, 64)
			free, _ := strconv.ParseInt(strings.TrimSpace(parts[3]), 10, 64)
			if tot > 0 {
				gpus = append(gpus, protocol.GPUDevice{
					Index:        idx,
					Name:         strings.TrimSpace(parts[1]),
					Backend:      "cuda",
					VRAMTotalMB:  tot,
					VRAMFreeMB:   free,
					ActiveEngine: "idle",
				})
			}
		}
		if len(gpus) > 0 {
			return gpus
		}
	}

	if runtime.GOOS == "darwin" && runtime.GOARCH == "arm64" {
		var totalMB int64 = 16384
		if out, err := exec.CommandContext(ctx, "sysctl", "-n", "hw.memsize").Output(); err == nil {
			if bytesVal, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64); err == nil && bytesVal > 0 {
				totalMB = bytesVal / (1024 * 1024)
			}
		}
		return []protocol.GPUDevice{{
			Index:        0,
			Name:         "Apple Silicon Unified GPU",
			Backend:      "mps",
			VRAMTotalMB:  totalMB,
			VRAMFreeMB:   (totalMB * 3) / 4,
			ActiveEngine: "idle",
		}}
	}

	return []protocol.GPUDevice{{
		Index:        0,
		Name:         "Generic Compute Accelerator",
		Backend:      "cpu",
		VRAMTotalMB:  16384,
		VRAMFreeMB:   16384,
		ActiveEngine: "idle",
	}}
}
