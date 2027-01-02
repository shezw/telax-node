/*
   telax-node
   internal/infrastructure/hardware/probe.go    2027-01-01
    ______     __  __     ______     ______     __     __
   /\  ___\   /\ \_\ \   /\  ___\   /\___  \   /\ \  _ \ \
   \ \___  \  \ \  __ \  \ \  __\   \/_/  /__  \ \ \/ ".\ \
    \/\_____\  \ \_\ \_\  \ \_____\   /\_____\  \ \__/".~\_\
     \/_____/   \/_/\/_/   \/_____/   \/_____/   \/_/   \/_/.com

   @link    : https://github.com/shezw/telax-node
   @author  : shezw
   @email   : hello@shezw.com
*/

// Package hardware probes physical NVIDIA CUDA or Apple Silicon Metal accelerators and default compute metrics without CGO.
package hardware

import (
	"context"
	"math"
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

// ProbeDefaultMetrics synthesizes baseline compute types and quantitative metrics for a worker node.
func ProbeDefaultMetrics(parent context.Context, gpus []protocol.GPUDevice, workPath string) protocol.ComputeMetrics {
	if len(gpus) == 0 {
		gpus = ProbeGPUs(parent)
	}
	backend := gpus[0].Backend
	var vramMB int64
	for _, g := range gpus {
		vramMB += g.VRAMTotalMB
	}
	fp16 := 28.5
	switch backend {
	case "cuda":
		fp16 = math.Round((float64(vramMB)/1024.0)*2.75*10) / 10
	case "mps":
		fp16 = math.Round((float64(vramMB)/1024.0)*1.15*10) / 10
	default:
		fp16 = 8.4
	}
	if fp16 < 4.0 {
		fp16 = 4.0
	}
	int8 := math.Round(fp16*2.0*10) / 10
	cores := runtime.NumCPU()
	if cores <= 0 {
		cores = 8
	}
	ramMB := vramMB
	if backend == "cuda" {
		ramMB = 32768
	}
	diskGB := probeDiskFreeGB(parent, workPath)
	computeTypes := []string{backend + "_accel", "video_dit", "image_diffusion", "media_transcode", "p2p_storage"}
	score := int(fp16*25) + int(vramMB/128) + cores*12

	return protocol.ComputeMetrics{
		ComputeTypes:      computeTypes,
		PrimaryBackend:    backend,
		FP16TFLOPS:        fp16,
		INT8TOPS:          int8,
		CPUCores:          cores,
		RAMTotalMB:        ramMB,
		DiskFreeGB:        diskGB,
		BandwidthMbps:     1000,
		MaxConcurrentJobs: 2,
		ComputeScore:      score,
	}
}

func probeDiskFreeGB(parent context.Context, path string) int64 {
	if runtime.GOOS == "windows" {
		return 256
	}
	if strings.TrimSpace(path) == "" {
		path = "."
	}
	ctx, cancel := context.WithTimeout(parent, 1500*time.Millisecond)
	defer cancel()
	out, err := exec.CommandContext(ctx, "df", "-Pk", path).Output()
	if err != nil {
		return 256
	}
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	if len(lines) < 2 {
		return 256
	}
	fields := strings.Fields(lines[len(lines)-1])
	if len(fields) < 4 {
		return 256
	}
	availKB, err := strconv.ParseInt(fields[3], 10, 64)
	if err != nil || availKB <= 0 {
		return 256
	}
	return availKB / (1024 * 1024)
}
