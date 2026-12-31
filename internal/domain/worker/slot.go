/*
   telax-node
   internal/domain/worker/slot.go    2026-12-31
    ______     __  __     ______     ______     __     __
   /\  ___\   /\ \_\ \   /\  ___\   /\___  \   /\ \  _ \ \
   \ \___  \  \ \  __ \  \ \  __\   \/_/  /__  \ \ \/ ".\ \
    \/\_____\  \ \_\ \_\  \ \_____\   /\_____\  \ \__/".~\_\
     \/_____/   \/_/\/_/   \/_____/   \/_____/   \/_/   \/_/.com

   @link    : https://github.com/shezw/telax-node
   @author  : shezw
   @email   : hello@shezw.com
*/

// Package worker models per-GPU execution slots and isolated VRAM residency transitions.
package worker

import "github.com/shezw/telax-proto/errs"

// EngineKind identifies a resident inference runtime occupying VRAM on a single GPU slot.
type EngineKind string

const (
	EngineIdle   EngineKind = "idle"
	EngineH3     EngineKind = "tela_h3"
	EngineComfy  EngineKind = "comfy"
	EngineMesh3D EngineKind = "mesh3d"
	EngineTTS    EngineKind = "moss_tts"
	EngineLLM    EngineKind = "lmstudio_llm"
)

// GPUSlot tracks per-device execution exclusivity and resident engine VRAM eviction without global locks.
type GPUSlot struct {
	Index          int
	Name           string
	VRAMTotalMB    int64
	VRAMFreeMB     int64
	ResidentEngine EngineKind
	BusyJobID      string
}

// TransitionDecision instructs the node executor whether to evict an idle resident model before running.
type TransitionDecision struct {
	EvictPrevious EngineKind
	TargetEngine  EngineKind
}

// Acquire prepares the GPU slot for jobID requiring target engine and minVRAMMB.
func (g *GPUSlot) Acquire(jobID string, target EngineKind, minVRAMMB int64) (TransitionDecision, error) {
	if g.BusyJobID != "" {
		return TransitionDecision{}, errs.New(errs.CodeConflict, "gpu slot is currently executing job "+g.BusyJobID)
	}
	if minVRAMMB > g.VRAMTotalMB {
		return TransitionDecision{}, errs.New(errs.CodeNoCapableNode, "required vram exceeds total physical gpu vram")
	}
	var dec TransitionDecision
	dec.TargetEngine = target
	if g.ResidentEngine != EngineIdle && g.ResidentEngine != target && g.VRAMFreeMB < minVRAMMB {
		dec.EvictPrevious = g.ResidentEngine
		g.VRAMFreeMB = g.VRAMTotalMB
	}
	g.ResidentEngine = target
	g.BusyJobID = jobID
	return dec, nil
}

// Release marks the job finished while keeping ResidentEngine warm for back-to-back tasks of the same engine.
func (g *GPUSlot) Release(jobID string) {
	if g.BusyJobID == jobID {
		g.BusyJobID = ""
	}
}
