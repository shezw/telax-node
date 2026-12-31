/*
   telax-node
   internal/infrastructure/p2p/seeder_test.go    2026-12-31
    ______     __  __     ______     ______     __     __
   /\  ___\   /\ \_\ \   /\  ___\   /\___  \   /\ \  _ \ \
   \ \___  \  \ \  __ \  \ \  __\   \/_/  /__  \ \ \/ ".\ \
    \/\_____\  \ \_\ \_\  \ \_____\   /\_____\  \ \__/".~\_\
     \/_____/   \/_/\/_/   \/_____/   \/_____/   \/_/   \/_/.com

   @link    : https://github.com/shezw/telax-node
   @author  : shezw
   @email   : hello@shezw.com
*/

package p2p_test

import (
	"bytes"
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/shezw/telax-node/internal/domain/worker"
	"github.com/shezw/telax-node/internal/infrastructure/p2p"
	"github.com/shezw/telax-proto/protocol"
)

func TestMultiPeerChunkedPullAndVerification(t *testing.T) {
	tmp := t.TempDir()
	srcFile := filepath.Join(tmp, "hunyuan_3d_v2_int8.safetensors")
	origData := bytes.Repeat([]byte("TelaX-P2P-Model-Weights-Block-1234567890-"), 5000)
	if err := os.WriteFile(srcFile, origData, 0o644); err != nil {
		t.Fatalf("write source blob: %v", err)
	}

	// Spin up two independent LAN peer seeders serving 16 KiB chunks over HTTP 206 Range.
	seederA := p2p.NewSeeder(16 * 1024)
	entry, err := seederA.IndexFile(srcFile, "model")
	if err != nil {
		t.Fatalf("seederA IndexFile: %v", err)
	}
	seederB := p2p.NewSeeder(16 * 1024)
	if _, err := seederB.IndexFile(srcFile, "model"); err != nil {
		t.Fatalf("seederB IndexFile: %v", err)
	}

	srvA := httptest.NewServer(seederA)
	defer srvA.Close()
	srvB := httptest.NewServer(seederB)
	defer srvB.Close()

	peers := []protocol.PeerSource{
		{NodeID: "node_a", NodeName: "Win-5060Ti", P2PEndpoint: srvA.URL, ReadToken: "tok_a", SpeedScore: 95},
		{NodeID: "node_b", NodeName: "Linux-4090", P2PEndpoint: srvB.URL, ReadToken: "tok_b", SpeedScore: 90},
	}

	dstFile := filepath.Join(tmp, "pulled", "hunyuan_3d_v2_int8.safetensors")
	if err := p2p.PullFromPeers(context.Background(), entry.Manifest, peers, dstFile, 4); err != nil {
		t.Fatalf("PullFromPeers failed: %v", err)
	}

	pulled, err := os.ReadFile(dstFile)
	if err != nil {
		t.Fatalf("read pulled file: %v", err)
	}
	if !bytes.Equal(pulled, origData) {
		t.Fatalf("pulled file bytes do not match original source")
	}
}

func TestPerGPUSlotIsolatedEviction(t *testing.T) {
	slot := worker.GPUSlot{
		Index:          0,
		Name:           "RTX 5060 Ti",
		VRAMTotalMB:    16384,
		VRAMFreeMB:     2048,
		ResidentEngine: worker.EngineLLM,
	}
	dec, err := slot.Acquire("job_1", worker.EngineH3, 14000)
	if err != nil {
		t.Fatalf("Acquire failed: %v", err)
	}
	if dec.EvictPrevious != worker.EngineLLM {
		t.Fatalf("expected isolated eviction of resident LLM, got %q", dec.EvictPrevious)
	}
	slot.Release("job_1")
}
