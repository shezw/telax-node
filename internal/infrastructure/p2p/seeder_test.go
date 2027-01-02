/*
   telax-node
   internal/infrastructure/p2p/seeder_test.go    2027-01-01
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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/shezw/telax-node/internal/domain/worker"
	"github.com/shezw/telax-node/internal/infrastructure/p2p"
	"github.com/shezw/telax-proto/errs"
	"github.com/shezw/telax-proto/protocol"
)

func TestMultiPeerChunkedPullAndVerification(t *testing.T) {
	tmp := t.TempDir()
	srcFile := filepath.Join(tmp, "hunyuan_3d_v2_int8.safetensors")
	origData := bytes.Repeat([]byte("TelaX-P2P-Model-Weights-Block-1234567890-"), 5000)
	if err := os.WriteFile(srcFile, origData, 0o644); err != nil {
		t.Fatalf("write source blob: %v", err)
	}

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

func TestNodeResourceDirPhysicalMaxPermissionCeiling(t *testing.T) {
	tmp := t.TempDir()
	roDir := filepath.Join(tmp, "ro_models")
	rwAppendDir := filepath.Join(tmp, "rw_append")
	fullDir := filepath.Join(tmp, "full_admin")
	_ = os.MkdirAll(roDir, 0o755)
	_ = os.MkdirAll(rwAppendDir, 0o755)
	_ = os.MkdirAll(fullDir, 0o755)
	_ = os.WriteFile(filepath.Join(roDir, "protected.safetensors"), []byte("readonly-weights"), 0o644)
	_ = os.WriteFile(filepath.Join(rwAppendDir, "existing.txt"), []byte("v1"), 0o644)
	_ = os.WriteFile(filepath.Join(fullDir, "deletable.txt"), []byte("temp"), 0o644)

	seeder := p2p.NewSeeder(16 * 1024)
	seeder.SyncResourceDirs([]protocol.NodeResourceDir{
		{ID: "ro", Name: "只读模型库", Path: roDir, Category: "models", MaxPermission: protocol.PermReadDownload, Enabled: true},
		{ID: "rw", Name: "只增不删库", Path: rwAppendDir, Category: "footage", MaxPermission: protocol.PermReadWrite, Enabled: true},
		{ID: "full", Name: "管理可读写删库", Path: fullDir, Category: "footage", MaxPermission: protocol.PermFull, Enabled: true},
	})
	srv := httptest.NewServer(seeder)
	defer srv.Close()

	// 1. Read-only directory MUST reject DELETE even if called by Manager admin
	delReq, _ := http.NewRequest(http.MethodDelete, srv.URL+"/p2p/dirs/ro/files?name=protected.safetensors", nil)
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatalf("DELETE request error: %v", err)
	}
	var env errs.Envelope
	_ = json.NewDecoder(delResp.Body).Decode(&env)
	delResp.Body.Close()
	if delResp.StatusCode != http.StatusForbidden || env.Code != errs.CodeNodeCeilingBlocked {
		t.Fatalf("expected 403 NODE_CEILING_BLOCKED on readonly delete, got HTTP %d %+v", delResp.StatusCode, env)
	}
	if _, err := os.Stat(filepath.Join(roDir, "protected.safetensors")); err != nil {
		t.Fatalf("protected readonly file must still exist on disk: %v", err)
	}

	// 2. Read-only directory MUST reject POST upload
	upResp, _ := http.Post(srv.URL+"/p2p/dirs/ro/files?name=hack.bin", "application/octet-stream", bytes.NewReader([]byte("nope")))
	_ = json.NewDecoder(upResp.Body).Decode(&env)
	upResp.Body.Close()
	if upResp.StatusCode != http.StatusForbidden || env.Code != errs.CodeNodeCeilingBlocked {
		t.Fatalf("expected 403 NODE_CEILING_BLOCKED on readonly upload, got HTTP %d %+v", upResp.StatusCode, env)
	}

	// 3. Read-write (no delete) directory allows NEW upload, blocks OVERWRITE and DELETE
	newResp, _ := http.Post(srv.URL+"/p2p/dirs/rw/files?name=new_shot.mp4", "application/octet-stream", bytes.NewReader([]byte("shot-bytes")))
	newResp.Body.Close()
	if newResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK uploading new file to read_write dir, got %d", newResp.StatusCode)
	}
	ovResp, _ := http.Post(srv.URL+"/p2p/dirs/rw/files?name=existing.txt", "application/octet-stream", bytes.NewReader([]byte("v2")))
	ovResp.Body.Close()
	if ovResp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 blocking overwrite in read_write dir, got %d", ovResp.StatusCode)
	}
	rwDelReq, _ := http.NewRequest(http.MethodDelete, srv.URL+"/p2p/dirs/rw/files?name=new_shot.mp4", nil)
	rwDelResp, _ := http.DefaultClient.Do(rwDelReq)
	rwDelResp.Body.Close()
	if rwDelResp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 blocking delete in read_write dir, got %d", rwDelResp.StatusCode)
	}

	// 4. Full permission directory allows DELETE
	fullDelReq, _ := http.NewRequest(http.MethodDelete, srv.URL+"/p2p/dirs/full/files?name=deletable.txt", nil)
	fullDelResp, _ := http.DefaultClient.Do(fullDelReq)
	fullDelResp.Body.Close()
	if fullDelResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK deleting file in full perm dir, got %d", fullDelResp.StatusCode)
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
