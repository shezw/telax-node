/*
   telax-node
   internal/application/node/agent.go    2026-12-31
    ______     __  __     ______     ______     __     __
   /\  ___\   /\ \_\ \   /\  ___\   /\___  \   /\ \  _ \ \
   \ \___  \  \ \  __ \  \ \  __\   \/_/  /__  \ \ \/ ".\ \
    \/\_____\  \ \_\ \_\  \ \_____\   /\_____\  \ \__/".~\_\
     \/_____/   \/_/\/_/   \/_____/   \/_____/   \/_/   \/_/.com

   @link    : https://github.com/shezw/telax-node
   @author  : shezw
   @email   : hello@shezw.com
*/

// Package node coordinates pairing with TelaX Hub, duplex WebSocket job execution, L2 derivatives, and P2P seeding.
package node

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/shezw/telax-node/internal/domain/worker"
	"github.com/shezw/telax-node/internal/infrastructure/hardware"
	"github.com/shezw/telax-node/internal/infrastructure/media"
	"github.com/shezw/telax-node/internal/infrastructure/p2p"
	"github.com/shezw/telax-node/internal/infrastructure/packs"
	"github.com/shezw/telax-node/internal/infrastructure/watcher"
	"github.com/shezw/telax-proto/errs"
	"github.com/shezw/telax-proto/platform"
	"github.com/shezw/telax-proto/protocol"
	"github.com/shezw/telax-proto/ws"
)

// Config holds startup settings for a telax-node worker daemon.
type Config struct {
	NodeName       string
	WorkDir        string
	HubBaseURL     string
	P2PPublicURL   string
	ShareDir       string
	SeedingQuotaGB int64
	Capabilities   []string
	InstalledPacks []string
	GPUs           []protocol.GPUDevice
	TelaBinary     string
}

// Agent manages Hub communication, per-GPU VRAM slots, pack execution, and local P2P seeding.
type Agent struct {
	mu          sync.Mutex
	execMu      sync.Mutex
	cfg         Config
	seeder      *p2p.Seeder
	runner      *packs.Runner
	slot        worker.GPUSlot
	client      *http.Client
	NodeID      string
	AccessToken string
	wsConnected bool
	lastErr     string
}

// NewAgent initializes a worker Agent with hardware probing, pack runner, and 16 MiB P2P seeder.
func NewAgent(cfg Config, seeder *p2p.Seeder) *Agent {
	if len(cfg.Capabilities) == 0 {
		cfg.Capabilities = []string{"tela_h3_video", "tela_h3_image", "mesh3d_hy3d", "moss_tts", "video_merge", "lmstudio_llm"}
	}
	if len(cfg.InstalledPacks) == 0 {
		cfg.InstalledPacks = []string{"h3-core", "mesh3d-blender", "video-merge"}
	}
	if len(cfg.GPUs) == 0 {
		cfg.GPUs = hardware.ProbeGPUs(context.Background())
	}
	if cfg.WorkDir == "" {
		cfg.WorkDir = "./telax_node_work"
	}
	g0 := cfg.GPUs[0]
	return &Agent{
		cfg:    cfg,
		seeder: seeder,
		runner: packs.NewRunner(cfg.WorkDir, cfg.TelaBinary),
		slot: worker.GPUSlot{
			Index:          g0.Index,
			Name:           g0.Name,
			VRAMTotalMB:    g0.VRAMTotalMB,
			VRAMFreeMB:     g0.VRAMFreeMB,
			ResidentEngine: worker.EngineIdle,
		},
		client: &http.Client{Timeout: 30 * time.Second},
	}
}

// LiveStatus returns thread-safe runtime connection telemetry for the local Node GUI Console.
func (a *Agent) LiveStatus() (hubURL, nodeID string, wsOnline bool, lastErr string, shareDir string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.cfg.HubBaseURL, a.NodeID, a.wsConnected, a.lastErr, a.cfg.ShareDir
}

// Reconfigure updates Hub endpoint, credentials, display name, and shared directory dynamically from the GUI.
func (a *Agent) Reconfigure(hubURL, nodeID, token, nodeName, shareDir string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.cfg.HubBaseURL = hubURL
	a.NodeID = nodeID
	a.AccessToken = token
	if nodeName != "" {
		a.cfg.NodeName = nodeName
	}
	if shareDir != "" {
		a.cfg.ShareDir = shareDir
	}
	a.lastErr = ""
}

// CurrentRegistration builds the node's live capability and GPU residency snapshot.
func (a *Agent) CurrentRegistration() protocol.NodeRegistration {
	a.mu.Lock()
	defer a.mu.Unlock()
	osName, archName := platform.NormalizeGoRuntime(runtime.GOOS, runtime.GOARCH)
	gpus := make([]protocol.GPUDevice, len(a.cfg.GPUs))
	copy(gpus, a.cfg.GPUs)
	if len(gpus) > 0 {
		gpus[0].ActiveEngine = string(a.slot.ResidentEngine)
		gpus[0].VRAMFreeMB = a.slot.VRAMFreeMB
	}
	return protocol.NodeRegistration{
		NodeID:         a.NodeID,
		Name:           a.cfg.NodeName,
		OS:             osName,
		Arch:           archName,
		P2PEndpoint:    a.cfg.P2PPublicURL,
		SeedingEnabled: true,
		SeedingQuotaGB: a.cfg.SeedingQuotaGB,
		Capabilities:   append([]string(nil), a.cfg.Capabilities...),
		InstalledPacks: append([]string(nil), a.cfg.InstalledPacks...),
		GPUs:           gpus,
	}
}

// PairWithPIN exchanges a 6-digit invite PIN with TelaX Hub and registers this node's capabilities.
func (a *Agent) PairWithPIN(ctx context.Context, pin string, certThumbprint string) (protocol.PairExchangeResponse, error) {
	reg := a.CurrentRegistration()
	reqBody := protocol.PairExchangeRequest{
		PIN:            pin,
		Role:           string(platform.RoleNode),
		DeviceName:     a.cfg.NodeName,
		OS:             reg.OS,
		Arch:           reg.Arch,
		CertThumbprint: certThumbprint,
		NodeSpec:       &reg,
	}
	var resp protocol.PairExchangeResponse
	if err := a.postJSON(ctx, "/api/v1/pairing/exchange", reqBody, &resp); err != nil {
		return protocol.PairExchangeResponse{}, err
	}
	a.mu.Lock()
	a.NodeID = resp.DeviceID
	a.AccessToken = resp.AccessToken
	a.mu.Unlock()
	return resp, nil
}

// ScanAndAnnounceShares indexes files in ShareDir (generating L2 WebP derivatives for media) and announces them to Hub.
func (a *Agent) ScanAndAnnounceShares(ctx context.Context) (int, error) {
	if a.cfg.ShareDir == "" {
		return 0, nil
	}
	count := 0
	w := watcher.New(a.cfg.ShareDir, 5*time.Second)
	err := w.ScanOnce(ctx, func(c context.Context, fullPath string) {
		if a.indexAndAnnounceSingleFile(c, fullPath) == nil {
			count++
		}
	})
	return count, err
}

// StartShareWatcher runs continuous incremental FSWatcher monitoring on ShareDir.
func (a *Agent) StartShareWatcher(ctx context.Context) {
	if a.cfg.ShareDir == "" {
		return
	}
	w := watcher.New(a.cfg.ShareDir, 4*time.Second)
	go w.Run(ctx, func(c context.Context, fullPath string) {
		_ = a.indexAndAnnounceSingleFile(c, fullPath)
	})
}

func (a *Agent) indexAndAnnounceSingleFile(ctx context.Context, fullPath string) error {
	ext := strings.ToLower(filepath.Ext(fullPath))
	kind := "model"
	if ext == ".mp4" || ext == ".mov" || ext == ".png" || ext == ".jpg" || ext == ".webp" || ext == ".glb" || ext == ".wav" {
		kind = "media"
	}
	se, err := a.seeder.IndexFile(fullPath, kind)
	if err != nil {
		return err
	}
	var ack map[string]any
	if err := a.postJSON(ctx, "/api/v1/p2p/announce", protocol.BlobAnnounceRequest{
		NodeID:      a.NodeID,
		Kind:        se.Kind,
		LogicalName: se.LogicalName,
		P2PEndpoint: a.cfg.P2PPublicURL,
		Manifest:    se.Manifest,
	}, &ack); err != nil {
		return err
	}
	if kind == "media" {
		derivDir := filepath.Join(a.cfg.WorkDir, "derivatives")
		bundle, err := media.BuildDerivatives(ctx, fullPath, derivDir)
		if err == nil {
			var thumbSHA, scrubSHA string
			if bundle.ThumbPath != "" {
				if tse, err := a.seeder.IndexFile(bundle.ThumbPath, "thumb"); err == nil {
					_ = a.postJSON(ctx, "/api/v1/p2p/announce", protocol.BlobAnnounceRequest{
						NodeID: a.NodeID, Kind: "thumb", LogicalName: tse.LogicalName, P2PEndpoint: a.cfg.P2PPublicURL, Manifest: tse.Manifest,
					}, &ack)
					thumbSHA = tse.Manifest.BlobSHA256
				}
			}
			if bundle.ScrubPath != "" {
				if sse, err := a.seeder.IndexFile(bundle.ScrubPath, "scrub"); err == nil {
					_ = a.postJSON(ctx, "/api/v1/p2p/announce", protocol.BlobAnnounceRequest{
						NodeID: a.NodeID, Kind: "scrub", LogicalName: sse.LogicalName, P2PEndpoint: a.cfg.P2PPublicURL, Manifest: sse.Manifest,
					}, &ack)
					scrubSHA = sse.Manifest.BlobSHA256
				}
			}
			var savedAsset protocol.AssetRecord
			_ = a.postJSON(ctx, "/api/v1/assets", protocol.AssetRecord{
				ProjectID:      "proj_default",
				Name:           se.LogicalName,
				ExecutedNodeID: a.NodeID,
				BlobSHA256:     se.Manifest.BlobSHA256,
				ThumbSHA256:    thumbSHA,
				ScrubSHA256:    scrubSHA,
				Meta:           bundle.Meta,
			}, &savedAsset)
		}
	}
	return nil
}

// FetchSharedBlob queries Hub for online peer seeders, pulls 16 MiB chunks concurrently, and becomes a new seeder.
func (a *Agent) FetchSharedBlob(ctx context.Context, sha256Hex, destDir string) (string, error) {
	var loc protocol.BlobLocateResponse
	if err := a.getJSON(ctx, "/api/v1/p2p/locate/"+sha256Hex, &loc); err != nil {
		return "", err
	}
	destPath := filepath.Join(destDir, filepath.Base(loc.LogicalName))
	if err := p2p.PullFromPeers(ctx, loc.Manifest, loc.Peers, destPath, 4); err != nil {
		return "", err
	}
	if a.NodeID != "" && a.cfg.P2PPublicURL != "" {
		if se, err := a.seeder.IndexFile(destPath, loc.Kind); err == nil {
			var ack map[string]any
			_ = a.postJSON(ctx, "/api/v1/p2p/announce", protocol.BlobAnnounceRequest{
				NodeID:      a.NodeID,
				Kind:        se.Kind,
				LogicalName: se.LogicalName,
				P2PEndpoint: a.cfg.P2PPublicURL,
				Manifest:    se.Manifest,
			}, &ack)
		}
	}
	return destPath, nil
}

// RunControlLoop maintains a persistent WebSocket session to /api/v1/ws/node, executing jobs and streaming telemetry.
func (a *Agent) RunControlLoop(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		_ = a.runSingleSession(ctx)
		select {
		case <-ctx.Done():
			return
		case <-time.After(1500 * time.Millisecond):
		}
	}
}

func (a *Agent) runSingleSession(ctx context.Context) error {
	a.mu.Lock()
	hubBase := a.cfg.HubBaseURL
	tok := a.AccessToken
	a.mu.Unlock()
	if strings.TrimSpace(hubBase) == "" {
		time.Sleep(1 * time.Second)
		return nil
	}
	wsURL := normalizeHubURL(hubBase) + "/api/v1/ws/node"
	headers := map[string]string{}
	if tok != "" {
		headers["Authorization"] = "Bearer " + tok
	}
	conn, err := ws.Dial(ctx, wsURL, headers)
	if err != nil {
		a.mu.Lock()
		a.wsConnected = false
		a.lastErr = err.Error()
		a.mu.Unlock()
		return err
	}
	defer func() {
		conn.Close()
		a.mu.Lock()
		a.wsConnected = false
		a.mu.Unlock()
	}()

	if err := sendWSFrame(conn, protocol.WSNodeHello, a.CurrentRegistration()); err != nil {
		a.mu.Lock()
		a.lastErr = err.Error()
		a.mu.Unlock()
		return err
	}
	a.mu.Lock()
	a.wsConnected = true
	a.lastErr = ""
	a.mu.Unlock()

	sessCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		ticker := time.NewTicker(8 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-sessCtx.Done():
				return
			case <-ticker.C:
				if sendWSFrame(conn, protocol.WSNodeTelemetry, a.CurrentRegistration()) != nil {
					cancel()
					return
				}
			}
		}
	}()

	for {
		var frame protocol.WSFrame
		if err := conn.ReadJSON(&frame); err != nil {
			return err
		}
		switch frame.Type {
		case protocol.WSHubJobAssign:
			var job protocol.JobRecord
			if json.Unmarshal(frame.Data, &job) == nil {
				go a.executeAssignedJob(sessCtx, conn, job)
			}
		case protocol.WSHubNodeControl:
			var ctrl protocol.NodeControlPayload
			if json.Unmarshal(frame.Data, &ctrl) == nil {
				a.applyNodeControl(ctrl)
				_ = sendWSFrame(conn, protocol.WSNodeTelemetry, a.CurrentRegistration())
			}
		}
	}
}

func (a *Agent) applyNodeControl(ctrl protocol.NodeControlPayload) {
	a.mu.Lock()
	defer a.mu.Unlock()
	switch ctrl.Action {
	case "free_vram":
		a.slot.ResidentEngine = worker.EngineIdle
		a.slot.VRAMFreeMB = a.slot.VRAMTotalMB
	case "install_pack":
		if ctrl.PackID != "" {
			for _, pk := range protocol.StandardCapabilityPacks() {
				if pk.ID == ctrl.PackID {
					a.cfg.InstalledPacks = appendUniqueStr(a.cfg.InstalledPacks, pk.ID)
					for _, c := range pk.ProvidesCaps {
						a.cfg.Capabilities = appendUniqueStr(a.cfg.Capabilities, c)
					}
				}
			}
		}
	}
}

func (a *Agent) executeAssignedJob(ctx context.Context, conn *ws.Conn, job protocol.JobRecord) {
	a.execMu.Lock()
	defer a.execMu.Unlock()

	targetEng := packs.EngineForScene(job.Scene)
	a.mu.Lock()
	_, err := a.slot.Acquire(job.JobID, targetEng, job.MinVRAMMB)
	a.mu.Unlock()
	if err != nil {
		_ = sendWSFrame(conn, protocol.WSNodeJobFailed, protocol.JobFailedPayload{
			JobID: job.JobID, NodeID: a.NodeID, ErrorMsg: err.Error(),
		})
		return
	}
	defer func() {
		a.mu.Lock()
		a.slot.Release(job.JobID)
		a.mu.Unlock()
	}()

	res, err := a.runner.Execute(ctx, job, func(pct int, cmd string) {
		_ = sendWSFrame(conn, protocol.WSNodeJobProgress, protocol.JobProgressPayload{
			JobID: job.JobID, NodeID: a.NodeID, ProgressPct: pct, Command: cmd,
		})
	})
	if err != nil {
		_ = sendWSFrame(conn, protocol.WSNodeJobFailed, protocol.JobFailedPayload{
			JobID: job.JobID, NodeID: a.NodeID, ErrorMsg: err.Error(),
		})
		return
	}

	rawEntry, err := a.seeder.IndexFile(res.OutputPath, "media")
	if err != nil {
		_ = sendWSFrame(conn, protocol.WSNodeJobFailed, protocol.JobFailedPayload{
			JobID: job.JobID, NodeID: a.NodeID, ErrorMsg: err.Error(),
		})
		return
	}

	derivDir := filepath.Join(a.cfg.WorkDir, "derivatives")
	bundle, _ := media.BuildDerivatives(ctx, res.OutputPath, derivDir)

	donePayload := protocol.JobCompletePayload{
		JobID:          job.JobID,
		NodeID:         a.NodeID,
		LogicalName:    res.LogicalName,
		Command:        res.CompiledCmd,
		Meta:           bundle.Meta,
		ResolvedParams: res.ResolvedParams,
		RawBlob: protocol.BlobAnnounceRequest{
			NodeID: a.NodeID, Kind: "media", LogicalName: rawEntry.LogicalName, P2PEndpoint: a.cfg.P2PPublicURL, Manifest: rawEntry.Manifest,
		},
	}
	if bundle.ThumbPath != "" {
		if te, err := a.seeder.IndexFile(bundle.ThumbPath, "thumb"); err == nil {
			donePayload.ThumbBlob = &protocol.BlobAnnounceRequest{
				NodeID: a.NodeID, Kind: "thumb", LogicalName: te.LogicalName, P2PEndpoint: a.cfg.P2PPublicURL, Manifest: te.Manifest,
			}
		}
	}
	if bundle.ScrubPath != "" {
		if se, err := a.seeder.IndexFile(bundle.ScrubPath, "scrub"); err == nil {
			donePayload.ScrubBlob = &protocol.BlobAnnounceRequest{
				NodeID: a.NodeID, Kind: "scrub", LogicalName: se.LogicalName, P2PEndpoint: a.cfg.P2PPublicURL, Manifest: se.Manifest,
			}
		}
	}
	_ = sendWSFrame(conn, protocol.WSNodeJobComplete, donePayload)
}

func sendWSFrame(conn *ws.Conn, eventType string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return conn.WriteJSON(protocol.WSFrame{
		Type: eventType,
		TS:   time.Now().UTC().UnixMilli(),
		Data: raw,
	})
}

func (a *Agent) postJSON(ctx context.Context, path string, body any, out any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return errs.Wrap(errs.CodeInternal, "marshal request", err)
	}
	url := normalizeHubURL(a.cfg.HubBaseURL) + path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		return errs.Wrap(errs.CodeInternal, "build request", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if a.AccessToken != "" {
		req.Header.Set("Authorization", "Bearer "+a.AccessToken)
	}
	return a.doEnvelope(req, out)
}

func (a *Agent) getJSON(ctx context.Context, path string, out any) error {
	url := normalizeHubURL(a.cfg.HubBaseURL) + path
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return errs.Wrap(errs.CodeInternal, "build request", err)
	}
	if a.AccessToken != "" {
		req.Header.Set("Authorization", "Bearer "+a.AccessToken)
	}
	return a.doEnvelope(req, out)
}

func (a *Agent) doEnvelope(req *http.Request, out any) error {
	resp, err := a.client.Do(req)
	if err != nil {
		return errs.Wrap(errs.CodeInternal, "hub http call failed", err)
	}
	defer resp.Body.Close()

	var env struct {
		Code      errs.Code       `json:"code"`
		Msg       string          `json:"msg"`
		RequestID string          `json:"request_id"`
		Data      json.RawMessage `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		return errs.Wrap(errs.CodeInternal, fmt.Sprintf("decode hub HTTP %d response", resp.StatusCode), err)
	}
	if env.Code != errs.CodeOK {
		return errs.New(env.Code, env.Msg)
	}
	if out != nil && len(env.Data) > 0 {
		if err := json.Unmarshal(env.Data, out); err != nil {
			return errs.Wrap(errs.CodeInternal, "decode envelope data", err)
		}
	}
	return nil
}

func normalizeHubURL(raw string) string {
	s := strings.TrimRight(strings.TrimSpace(raw), "/")
	if !strings.HasPrefix(s, "http://") && !strings.HasPrefix(s, "https://") {
		s = "http://" + s
	}
	return s
}

func appendUniqueStr(slice []string, item string) []string {
	for _, x := range slice {
		if x == item {
			return slice
		}
	}
	return append(slice, item)
}
