/*
   telax-node
   internal/application/node/agent.go    2027-01-01
    ______     __  __     ______     ______     __     __
   /\  ___\   /\ \_\ \   /\  ___\   /\___  \   /\ \  _ \ \
   \ \___  \  \ \  __ \  \ \  __\   \/_/  /__  \ \ \/ ".\ \
    \/\_____\  \ \_\ \_\  \ \_____\   /\_____\  \ \__/".~\_\
     \/_____/   \/_/\/_/   \/_____/   \/_____/   \/_/   \/_/.com

   @link    : https://github.com/shezw/telax-node
   @author  : shezw
   @email   : hello@shezw.com
*/

// Package node coordinates pairing with TelaX Manager, compute/directory registration, WS job execution, and P2P seeding.
package node

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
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
	InstallDir     string
	DownloadDir    string
	HubBaseURL     string
	P2PPublicURL   string
	ShareDir       string
	SeedingQuotaGB int64
	Capabilities   []string
	InstalledPacks []string
	GPUs           []protocol.GPUDevice
	Metrics        protocol.ComputeMetrics
	ResourceDirs   []protocol.NodeResourceDir
	TelaBinary     string
}

// Agent manages Manager communication, compute metrics, resource directory ceilings, pack execution, and P2P seeding.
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

// NewAgent initializes a worker Agent with hardware probing, compute metrics, resource dirs, and P2P seeder.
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
	if cfg.InstallDir == "" {
		cfg.InstallDir = filepath.Join(cfg.WorkDir, "install")
	}
	if cfg.DownloadDir == "" {
		cfg.DownloadDir = filepath.Join(cfg.WorkDir, "downloads")
	}
	_ = os.MkdirAll(cfg.InstallDir, 0o755)
	_ = os.MkdirAll(cfg.DownloadDir, 0o755)
	if len(cfg.Metrics.ComputeTypes) == 0 && cfg.Metrics.FP16TFLOPS <= 0 {
		cfg.Metrics = hardware.ProbeDefaultMetrics(context.Background(), cfg.GPUs, cfg.DownloadDir)
	}
	if seeder != nil && len(cfg.ResourceDirs) > 0 {
		cfg.ResourceDirs = seeder.SyncResourceDirs(cfg.ResourceDirs)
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

// Reconfigure updates Manager endpoint, credentials, display name, and primary shared directory dynamically.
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

// UpdateProfile updates the node's registered compute types, quantitative metrics, install/download paths, and resource directory ceilings.
func (a *Agent) UpdateProfile(
	nodeName, installDir, downloadDir string,
	quotaGB int64,
	caps []string,
	gpus []protocol.GPUDevice,
	metrics protocol.ComputeMetrics,
	dirs []protocol.NodeResourceDir,
) protocol.NodeRegistration {
	a.mu.Lock()
	if strings.TrimSpace(nodeName) != "" {
		a.cfg.NodeName = strings.TrimSpace(nodeName)
	}
	if strings.TrimSpace(installDir) != "" {
		a.cfg.InstallDir = strings.TrimSpace(installDir)
		_ = os.MkdirAll(a.cfg.InstallDir, 0o755)
	}
	if strings.TrimSpace(downloadDir) != "" {
		a.cfg.DownloadDir = strings.TrimSpace(downloadDir)
		_ = os.MkdirAll(a.cfg.DownloadDir, 0o755)
	}
	if quotaGB > 0 {
		a.cfg.SeedingQuotaGB = quotaGB
	}
	if len(caps) > 0 {
		a.cfg.Capabilities = append([]string(nil), caps...)
	}
	if len(gpus) > 0 {
		a.cfg.GPUs = append([]protocol.GPUDevice(nil), gpus...)
		a.slot.Name = gpus[0].Name
		a.slot.VRAMTotalMB = gpus[0].VRAMTotalMB
		if a.slot.ResidentEngine == worker.EngineIdle || a.slot.VRAMFreeMB > gpus[0].VRAMTotalMB {
			a.slot.VRAMFreeMB = gpus[0].VRAMTotalMB
		}
	}
	if len(metrics.ComputeTypes) > 0 || metrics.FP16TFLOPS > 0 {
		a.cfg.Metrics = metrics
	}
	if dirs != nil {
		if a.seeder != nil {
			a.cfg.ResourceDirs = a.seeder.SyncResourceDirs(dirs)
		} else {
			a.cfg.ResourceDirs = append([]protocol.NodeResourceDir(nil), dirs...)
		}
	}
	a.mu.Unlock()
	return a.CurrentRegistration()
}

// PushHeartbeat immediately reports the node's updated compute metrics and resource directory ceilings to TelaX Manager.
func (a *Agent) PushHeartbeat(ctx context.Context) error {
	a.mu.Lock()
	hubURL := a.cfg.HubBaseURL
	nodeID := a.NodeID
	a.mu.Unlock()
	if strings.TrimSpace(hubURL) == "" || strings.TrimSpace(nodeID) == "" {
		return nil
	}
	reg := a.CurrentRegistration()
	var ack map[string]any
	return a.postJSON(ctx, "/api/v1/nodes/heartbeat", reg, &ack)
}

// CurrentRegistration builds the node's live capability, compute metric, directory, and GPU residency snapshot.
func (a *Agent) CurrentRegistration() protocol.NodeRegistration {
	var syncedDirs []protocol.NodeResourceDir
	if a.seeder != nil {
		syncedDirs = a.seeder.ResourceDirsSnapshot()
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	if len(syncedDirs) > 0 {
		a.cfg.ResourceDirs = syncedDirs
	}
	osName, archName := platform.NormalizeGoRuntime(runtime.GOOS, runtime.GOARCH)
	gpus := make([]protocol.GPUDevice, len(a.cfg.GPUs))
	copy(gpus, a.cfg.GPUs)
	if len(gpus) > 0 {
		gpus[0].ActiveEngine = string(a.slot.ResidentEngine)
		gpus[0].VRAMFreeMB = a.slot.VRAMFreeMB
	}
	dirsCopy := make([]protocol.NodeResourceDir, len(a.cfg.ResourceDirs))
	copy(dirsCopy, a.cfg.ResourceDirs)

	return protocol.NodeRegistration{
		NodeID:         a.NodeID,
		Name:           a.cfg.NodeName,
		OS:             osName,
		Arch:           archName,
		P2PEndpoint:    a.cfg.P2PPublicURL,
		InstallDir:     a.cfg.InstallDir,
		DownloadDir:    a.cfg.DownloadDir,
		SeedingEnabled: true,
		SeedingQuotaGB: a.cfg.SeedingQuotaGB,
		Capabilities:   append([]string(nil), a.cfg.Capabilities...),
		InstalledPacks: append([]string(nil), a.cfg.InstalledPacks...),
		GPUs:           gpus,
		Metrics:        a.cfg.Metrics,
		ResourceDirs:   dirsCopy,
	}
}

// PairWithPIN exchanges a 6-digit invite PIN with TelaX Manager and registers this node's full profile.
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

// ScanAndAnnounceShares indexes files across all enabled ResourceDirs (plus ShareDir) and announces them to Manager.
func (a *Agent) ScanAndAnnounceShares(ctx context.Context) (int, error) {
	reg := a.CurrentRegistration()
	scanPaths := make([]string, 0, len(reg.ResourceDirs)+1)
	seen := map[string]bool{}
	for _, d := range reg.ResourceDirs {
		if d.Enabled && d.MaxPermission.Allows(protocol.PermUse) && d.Path != "" && !seen[d.Path] {
			seen[d.Path] = true
			scanPaths = append(scanPaths, d.Path)
		}
	}
	if a.cfg.ShareDir != "" && !seen[a.cfg.ShareDir] {
		scanPaths = append(scanPaths, a.cfg.ShareDir)
	}
	count := 0
	var lastErr error
	for _, dirPath := range scanPaths {
		w := watcher.New(dirPath, 5*time.Second)
		if err := w.ScanOnce(ctx, func(c context.Context, fullPath string) {
			if a.indexAndAnnounceSingleFile(c, fullPath) == nil {
				count++
			}
		}); err != nil {
			lastErr = err
		}
	}
	return count, lastErr
}

// StartShareWatcher runs continuous incremental FSWatcher monitoring on ShareDir and enabled ResourceDirs.
func (a *Agent) StartShareWatcher(ctx context.Context) {
	reg := a.CurrentRegistration()
	seen := map[string]bool{}
	for _, d := range reg.ResourceDirs {
		if d.Enabled && d.MaxPermission.Allows(protocol.PermUse) && d.Path != "" && !seen[d.Path] {
			seen[d.Path] = true
			dp := d.Path
			w := watcher.New(dp, 4*time.Second)
			go w.Run(ctx, func(c context.Context, fullPath string) {
				_ = a.indexAndAnnounceSingleFile(c, fullPath)
			})
		}
	}
	if a.cfg.ShareDir != "" && !seen[a.cfg.ShareDir] {
		w := watcher.New(a.cfg.ShareDir, 4*time.Second)
		go w.Run(ctx, func(c context.Context, fullPath string) {
			_ = a.indexAndAnnounceSingleFile(c, fullPath)
		})
	}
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

// FetchSharedBlob queries Manager for online peer seeders, pulls 16 MiB chunks into DownloadDir (or destDir), and becomes a seeder.
func (a *Agent) FetchSharedBlob(ctx context.Context, sha256Hex, destDir string) (string, error) {
	if strings.TrimSpace(destDir) == "" {
		a.mu.Lock()
		destDir = a.cfg.DownloadDir
		a.mu.Unlock()
	}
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
		return errs.Wrap(errs.CodeInternal, "manager http call failed", err)
	}
	defer resp.Body.Close()

	var env struct {
		Code      errs.Code       `json:"code"`
		Msg       string          `json:"msg"`
		RequestID string          `json:"request_id"`
		Detail    map[string]any  `json:"detail"`
		Data      json.RawMessage `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		return errs.Wrap(errs.CodeInternal, fmt.Sprintf("decode manager HTTP %d response", resp.StatusCode), err)
	}
	if env.Code != errs.CodeOK {
		return errs.NewWithDetail(env.Code, env.Msg, env.Detail)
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
