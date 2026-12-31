/*
   telax-node
   cmd/telax-node/main.go    2026-12-31
    ______     __  __     ______     ______     __     __
   /\  ___\   /\ \_\ \   /\  ___\   /\___  \   /\ \  _ \ \
   \ \___  \  \ \  __ \  \ \  __\   \/_/  /__  \ \ \/ ".\ \
    \/\_____\  \ \_\ \_\  \ \_____\   /\_____\  \ \__/".~\_\
     \/_____/   \/_/\/_/   \/_____/   \/_____/   \/_/   \/_/.com

   @link    : https://github.com/shezw/telax-node
   @author  : shezw
   @email   : hello@shezw.com
*/

package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/shezw/telax-node/internal/application/node"
	"github.com/shezw/telax-node/internal/infrastructure/p2p"
	"github.com/shezw/telax-proto/autostart"
	"github.com/shezw/telax-proto/cas"
	"github.com/shezw/telax-proto/errs"
	"github.com/shezw/telax-proto/netutil"
	"github.com/shezw/telax-proto/pairing"
	"github.com/shezw/telax-proto/platform"
)

// PersistedNodeState stores pairing credentials & share directory across reboots in ~/.telax/node/config.json.
type PersistedNodeState struct {
	NodeName       string `json:"node_name"`
	HubBaseURL     string `json:"hub_base_url"`
	DeviceID       string `json:"device_id"`
	AccessToken    string `json:"access_token"`
	ShareDir       string `json:"share_dir"`
	SeedingQuotaGB int64  `json:"seeding_quota_gb"`
}

func defaultNodeHome() string {
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		dir := filepath.Join(home, ".telax", "node")
		_ = os.MkdirAll(dir, 0o755)
		return dir
	}
	return "./telax_node_work"
}

func loadPersistedConfig(dir string) PersistedNodeState {
	p := filepath.Join(dir, "config.json")
	var st PersistedNodeState
	if raw, err := os.ReadFile(p); err == nil {
		_ = json.Unmarshal(raw, &st)
	}
	if st.NodeName == "" {
		st.NodeName = hostnameOrDefault()
	}
	if st.ShareDir == "" {
		st.ShareDir = filepath.Join(dir, "shared_models")
	}
	if st.SeedingQuotaGB <= 0 {
		st.SeedingQuotaGB = 512
	}
	_ = os.MkdirAll(st.ShareDir, 0o755)
	return st
}

func savePersistedConfig(dir string, st PersistedNodeState) error {
	_ = os.MkdirAll(dir, 0o755)
	raw, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "config.json"), raw, 0o600)
}

func isLocalNodeDaemonAlive(guiPort string) bool {
	c := &http.Client{Timeout: 250 * time.Millisecond}
	resp, err := c.Get("http://127.0.0.1:" + guiPort + "/api/v1/node/status")
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func main() {
	// Zero-CLI Double-Click Launch: starts background node daemon (if not running) and opens Graphical Node Console!
	if len(os.Args) == 1 {
		runNodeGUILauncher()
		return
	}

	sub := "daemon"
	args := os.Args[1:]
	if !strings.HasPrefix(args[0], "-") {
		sub = args[0]
		args = args[1:]
	}

	switch sub {
	case "gui":
		runNodeGUILauncher()
	case "daemon":
		runNodeDaemon(args)
	case "join":
		runJoinCLI(args)
	case "service":
		runNodeServiceCLI(args)
	case "-h", "--help", "help":
		fmt.Println("TelaX Compute Node — Usage:")
		fmt.Println("  telax-node                  Start node daemon & open graphical Hardware/Pairing Console (:8791)")
		fmt.Println("  telax-node daemon [flags]   Run persistent node worker & P2P seeder daemon")
		fmt.Println("  telax-node join [flags]     Pair via CLI (--hub <HOST:8798> --pin <6-DIGIT-PIN>) & run")
		fmt.Println("  telax-node service <cmd>    Manage boot autostart: install | uninstall | status")
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q (expected 'gui', 'daemon', 'join', or 'service')\n", sub)
		os.Exit(2)
	}
}

func runNodeGUILauncher() {
	guiPort := netutil.DefaultNodeGUIPort
	if !isLocalNodeDaemonAlive(guiPort) {
		if exe, err := os.Executable(); err == nil {
			home := defaultNodeHome()
			logPath := filepath.Join(home, "node.log")
			_ = netutil.SpawnDetachedDaemon(exe, []string{"daemon", "--headless"}, home, logPath)
			for i := 0; i < 25; i++ {
				if isLocalNodeDaemonAlive(guiPort) {
					break
				}
				time.Sleep(120 * time.Millisecond)
			}
		}
	}
	_ = netutil.OpenGUIURL("http://127.0.0.1:" + guiPort + "/")
}

func runNodeServiceCLI(args []string) {
	action := "status"
	if len(args) > 0 {
		action = args[0]
	}
	mgr, err := autostart.DefaultManager()
	if err != nil {
		fmt.Fprintf(os.Stderr, "autostart init error: %v\n", err)
		os.Exit(1)
	}
	home := defaultNodeHome()
	var st autostart.Status
	switch action {
	case "install", "enable":
		st, err = mgr.Enable(autostart.Spec{
			ID:          "node",
			DisplayName: "TelaX Compute Node",
			Args:        []string{"daemon", "--headless"},
			WorkDir:     home,
		})
	case "uninstall", "disable":
		st, err = mgr.Disable("node")
	case "status":
		st, err = mgr.Query("node")
	default:
		fmt.Fprintf(os.Stderr, "unknown service action %q\n", action)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "service error: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("Node Autostart (%s): enabled=%v config=%s\n", st.Mechanism, st.Enabled, st.ConfigPath)
}

func runNodeDaemon(args []string) {
	home := defaultNodeHome()
	fs := flag.NewFlagSet("daemon", flag.ExitOnError)
	guiAddr := fs.String("gui-addr", "127.0.0.1:"+netutil.DefaultNodeGUIPort, "Local graphical control console listen address")
	p2pListen := fs.String("p2p-addr", "0.0.0.0:"+netutil.DefaultNodeP2PPort, "LAN P2P Range seeder listen address")
	p2pPublic := fs.String("p2p-url", "", "Advertised LAN P2P base URL")
	headless := fs.Bool("headless", false, "Run silently in background")
	_ = fs.Parse(args)

	if isLocalNodeDaemonAlive(netutil.DefaultNodeGUIPort) && strings.HasSuffix(*guiAddr, ":"+netutil.DefaultNodeGUIPort) {
		if !*headless {
			fmt.Println("TelaX Node daemon is already running on http://127.0.0.1:" + netutil.DefaultNodeGUIPort)
		}
		return
	}

	if *p2pPublic == "" {
		_, port, ok := strings.Cut(*p2pListen, ":")
		if !ok || port == "" {
			port = netutil.DefaultNodeP2PPort
		}
		*p2pPublic = "http://" + netutil.PrimaryLANEndpoint(port)
	}

	saved := loadPersistedConfig(home)
	seeder := p2p.NewSeeder(cas.DefaultChunkSize)
	agent := node.NewAgent(node.Config{
		NodeName:       saved.NodeName,
		WorkDir:        filepath.Join(home, "work"),
		HubBaseURL:     saved.HubBaseURL,
		P2PPublicURL:   *p2pPublic,
		ShareDir:       saved.ShareDir,
		SeedingQuotaGB: saved.SeedingQuotaGB,
	}, seeder)
	agent.Reconfigure(saved.HubBaseURL, saved.DeviceID, saved.AccessToken, saved.NodeName, saved.ShareDir)

	var loopMu sync.Mutex
	var cancelLoop context.CancelFunc
	var sharedBlobs int

	startOrRestartWorker := func() {
		loopMu.Lock()
		if cancelLoop != nil {
			cancelLoop()
			cancelLoop = nil
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancelLoop = cancel
		loopMu.Unlock()

		hubURL, nodeID, _, _, shareDir := agent.LiveStatus()
		if hubURL == "" || nodeID == "" {
			return
		}
		if shareDir != "" {
			if n, err := agent.ScanAndAnnounceShares(ctx); err == nil {
				sharedBlobs = n
			}
			agent.StartShareWatcher(ctx)
		}
		go agent.RunControlLoop(ctx)
	}

	if saved.HubBaseURL != "" && saved.DeviceID != "" {
		startOrRestartWorker()
	}

	// Start LAN P2P HTTP 206 Range Seeder (:8790)
	go func() {
		p2pSrv := &http.Server{
			Addr:              *p2pListen,
			Handler:           seeder,
			ReadHeaderTimeout: 10 * time.Second,
		}
		_ = p2pSrv.ListenAndServe()
	}()

	// Local Graphical Control Console & Hardware Self-Check API (:8791)
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, nodeConsoleHTML)
	})

	mux.HandleFunc("/api/v1/node/status", func(w http.ResponseWriter, _ *http.Request) {
		osName, archName := platform.NormalizeGoRuntime(runtime.GOOS, runtime.GOARCH)
		reg := agent.CurrentRegistration()
		hubURL, nodeID, wsOK, lastErr, shareDir := agent.LiveStatus()
		_, ffErr := exec.LookPath("ffmpeg")
		var autoSt *autostart.Status
		if mgr, err := autostart.DefaultManager(); err == nil {
			if s, err := mgr.Query("node"); err == nil {
				autoSt = &s
			}
		}
		writeJSONOK(w, map[string]any{
			"service":      "telax-node",
			"pid":          os.Getpid(),
			"os":           osName,
			"arch":         archName,
			"node_name":    reg.Name,
			"gpus":         reg.GPUs,
			"ffmpeg_ready": ffErr == nil,
			"p2p_endpoint": *p2pPublic,
			"share_dir":    shareDir,
			"shared_blobs": sharedBlobs,
			"paired":       hubURL != "" && nodeID != "",
			"hub_base_url": hubURL,
			"device_id":    nodeID,
			"ws_connected": wsOK,
			"last_error":   lastErr,
			"autostart":    autoSt,
		})
	})

	mux.HandleFunc("/api/v1/node/discover", func(w http.ResponseWriter, _ *http.Request) {
		writeJSONOK(w, netutil.DiscoverHubs(300*time.Millisecond))
	})

	mux.HandleFunc("/api/v1/node/pair", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSONErr(w, http.StatusBadRequest, "POST required")
			return
		}
		var req struct {
			Hub      string `json:"hub"`
			PIN      string `json:"pin"`
			PairURL  string `json:"pair_url"`
			NodeName string `json:"node_name"`
			ShareDir string `json:"share_dir"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)

		targetHub := strings.TrimSpace(req.Hub)
		targetPIN := strings.TrimSpace(req.PIN)
		targetFP := ""
		if strings.TrimSpace(req.PairURL) != "" {
			inv, err := pairing.ParseInviteURL(strings.TrimSpace(req.PairURL))
			if err != nil {
				writeJSONErr(w, http.StatusBadRequest, "无效的配对链接: "+err.Error())
				return
			}
			targetHub = inv.HubEndpoints[0]
			targetPIN = inv.PIN
			targetFP = inv.CertThumbprint
		}
		if targetHub == "" || targetPIN == "" {
			writeJSONErr(w, http.StatusBadRequest, "主机地址与 6 位口令不能为空")
			return
		}
		if !strings.HasPrefix(targetHub, "http://") && !strings.HasPrefix(targetHub, "https://") {
			targetHub = "http://" + targetHub
		}
		if req.ShareDir != "" {
			_ = os.MkdirAll(req.ShareDir, 0o755)
		}

		agent.Reconfigure(targetHub, "", "", req.NodeName, req.ShareDir)
		res, err := agent.PairWithPIN(r.Context(), targetPIN, targetFP)
		if err != nil {
			writeJSONErr(w, http.StatusUnauthorized, err.Error())
			return
		}

		_, _, _, _, curShare := agent.LiveStatus()
		reg := agent.CurrentRegistration()
		nextCfg := PersistedNodeState{
			NodeName:       reg.Name,
			HubBaseURL:     targetHub,
			DeviceID:       res.DeviceID,
			AccessToken:    res.AccessToken,
			ShareDir:       curShare,
			SeedingQuotaGB: 512,
		}
		_ = savePersistedConfig(home, nextCfg)
		startOrRestartWorker()
		writeJSONOK(w, res)
	})

	mux.HandleFunc("/api/v1/node/unpair", func(w http.ResponseWriter, _ *http.Request) {
		loopMu.Lock()
		if cancelLoop != nil {
			cancelLoop()
			cancelLoop = nil
		}
		loopMu.Unlock()
		cur := loadPersistedConfig(home)
		cur.HubBaseURL = ""
		cur.DeviceID = ""
		cur.AccessToken = ""
		_ = savePersistedConfig(home, cur)
		agent.Reconfigure("", "", "", cur.NodeName, cur.ShareDir)
		writeJSONOK(w, map[string]any{"unpaired": true})
	})

	mux.HandleFunc("/api/v1/node/autostart", func(w http.ResponseWriter, r *http.Request) {
		var dto struct {
			Enabled bool `json:"enabled"`
		}
		_ = json.NewDecoder(r.Body).Decode(&dto)
		mgr, err := autostart.DefaultManager()
		if err != nil {
			writeJSONErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		var st autostart.Status
		if dto.Enabled {
			st, err = mgr.Enable(autostart.Spec{
				ID:          "node",
				DisplayName: "TelaX Compute Node",
				Args:        []string{"daemon", "--headless"},
				WorkDir:     home,
			})
		} else {
			st, err = mgr.Disable("node")
		}
		if err != nil {
			writeJSONErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSONOK(w, st)
	})

	fmt.Printf("TelaX Node Console listening on http://%s (P2P: %s)\n", *guiAddr, *p2pPublic)
	guiSrv := &http.Server{
		Addr:              *guiAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	if err := guiSrv.ListenAndServe(); err != nil {
		fmt.Fprintf(os.Stderr, "node console stopped: %v\n", err)
		os.Exit(1)
	}
}

func runJoinCLI(args []string) {
	home := defaultNodeHome()
	fs := flag.NewFlagSet("join", flag.ExitOnError)
	pairURL := fs.String("pair-url", "", "Personalized GitHub Pages URL or telax-pair:// URI")
	hubAddr := fs.String("hub", "", "TelaX Hub host:port (if not using --pair-url)")
	pin := fs.String("pin", "", "6-digit pairing PIN (if not using --pair-url)")
	fp := fs.String("fp", "", "Optional Hub TLS thumbprint")
	name := fs.String("name", hostnameOrDefault(), "Display name for this worker node")
	workDir := fs.String("work-dir", filepath.Join(home, "work"), "Node working directory for outputs and WebP derivatives")
	p2pListen := fs.String("p2p-addr", "0.0.0.0:"+netutil.DefaultNodeP2PPort, "Local P2P Range seeder listen address")
	p2pPublic := fs.String("p2p-url", "", "Advertised LAN P2P base URL")
	shareDir := fs.String("share-dir", filepath.Join(home, "shared_models"), "Directory of models/media shared via LAN P2P")
	quotaGB := fs.Int64("share-quota-gb", 512, "Maximum shared P2P disk quota in GiB")
	caps := fs.String("caps", "tela_h3_video,tela_h3_image,mesh3d_hy3d,moss_tts,video_merge,lmstudio_llm", "Comma-separated capability tags")
	_ = fs.Parse(args)

	targetHub := *hubAddr
	targetPIN := *pin
	targetFP := *fp
	if *pairURL != "" {
		inv, err := pairing.ParseInviteURL(*pairURL)
		if err != nil {
			fmt.Fprintf(os.Stderr, "invalid --pair-url: %v\n", err)
			os.Exit(1)
		}
		targetHub = inv.HubEndpoints[0]
		targetPIN = inv.PIN
		targetFP = inv.CertThumbprint
	}
	if targetHub == "" || targetPIN == "" {
		// Instead of dying silently when invoked without flags, fall back to GUI Console!
		runNodeGUILauncher()
		return
	}
	if *p2pPublic == "" {
		_, port, ok := strings.Cut(*p2pListen, ":")
		if !ok || port == "" {
			port = netutil.DefaultNodeP2PPort
		}
		*p2pPublic = "http://" + netutil.PrimaryLANEndpoint(port)
	}

	_ = os.MkdirAll(*shareDir, 0o755)
	seeder := p2p.NewSeeder(cas.DefaultChunkSize)
	agent := node.NewAgent(node.Config{
		NodeName:       *name,
		WorkDir:        *workDir,
		HubBaseURL:     targetHub,
		P2PPublicURL:   *p2pPublic,
		ShareDir:       *shareDir,
		SeedingQuotaGB: *quotaGB,
		Capabilities:   splitCSV(*caps),
	}, seeder)

	ctx := context.Background()
	res, err := agent.PairWithPIN(ctx, targetPIN, targetFP)
	if err != nil {
		fmt.Fprintf(os.Stderr, "pairing failed: %v\n", err)
		os.Exit(1)
	}
	_ = savePersistedConfig(home, PersistedNodeState{
		NodeName:       *name,
		HubBaseURL:     targetHub,
		DeviceID:       res.DeviceID,
		AccessToken:    res.AccessToken,
		ShareDir:       *shareDir,
		SeedingQuotaGB: *quotaGB,
	})
	fmt.Printf("Paired with %s as %s\n", res.HubName, res.DeviceID)

	if *shareDir != "" {
		n, err := agent.ScanAndAnnounceShares(ctx)
		if err != nil {
			fmt.Fprintf(os.Stderr, "warning: share scan failed: %v\n", err)
		} else {
			fmt.Printf("Announced %d shared P2P blobs from %s\n", n, *shareDir)
		}
		agent.StartShareWatcher(ctx)
	}
	go agent.RunControlLoop(ctx)

	srv := &http.Server{
		Addr:              *p2pListen,
		Handler:           seeder,
		ReadHeaderTimeout: 10 * time.Second,
	}
	fmt.Printf("TelaX Node P2P Range seeder listening on %s (%s)\n", *p2pListen, *p2pPublic)
	if err := srv.ListenAndServe(); err != nil {
		fmt.Fprintf(os.Stderr, "p2p seeder stopped: %v\n", err)
		os.Exit(1)
	}
}

func writeJSONOK(w http.ResponseWriter, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(errs.Envelope{Code: errs.CodeOK, Msg: "ok", Data: data})
}

func writeJSONErr(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(errs.Envelope{Code: errs.CodeInvalidArgument, Msg: msg})
}

func hostnameOrDefault() string {
	h, err := os.Hostname()
	if err != nil || h == "" {
		return "TelaX-Worker"
	}
	return h
}

func splitCSV(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}
