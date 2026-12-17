package bench

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

// Hosts, when set, makes StartCluster run on other machines instead of
// 127.0.0.1. Each machine runs `skyreroute agent`, which starts and signals
// processes for the bench. Replica r of shard s goes on ShardHosts[(s+r) % n],
// so with n a multiple of 3 and host i in zone i%3, a shard's three replicas
// are always in three different availability zones and leaders are spread
// across hosts. The gateway runs on GatewayHost.
var Hosts *HostPlan

type HostPlan struct {
	ShardHosts  []string // private IPs
	GatewayHost string
}

const agentPort = 7000

func (h *HostPlan) shardHost(s, r int) string { return h.ShardHosts[(s+r)%len(h.ShardHosts)] }

type spawnReq struct {
	ID     string   `json:"id"`
	Args   []string `json:"args"`
	LogDir string   `json:"log_dir"`
}

type signalReq struct {
	ID  string `json:"id"`
	Sig string `json:"sig"` // KILL | STOP | CONT
}

func agentCall(host, path string, v any) error {
	b, _ := json.Marshal(v)
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Post(fmt.Sprintf("http://%s:%d%s", host, agentPort, path), "application/json", bytes.NewReader(b))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("agent %s%s: status %d", host, path, resp.StatusCode)
	}
	return nil
}

// RunAgent serves the process-control API on one machine.
func RunAgent(addr, bin string) error {
	var mu sync.Mutex
	procs := map[string]*exec.Cmd{}
	kill := func(id string) {
		if p := procs[id]; p != nil {
			_ = p.Process.Signal(syscall.SIGCONT) // a stopped process cannot exit otherwise
			_ = p.Process.Signal(syscall.SIGKILL)
			_, _ = p.Process.Wait()
			delete(procs, id)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /spawn", func(w http.ResponseWriter, r *http.Request) {
		var req spawnReq
		if json.NewDecoder(r.Body).Decode(&req) != nil {
			w.WriteHeader(400)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		kill(req.ID)
		_ = os.MkdirAll(req.LogDir, 0o755)
		f, err := os.OpenFile(filepath.Join(req.LogDir, req.ID+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		cmd := exec.Command(bin, req.Args...)
		cmd.Stdout, cmd.Stderr = f, f
		if err := cmd.Start(); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		procs[req.ID] = cmd
	})
	mux.HandleFunc("POST /signal", func(w http.ResponseWriter, r *http.Request) {
		var req signalReq
		if json.NewDecoder(r.Body).Decode(&req) != nil {
			w.WriteHeader(400)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		p := procs[req.ID]
		switch {
		case p == nil:
		case req.Sig == "KILL":
			kill(req.ID)
		case req.Sig == "STOP":
			_ = p.Process.Signal(syscall.SIGSTOP)
		case req.Sig == "CONT":
			_ = p.Process.Signal(syscall.SIGCONT)
		default:
			w.WriteHeader(400)
		}
	})
	mux.HandleFunc("POST /killall", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		for id := range procs {
			kill(id)
		}
	})
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	log.Printf("agent listening on %s, bin=%s", addr, bin)
	return http.ListenAndServe(addr, mux)
}
