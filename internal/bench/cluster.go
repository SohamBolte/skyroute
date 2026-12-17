package bench

import (
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

type ClusterOpts struct {
	Shards      int
	Replicas    int
	Mode        string
	Seats       int
	CommitDelay time.Duration
	HoldTTL     time.Duration
	Admission   bool
	MaxInflight int
	MaxQueue    int
	MaxWait     time.Duration
	Failover    bool
}

type Cluster struct {
	Opts       ClusterOpts
	Bin        string
	LogDir     string
	Groups     [][]string
	procs      map[string]*exec.Cmd
	args       map[string][]string
	where      map[string]string // id -> agent host ("" = local process)
	GatewayURL string
}

func shardPort(s, r int) int { return 7200 + s*10 + r }

func StartCluster(bin, logDir string, o ClusterOpts) (*Cluster, error) {
	_ = os.MkdirAll(logDir, 0o755)
	c := &Cluster{Opts: o, Bin: bin, LogDir: logDir, procs: map[string]*exec.Cmd{}, args: map[string][]string{},
		where: map[string]string{}, GatewayURL: "http://127.0.0.1:7100"}
	// hostOf: where a process runs ("" = this machine); bind: its listen address.
	hostOf := func(s, r int) string {
		if Hosts == nil {
			return ""
		}
		return Hosts.shardHost(s, r)
	}
	bind := func(host string, port int) string {
		if host == "" {
			return fmt.Sprintf("127.0.0.1:%d", port)
		}
		return fmt.Sprintf("0.0.0.0:%d", port)
	}
	gwHost := ""
	if Hosts != nil {
		gwHost = Hosts.GatewayHost
		c.GatewayURL = fmt.Sprintf("http://%s:7100", gwHost)
	}
	for s := 0; s < o.Shards; s++ {
		var urls []string
		for r := 0; r < o.Replicas; r++ {
			h := hostOf(s, r)
			if h == "" {
				h = "127.0.0.1"
			}
			urls = append(urls, fmt.Sprintf("http://%s:%d", h, shardPort(s, r)))
		}
		c.Groups = append(c.Groups, urls)
	}
	for s := 0; s < o.Shards; s++ {
		for r := 0; r < o.Replicas; r++ {
			var peers []string
			for r2 := 0; r2 < o.Replicas; r2++ {
				if r2 != r {
					peers = append(peers, c.Groups[s][r2])
				}
			}
			id := fmt.Sprintf("s%dr%d", s, r)
			args := []string{"shard", "-id", id, "-shard", fmt.Sprint(s),
				"-addr", bind(hostOf(s, r), shardPort(s, r)),
				"-peers", strings.Join(peers, ","), "-mode", o.Mode,
				"-seats", fmt.Sprint(o.Seats), "-commit", o.CommitDelay.String(), "-ttl", o.HoldTTL.String()}
			if r == 0 {
				args = append(args, "-leader")
			}
			c.where[id] = hostOf(s, r)
			if err := c.spawn(id, args); err != nil {
				c.Stop()
				return nil, err
			}
		}
	}
	for _, g := range c.Groups {
		for _, u := range g {
			if err := waitHealthy(u); err != nil {
				c.Stop()
				return nil, err
			}
		}
	}
	var gs []string
	for _, g := range c.Groups {
		gs = append(gs, strings.Join(g, ","))
	}
	gargs := []string{"gateway", "-addr", bind(gwHost, 7100), "-groups", strings.Join(gs, ";"), "-mode", o.Mode,
		fmt.Sprintf("-admission=%v", o.Admission), "-max-inflight", fmt.Sprint(o.MaxInflight),
		"-max-queue", fmt.Sprint(o.MaxQueue), "-max-wait", o.MaxWait.String(), fmt.Sprintf("-failover=%v", o.Failover)}
	c.where["gateway"] = gwHost
	if err := c.spawn("gateway", gargs); err != nil {
		c.Stop()
		return nil, err
	}
	if err := waitHealthy(c.GatewayURL); err != nil {
		c.Stop()
		return nil, err
	}
	return c, nil
}

func (c *Cluster) spawn(id string, args []string) error {
	c.args[id] = args
	if h := c.where[id]; h != "" {
		return agentCall(h, "/spawn", spawnReq{ID: id, Args: args, LogDir: c.LogDir})
	}
	f, err := os.OpenFile(filepath.Join(c.LogDir, id+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	cmd := exec.Command(c.Bin, args...)
	cmd.Stdout, cmd.Stderr = f, f
	if err := cmd.Start(); err != nil {
		return err
	}
	c.procs[id] = cmd
	return nil
}

func waitHealthy(u string) error {
	for i := 0; i < 200; i++ {
		resp, err := http.Get(u + "/health")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				return nil
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("%s never became healthy", u)
}

// Kill sends SIGKILL to one replica (crash-stop failure).
func (c *Cluster) Kill(shard, replica int) {
	id := fmt.Sprintf("s%dr%d", shard, replica)
	if c.remoteSignal(id, "KILL") {
		return
	}
	if p := c.procs[id]; p != nil {
		_ = p.Process.Signal(syscall.SIGKILL)
		_, _ = p.Process.Wait()
		delete(c.procs, id)
	}
}

// Pause freezes a replica with SIGSTOP: it is alive but unresponsive, like a
// long GC pause or a network partition. Resume (SIGCONT) brings it back with
// all its in-memory state, still believing whatever role it had.
func (c *Cluster) Pause(shard, replica int) {
	if c.remoteSignal(fmt.Sprintf("s%dr%d", shard, replica), "STOP") {
		return
	}
	if p := c.procs[fmt.Sprintf("s%dr%d", shard, replica)]; p != nil {
		_ = p.Process.Signal(syscall.SIGSTOP)
	}
}

func (c *Cluster) Resume(shard, replica int) {
	if c.remoteSignal(fmt.Sprintf("s%dr%d", shard, replica), "CONT") {
		return
	}
	if p := c.procs[fmt.Sprintf("s%dr%d", shard, replica)]; p != nil {
		_ = p.Process.Signal(syscall.SIGCONT)
	}
}

// Restart starts a killed replica again as a follower. State is in memory, so
// it comes back empty and must catch up from the current leader's log.
func (c *Cluster) Restart(shard, replica int) error {
	id := fmt.Sprintf("s%dr%d", shard, replica)
	var args []string
	for _, a := range c.args[id] {
		if a != "-leader" {
			args = append(args, a)
		}
	}
	if err := c.spawn(id, args); err != nil {
		return err
	}
	return waitHealthy(c.Groups[shard][replica])
}

// remoteSignal sends sig through the agent if id runs on another machine.
func (c *Cluster) remoteSignal(id, sig string) bool {
	h := c.where[id]
	if h == "" {
		return false
	}
	if err := agentCall(h, "/signal", signalReq{ID: id, Sig: sig}); err != nil {
		log.Printf("signal %s %s: %v", sig, id, err)
	}
	return true
}

func (c *Cluster) Stop() {
	for id, h := range c.where {
		if h != "" {
			c.remoteSignal(id, "KILL")
		}
	}
	for id, p := range c.procs {
		_ = p.Process.Signal(syscall.SIGKILL)
		_, _ = p.Process.Wait()
		delete(c.procs, id)
	}
	time.Sleep(300 * time.Millisecond) // let ports free up
}
