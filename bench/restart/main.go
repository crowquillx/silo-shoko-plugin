// Command restart measures what a plugin process costs Shoko and this machine
// when Silo starts it again. It drives the real plugin binary as Silo's plugin
// host does, against a fake Shoko, and never contacts a real server.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	sdkruntime "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginsdk/runtime"
	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/go-plugin"
	"golang.org/x/net/websocket"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/crowquillx/silo-shoko-plugin/internal/vfs"
)

type process struct {
	client *plugin.Client
	rpc    *sdkruntime.Client
	pid    int
}

type bench struct {
	fake              *fakeShoko
	url, root, source string
	binary            string
	log, lock         *os.File
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func (b *bench) connection(extra map[string]any) map[string]any {
	value := map[string]any{"base_url": b.url, "api_key": "bench-key", "vfs_root": b.root,
		"managed_folder_map": fmt.Sprintf(`{"1":%q}`, b.source), "animap": false}
	for key, item := range extra {
		value[key] = item
	}
	return value
}

func (b *bench) configure(p *process, extra map[string]any) {
	value, err := structpb.NewStruct(b.connection(extra))
	check(err)
	_, err = p.rpc.Runtime().Configure(context.Background(), &pluginv1.ConfigureRequest{Config: []*pluginv1.ConfigEntry{{Key: "connection", Value: value}}})
	check(err)
}

// start launches and configures a process, as Silo's Host.Start does.
func (b *bench) start(extra map[string]any) *process {
	cmd := exec.Command(b.binary)
	// Any proxied request would fail: only the fake server is reachable.
	cmd.Env = append(os.Environ(), "HTTPS_PROXY=http://127.0.0.1:9", "NO_PROXY=127.0.0.1,localhost")
	client := plugin.NewClient(&plugin.ClientConfig{
		HandshakeConfig: sdkruntime.HandshakeConfig(), Plugins: sdkruntime.DefaultPluginSet(sdkruntime.CapabilityServers{}),
		Cmd: cmd, AllowedProtocols: []plugin.Protocol{plugin.ProtocolGRPC}, Stderr: b.log, Logger: hclog.NewNullLogger(),
	})
	protocol, err := client.Client()
	check(err)
	raw, err := protocol.Dispense(sdkruntime.PluginSetName)
	check(err)
	p := &process{client: client, rpc: raw.(*sdkruntime.Client), pid: client.ReattachConfig().Pid}
	b.configure(p, extra)
	return p
}

func (p *process) crash() {
	check(syscall.Kill(p.pid, syscall.SIGKILL))
	p.client.Kill()
}

func procStatus(pid int, field string) int {
	data, _ := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	for line := range strings.Lines(string(data)) {
		if rest, ok := strings.CutPrefix(line, field+":"); ok {
			value, _ := strconv.Atoi(strings.Fields(rest)[0])
			return value
		}
	}
	return -1
}

func cpu(pid int) time.Duration {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0
	}
	fields := strings.Fields(string(data[strings.LastIndexByte(string(data), ')')+1:]))
	user, _ := strconv.Atoi(fields[11])
	system, _ := strconv.Atoi(fields[12])
	return time.Duration(user+system) * 10 * time.Millisecond
}

func written(pid int) int {
	data, _ := os.ReadFile(fmt.Sprintf("/proc/%d/io", pid))
	for line := range strings.Lines(string(data)) {
		if rest, ok := strings.CutPrefix(line, "wchar: "); ok {
			value, _ := strconv.Atoi(strings.TrimSpace(rest))
			return value
		}
	}
	return 0
}

func (b *bench) backdate(age time.Duration) {
	at := time.Now().Add(-age)
	check(os.Chtimes(vfs.SnapshotPath(b.root), at, at))
}

var crawledAt = regexp.MustCompile(`"crawled_at":"[^"]*"`)

// backdateCrawl makes the last full crawl look older; a build without the
// field has none to change.
func (b *bench) backdateCrawl(age time.Duration) {
	path := vfs.SnapshotPath(b.root)
	data, err := os.ReadFile(path)
	check(err)
	data = crawledAt.ReplaceAll(data, []byte(`"crawled_at":"`+time.Now().Add(-age).UTC().Format(time.RFC3339)+`"`))
	check(os.WriteFile(path, data, 0o600))
}

// watch waits until hubs more connections to the event hub are open and the
// processes then stay quiet, and reports what that took.
func (b *bench) watch(name string, hubs int64, processes ...*process) {
	b.fake.reset()
	cpuBefore, writtenBefore := time.Duration(0), 0
	for _, p := range processes {
		cpuBefore += cpu(p.pid)
		writtenBefore += written(p.pid)
	}
	started := time.Now()
	locked := false
	for b.fake.hubs.Load() < hubs {
		// The plugin waits 30 seconds before it connects, so the lock other
		// timed runs share is only taken for the end of that.
		if b.lock != nil && !locked && time.Since(started) > 24*time.Second {
			locked = syscall.Flock(int(b.lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) == nil
		}
		if time.Since(started) > 90*time.Second {
			log.Fatalf("%s: never connected", name)
		}
		time.Sleep(20 * time.Millisecond)
	}
	connected := time.Now()
	last, requests, used := connected, b.fake.total.Load(), time.Duration(0)
	for time.Since(last) < 4*time.Second && time.Since(connected) < 3*time.Minute {
		time.Sleep(50 * time.Millisecond)
		now, total := b.fake.total.Load(), time.Duration(0)
		for _, p := range processes {
			total += cpu(p.pid)
		}
		if now != requests || total-used >= 20*time.Millisecond {
			last, requests, used = time.Now(), now, total
		}
	}
	if locked {
		name += " (locked)"
		check(syscall.Flock(int(b.lock.Fd()), syscall.LOCK_UN))
	}
	peak, total, wrote := 0, time.Duration(0), 0
	for _, p := range processes {
		peak = max(peak, procStatus(p.pid, "VmHWM"))
		total += cpu(p.pid)
		wrote += written(p.pid)
	}
	b.fake.mu.Lock()
	hub := b.fake.routes["/signalr/aggregate"] + b.fake.routes["/signalr/aggregate/negotiate"]
	posters := b.fake.routes["/api/plugin/season-posters/show-posters"]
	b.fake.mu.Unlock()
	fmt.Printf("%-42s requests %5d  wall %7.2fs  CPU %6.2fs  peak RSS %4d MiB  written %6.1f MB\n", name,
		int(requests)-hub-posters, last.Sub(connected).Seconds(), (total - cpuBefore).Seconds(), peak/1024, float64(wrote-writtenBefore)/1e6)
}

func main() {
	log.SetFlags(0)
	binary := flag.String("plugin", "", "plugin binary")
	dir := flag.String("dir", "", "new directory for the VFS, on a real disk")
	source := flag.String("source", "", "media root; created when missing")
	size := flag.String("size", "typical", "small, typical or huge")
	latency := flag.Duration("latency", 0, "added to every response")
	scenario := flag.String("scenario", "", "restart, setting, server, configure, configure-crawl, crash, crash-crawl, two or old-crawl")
	lock := flag.String("lock", "", "lock file to hold while measuring")
	age := flag.Duration("age", 11*time.Minute, "how old the last commit is")
	flag.Parse()
	var err error
	b := &bench{binary: *binary, source: *source, fake: &fakeShoko{library: sizes[*size], latency: *latency, routes: map[string]int{}, streams: map[*websocket.Conn]bool{}}}
	if _, err := os.Stat(b.source); os.IsNotExist(err) {
		check(b.fake.makeSource(b.source))
	}
	check(os.Mkdir(*dir, 0o755))
	defer os.RemoveAll(*dir)
	b.root = filepath.Join(*dir, "vfs")
	b.log, err = os.Create(filepath.Join(*dir, "plugin.log"))
	check(err)
	if *lock != "" {
		b.lock, err = os.Open(*lock)
		check(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	check(err)
	b.url = "http://" + listener.Addr().String()
	go func() { _ = http.Serve(listener, b.fake) }()
	config, _ := json.Marshal(b.connection(nil))
	configPath := filepath.Join(*dir, "config.json")
	check(os.WriteFile(configPath, config, 0o600))
	b.fake.latency = 0
	if output, err := exec.Command(b.binary, "bootstrap", "-config", configPath).CombinedOutput(); err != nil {
		log.Fatalf("bootstrap: %v\n%s", err, output)
	}
	b.fake.latency = *latency

	name := *scenario + " " + age.String()
	switch *scenario {
	case "restart":
		b.backdate(*age)
		p := b.start(nil)
		b.watch(name, 1, p)
		p.client.Kill()
	case "old-crawl":
		b.backdateCrawl(27 * time.Hour)
		b.backdate(*age)
		p := b.start(nil)
		b.watch(name, 1, p)
		p.client.Kill()
	case "setting", "server", "crash":
		// A process follows Shoko; Silo then replaces it.
		b.backdate(time.Minute)
		p := b.start(nil)
		b.watch("(first process)", 1, p)
		if *scenario == "crash" {
			p.crash()
		} else {
			p.client.Kill()
		}
		b.backdate(*age)
		extra := map[string]map[string]any{"setting": {"short_season_titles": true}, "server": {"api_key": "another-user"}}[*scenario]
		p = b.start(extra)
		b.watch(name, 1, p)
		p.client.Kill()
	case "configure":
		b.backdate(time.Minute)
		p := b.start(nil)
		b.watch("(first process)", 1, p)
		b.backdate(*age)
		b.configure(p, nil)
		b.watch(name, 1, p)
		p.client.Kill()
	case "configure-crawl", "crash-crawl":
		// Interrupt the crawl of a long restart when it is half done.
		b.backdate(10 * time.Hour)
		p := b.start(nil)
		b.fake.reset()
		for b.fake.total.Load() < int64(b.fake.series+b.fake.groups) {
			time.Sleep(5 * time.Millisecond)
		}
		if *scenario == "crash-crawl" {
			p.crash()
			p = b.start(nil)
		} else {
			b.configure(p, nil)
		}
		b.watch(name, 1, p)
		p.client.Kill()
	case "two":
		b.backdate(*age)
		first, second := b.start(nil), b.start(nil)
		b.watch(name, 2, first, second)
		first.client.Kill()
		second.client.Kill()
	default:
		log.Fatalf("unknown scenario %q", *scenario)
	}
	if view, err := os.ReadFile(filepath.Join(*dir, "plugin.log")); err == nil {
		for line := range strings.Lines(string(view)) {
			if !strings.Contains(line, "listening to") && !strings.Contains(line, "connection lost") {
				fmt.Print("    ", line)
			}
		}
	}
}
