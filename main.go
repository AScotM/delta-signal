package main

import (
	"bufio"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const version = "3.0.0"

type Config struct {
	Interval        time.Duration
	Count           int
	Warmup          time.Duration
	Format          string
	CSV             string
	JSONFile        string
	Cgroup          string
	State           string
	History         int
	Dashboard       bool
	LearnAnomalies  bool
	Replay          string
	ZScore          float64
	MinSamples      int
	Devices         bool
	Interfaces      bool
	ThresholdCPU    float64
	ThresholdMemory float64
	ThresholdIO     float64
	ThresholdPSI    float64
}

type CPU struct {
	User    uint64 `json:"user"`
	Nice    uint64 `json:"nice"`
	System  uint64 `json:"system"`
	Idle    uint64 `json:"idle"`
	IOWait  uint64 `json:"iowait"`
	IRQ     uint64 `json:"irq"`
	SoftIRQ uint64 `json:"softirq"`
	Steal   uint64 `json:"steal"`
}

func (c CPU) Total() uint64 {
	return c.User + c.Nice + c.System + c.Idle + c.IOWait + c.IRQ + c.SoftIRQ + c.Steal
}
func (c CPU) IdleAll() uint64 { return c.Idle + c.IOWait }

type Disk struct {
	Reads        uint64 `json:"reads"`
	Writes       uint64 `json:"writes"`
	ReadSectors  uint64 `json:"read_sectors"`
	WriteSectors uint64 `json:"write_sectors"`
	ReadMS       uint64 `json:"read_ms"`
	WriteMS      uint64 `json:"write_ms"`
	BusyMS       uint64 `json:"busy_ms"`
	WeightedMS   uint64 `json:"weighted_ms"`
}
type Net struct {
	RX        uint64 `json:"rx"`
	TX        uint64 `json:"tx"`
	RXPackets uint64 `json:"rx_packets"`
	TXPackets uint64 `json:"tx_packets"`
	RXErrors  uint64 `json:"rx_errors"`
	TXErrors  uint64 `json:"tx_errors"`
	RXDrops   uint64 `json:"rx_drops"`
	TXDrops   uint64 `json:"tx_drops"`
}
type PSI struct {
	Some10    float64 `json:"some_avg10"`
	Some60    float64 `json:"some_avg60"`
	Some300   float64 `json:"some_avg300"`
	SomeTotal uint64  `json:"some_total_us"`
	Full10    float64 `json:"full_avg10"`
	Full60    float64 `json:"full_avg60"`
	Full300   float64 `json:"full_avg300"`
	FullTotal uint64  `json:"full_total_us"`
	Available bool    `json:"available"`
}
type Cgroup struct {
	Path          string            `json:"path"`
	CPUUsage      uint64            `json:"cpu_usage_us"`
	CPUThrottled  uint64            `json:"cpu_throttled_us"`
	MemoryCurrent uint64            `json:"memory_current"`
	MemoryMax     string            `json:"memory_max"`
	MemoryEvents  map[string]uint64 `json:"memory_events"`
	IORead        uint64            `json:"io_read_bytes"`
	IOWrite       uint64            `json:"io_write_bytes"`
	PIDs          uint64            `json:"pids_current"`
	PSI           map[string]PSI    `json:"psi"`
	Available     bool              `json:"available"`
}
type Snapshot struct {
	Time         time.Time       `json:"time"`
	Host         string          `json:"host"`
	BootID       string          `json:"boot_id"`
	CPU          CPU             `json:"cpu"`
	Load         [3]float64      `json:"load"`
	MemTotal     uint64          `json:"mem_total"`
	MemAvailable uint64          `json:"mem_available"`
	SwapTotal    uint64          `json:"swap_total"`
	SwapFree     uint64          `json:"swap_free"`
	SwapIn       uint64          `json:"swap_in_pages"`
	SwapOut      uint64          `json:"swap_out_pages"`
	Disks        map[string]Disk `json:"disks"`
	Networks     map[string]Net  `json:"networks"`
	Pressure     map[string]PSI  `json:"pressure"`
	Cgroup       Cgroup          `json:"cgroup"`
	Errors       []string        `json:"errors,omitempty"`
}
type DiskRate struct {
	ReadIOPS    float64 `json:"read_iops"`
	WriteIOPS   float64 `json:"write_iops"`
	ReadBPS     float64 `json:"read_bytes_per_second"`
	WriteBPS    float64 `json:"write_bytes_per_second"`
	BusyPercent float64 `json:"busy_percent"`
	AwaitMS     float64 `json:"await_ms"`
	QueueDepth  float64 `json:"queue_depth"`
}
type NetRate struct {
	RXBPS     float64 `json:"rx_bytes_per_second"`
	TXBPS     float64 `json:"tx_bytes_per_second"`
	RXPackets float64 `json:"rx_packets_per_second"`
	TXPackets float64 `json:"tx_packets_per_second"`
	Errors    float64 `json:"errors_per_second"`
	Drops     float64 `json:"drops_per_second"`
}
type Alert struct {
	Metric   string  `json:"metric"`
	Severity string  `json:"severity"`
	Value    float64 `json:"value"`
	Reason   string  `json:"reason"`
	ZScore   float64 `json:"z_score,omitempty"`
}
type Sample struct {
	Time             time.Time           `json:"time"`
	Host             string              `json:"host"`
	Elapsed          float64             `json:"elapsed_seconds"`
	Baseline         bool                `json:"baseline"`
	CPUPercent       float64             `json:"cpu_percent"`
	Load             [3]float64          `json:"load"`
	MemoryPercent    float64             `json:"memory_percent"`
	SwapPercent      float64             `json:"swap_percent"`
	SwapInRate       float64             `json:"swap_in_pages_per_second"`
	SwapOutRate      float64             `json:"swap_out_pages_per_second"`
	Disk             map[string]DiskRate `json:"disks"`
	Network          map[string]NetRate  `json:"networks"`
	TotalDiskRead    float64             `json:"total_disk_read_bytes_per_second"`
	TotalDiskWrite   float64             `json:"total_disk_write_bytes_per_second"`
	TotalRX          float64             `json:"total_rx_bytes_per_second"`
	TotalTX          float64             `json:"total_tx_bytes_per_second"`
	Pressure         map[string]PSI      `json:"pressure"`
	Cgroup           Cgroup              `json:"cgroup"`
	CgroupCPUPercent float64             `json:"cgroup_cpu_percent"`
	CgroupIORead     float64             `json:"cgroup_io_read_bytes_per_second"`
	CgroupIOWrite    float64             `json:"cgroup_io_write_bytes_per_second"`
	Alerts           []Alert             `json:"alerts"`
	Errors           []string            `json:"errors,omitempty"`
}

type Statistics struct {
	Window []float64 `json:"window,omitempty"`
	EWMA   float64   `json:"ewma"`
	Count  int       `json:"count"`
	Mean   float64   `json:"mean"`
	M2     float64   `json:"m2"`
}

func (s *Statistics) Add(v float64) {
	s.Count++
	d := v - s.Mean
	s.Mean += d / float64(s.Count)
	s.M2 += d * (v - s.Mean)
}
func (s Statistics) Std() float64 {
	if s.Count < 2 {
		return 0
	}
	return math.Sqrt(s.M2 / float64(s.Count-1))
}
func (s Statistics) Z(v float64) float64 {
	sd := s.Std()
	if sd == 0 {
		return 0
	}
	return (v - s.Mean) / sd
}

type Baselines struct {
	mu       sync.Mutex
	Metrics  map[string]*Statistics `json:"metrics"`
	Identity string                 `json:"identity"`
	Schema   int                    `json:"schema"`
	History  int                    `json:"-"`
	Learn    bool                   `json:"-"`
}

func newBaselines() *Baselines {
	return &Baselines{Metrics: make(map[string]*Statistics), Schema: 3, History: 120}
}
func (b *Baselines) Check(metric string, v float64, min int, threshold float64) (float64, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.Metrics[metric]
	if st == nil {
		st = &Statistics{}
		b.Metrics[metric] = st
	}
	z := st.Z(v)
	floor := math.Max(1e-9, math.Abs(st.Mean)*0.01)
	if st.Std() < floor {
		z = (v - st.Mean) / floor
	}
	if len(st.Window) >= min {
		med := median(st.Window)
		deviations := make([]float64, len(st.Window))
		for i, x := range st.Window {
			deviations[i] = math.Abs(x - med)
		}
		robust := (v - med) / math.Max(1.4826*median(deviations), math.Max(floor, st.Std()*0.1))
		if math.Abs(robust) > math.Abs(z) {
			z = robust
		}
	}
	anomaly := st.Count >= min && math.Abs(z) >= threshold
	if !anomaly || b.Learn {
		if st.Count == 0 {
			st.EWMA = v
		} else {
			st.EWMA = 0.15*v + 0.85*st.EWMA
		}
		st.Window = append(st.Window, v)
		if len(st.Window) > b.History {
			st.Window = append([]float64(nil), st.Window[len(st.Window)-b.History:]...)
		}
		st.Count = 0
		st.Mean = 0
		st.M2 = 0
		for _, x := range st.Window {
			st.Add(x)
		}
	}
	return z, anomaly
}
func (b *Baselines) Save(path string) error {
	if path == "" {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	data, err := json.MarshalIndent(b, "", "  ")
	if err != nil {
		return err
	}
	if err = os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".delta-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if _, err = f.Write(data); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}
func loadBaselines(path string) (*Baselines, error) {
	b := newBaselines()
	if path == "" {
		return b, nil
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return b, nil
	}
	if err != nil {
		return nil, err
	}
	b.Schema = 0
	if err = json.Unmarshal(data, b); err != nil {
		return nil, err
	}
	if b.Schema != 3 {
		return nil, errors.New("incompatible baseline schema; use a new state file")
	}
	for k, v := range b.Metrics {
		if v == nil || v.Count != len(v.Window) || v.M2 < 0 {
			return nil, fmt.Errorf("invalid baseline %s", k)
		}
	}
	if b.Metrics == nil {
		b.Metrics = make(map[string]*Statistics)
	}
	return b, nil
}

func read(path string) (string, error) { b, e := os.ReadFile(path); return string(b), e }
func number(s string) uint64           { v, _ := strconv.ParseUint(strings.TrimSpace(s), 10, 64); return v }
func floating(s string) float64        { v, _ := strconv.ParseFloat(strings.TrimSpace(s), 64); return v }
func fieldsMap(path string) (map[string]uint64, error) {
	s, e := read(path)
	if e != nil {
		return nil, e
	}
	m := make(map[string]uint64)
	for _, line := range strings.Split(s, "\n") {
		f := strings.Fields(strings.ReplaceAll(line, ":", ""))
		if len(f) >= 2 {
			m[f[0]] = number(f[1])
		}
	}
	return m, nil
}
func readCPU() (CPU, error) {
	s, e := read("/proc/stat")
	if e != nil {
		return CPU{}, e
	}
	for _, line := range strings.Split(s, "\n") {
		f := strings.Fields(line)
		if len(f) >= 9 && f[0] == "cpu" {
			v := make([]uint64, 8)
			for i := range v {
				v[i] = number(f[i+1])
			}
			return CPU{v[0], v[1], v[2], v[3], v[4], v[5], v[6], v[7]}, nil
		}
	}
	return CPU{}, errors.New("aggregate cpu counters unavailable")
}
func readLoad() ([3]float64, error) {
	s, e := read("/proc/loadavg")
	if e != nil {
		return [3]float64{}, e
	}
	f := strings.Fields(s)
	if len(f) < 3 {
		return [3]float64{}, errors.New("invalid loadavg")
	}
	return [3]float64{floating(f[0]), floating(f[1]), floating(f[2])}, nil
}
func readMemory() (uint64, uint64, uint64, uint64, error) {
	m, e := fieldsMap("/proc/meminfo")
	if e != nil {
		return 0, 0, 0, 0, e
	}
	available, ok := m["MemAvailable"]
	if !ok {
		available = m["MemFree"]
	}
	return m["MemTotal"] * 1024, available * 1024, m["SwapTotal"] * 1024, m["SwapFree"] * 1024, nil
}
func readDisks() (map[string]Disk, error) {
	s, e := read("/proc/diskstats")
	if e != nil {
		return nil, e
	}
	out := make(map[string]Disk)
	for _, line := range strings.Split(s, "\n") {
		f := strings.Fields(line)
		if len(f) < 14 {
			continue
		}
		name := f[2]
		if strings.HasPrefix(name, "loop") || strings.HasPrefix(name, "ram") || strings.HasPrefix(name, "zram") {
			continue
		}
		out[name] = Disk{Reads: number(f[3]), Writes: number(f[7]), ReadSectors: number(f[5]), WriteSectors: number(f[9]), ReadMS: number(f[6]), WriteMS: number(f[10]), BusyMS: number(f[12]), WeightedMS: number(f[13])}
	}
	return out, nil
}
func readNetworks() (map[string]Net, error) {
	s, e := read("/proc/net/dev")
	if e != nil {
		return nil, e
	}
	out := make(map[string]Net)
	for _, line := range strings.Split(s, "\n") {
		parts := strings.SplitN(line, ":", 2)
		if len(parts) != 2 {
			continue
		}
		name := strings.TrimSpace(parts[0])
		if name == "lo" {
			continue
		}
		f := strings.Fields(parts[1])
		if len(f) < 16 {
			continue
		}
		out[name] = Net{RX: number(f[0]), TX: number(f[8]), RXPackets: number(f[1]), TXPackets: number(f[9]), RXErrors: number(f[2]), TXErrors: number(f[10]), RXDrops: number(f[3]), TXDrops: number(f[11])}
	}
	return out, nil
}
func parsePSI(path string) (PSI, error) {
	s, e := read(path)
	if e != nil {
		return PSI{}, e
	}
	p := PSI{Available: true}
	for _, line := range strings.Split(s, "\n") {
		f := strings.Fields(line)
		if len(f) < 2 {
			continue
		}
		vals := map[string]string{}
		for _, kv := range f[1:] {
			parts := strings.SplitN(kv, "=", 2)
			if len(parts) == 2 {
				vals[parts[0]] = parts[1]
			}
		}
		if f[0] == "some" {
			p.Some10 = floating(vals["avg10"])
			p.Some60 = floating(vals["avg60"])
			p.Some300 = floating(vals["avg300"])
			p.SomeTotal = number(vals["total"])
		}
		if f[0] == "full" {
			p.Full10 = floating(vals["avg10"])
			p.Full60 = floating(vals["avg60"])
			p.Full300 = floating(vals["avg300"])
			p.FullTotal = number(vals["total"])
		}
	}
	return p, nil
}
func safeCgroupPath(root, relative string) (string, error) {
	if !filepath.IsAbs(relative) {
		return "", errors.New("cgroup path must be absolute")
	}
	root = filepath.Clean(root)
	p := filepath.Join(root, strings.TrimPrefix(filepath.Clean(relative), "/"))
	rel, e := filepath.Rel(root, p)
	if e != nil || rel == ".." || strings.HasPrefix(rel, "../") {
		return "", errors.New("cgroup path escapes root")
	}
	return p, nil
}
func readCgroup(relative string) (Cgroup, error) {
	cg := Cgroup{Path: relative, MemoryEvents: make(map[string]uint64), PSI: make(map[string]PSI)}
	if relative == "" {
		return cg, nil
	}
	root, e := safeCgroupPath("/sys/fs/cgroup", relative)
	if e != nil {
		return cg, e
	}
	if _, e = os.Stat(root); e != nil {
		return cg, e
	}
	cg.Available = true
	cpu, err := fieldsMap(filepath.Join(root, "cpu.stat"))
	if err != nil {
		cg.Available = false
		return cg, err
	}
	cg.CPUUsage = cpu["usage_usec"]
	cg.CPUThrottled = cpu["throttled_usec"]
	if s, e := read(filepath.Join(root, "memory.current")); e == nil {
		cg.MemoryCurrent = number(s)
	}
	if s, e := read(filepath.Join(root, "memory.max")); e == nil {
		cg.MemoryMax = strings.TrimSpace(s)
	}
	if m, e := fieldsMap(filepath.Join(root, "memory.events")); e == nil {
		cg.MemoryEvents = m
	}
	if s, e := read(filepath.Join(root, "pids.current")); e == nil {
		cg.PIDs = number(s)
	}
	if s, e := read(filepath.Join(root, "io.stat")); e == nil {
		for _, line := range strings.Split(s, "\n") {
			for _, token := range strings.Fields(line) {
				parts := strings.SplitN(token, "=", 2)
				if len(parts) != 2 {
					continue
				}
				switch parts[0] {
				case "rbytes":
					cg.IORead += number(parts[1])
				case "wbytes":
					cg.IOWrite += number(parts[1])
				}
			}
		}
	}
	for _, kind := range []string{"cpu", "memory", "io"} {
		if p, e := parsePSI(filepath.Join(root, kind+".pressure")); e == nil {
			cg.PSI[kind] = p
		}
	}
	return cg, nil
}
func collect(cfg Config) Snapshot {
	host, _ := os.Hostname()
	s := Snapshot{Time: time.Now(), Host: host, Disks: make(map[string]Disk), Networks: make(map[string]Net), Pressure: make(map[string]PSI)}
	add := func(name string, e error) {
		if e != nil {
			s.Errors = append(s.Errors, name+": "+e.Error())
		}
	}
	if b, e := read("/proc/sys/kernel/random/boot_id"); e == nil {
		s.BootID = strings.TrimSpace(b)
	} else {
		add("boot_id", e)
	}
	var e error
	s.CPU, e = readCPU()
	add("cpu", e)
	s.Load, e = readLoad()
	add("load", e)
	s.MemTotal, s.MemAvailable, s.SwapTotal, s.SwapFree, e = readMemory()
	add("memory", e)
	vm, err := fieldsMap("/proc/vmstat")
	add("vmstat", err)
	s.SwapIn = vm["pswpin"]
	s.SwapOut = vm["pswpout"]
	s.Disks, e = readDisks()
	add("disks", e)
	s.Networks, e = readNetworks()
	add("networks", e)
	for _, kind := range []string{"cpu", "memory", "io"} {
		if p, e := parsePSI("/proc/pressure/" + kind); e == nil {
			s.Pressure[kind] = p
		}
	}
	s.Cgroup, e = readCgroup(cfg.Cgroup)
	add("cgroup", e)
	return s
}
func diff(a, b uint64) uint64 {
	if b < a {
		return 0
	}
	return b - a
}
func rate(a, b uint64, sec float64) float64 {
	if sec <= 0 || b < a {
		return 0
	}
	return float64(b-a) / sec
}
func pct(n, d uint64) float64 {
	if d == 0 {
		return 0
	}
	return 100 * float64(n) / float64(d)
}
func derive(prev, curr Snapshot, cfg Config) Sample {
	out := Sample{Time: curr.Time, Host: curr.Host, Load: curr.Load, Pressure: curr.Pressure, Cgroup: curr.Cgroup, Disk: make(map[string]DiskRate), Network: make(map[string]NetRate), Alerts: []Alert{}, Errors: curr.Errors}
	out.MemoryPercent = pct(diff(curr.MemAvailable, curr.MemTotal), curr.MemTotal)
	out.SwapPercent = pct(diff(curr.SwapFree, curr.SwapTotal), curr.SwapTotal)
	if prev.Time.IsZero() || prev.BootID == "" || prev.BootID != curr.BootID || prev.Host != curr.Host || len(prev.Errors) > 0 || len(curr.Errors) > 0 {
		out.Baseline = true
		return out
	}
	sec := curr.Time.Sub(prev.Time).Seconds()
	if sec <= 0 {
		out.Baseline = true
		return out
	}
	out.Elapsed = sec
	if curr.CPU.Total() < prev.CPU.Total() || curr.CPU.IdleAll() < prev.CPU.IdleAll() || curr.SwapIn < prev.SwapIn || curr.SwapOut < prev.SwapOut {
		out.Baseline = true
		out.Errors = append(out.Errors, "CPU or swap counter regression")
		return out
	}
	total := diff(prev.CPU.Total(), curr.CPU.Total())
	idle := diff(prev.CPU.IdleAll(), curr.CPU.IdleAll())
	if total > 0 && idle <= total {
		out.CPUPercent = 100 * (1 - float64(idle)/float64(total))
	}
	out.SwapInRate = rate(prev.SwapIn, curr.SwapIn, sec)
	out.SwapOutRate = rate(prev.SwapOut, curr.SwapOut, sec)
	for name, d := range curr.Disks {
		p, ok := prev.Disks[name]
		if !ok {
			continue
		}
		if d.Reads < p.Reads || d.Writes < p.Writes || d.ReadSectors < p.ReadSectors || d.WriteSectors < p.WriteSectors || d.BusyMS < p.BusyMS || d.ReadMS < p.ReadMS || d.WriteMS < p.WriteMS || d.WeightedMS < p.WeightedMS {
			out.Errors = append(out.Errors, "disk counter reset: "+name)
			continue
		}
		r := DiskRate{ReadIOPS: rate(p.Reads, d.Reads, sec), WriteIOPS: rate(p.Writes, d.Writes, sec), ReadBPS: rate(p.ReadSectors, d.ReadSectors, sec) * 512, WriteBPS: rate(p.WriteSectors, d.WriteSectors, sec) * 512, BusyPercent: math.Min(100, rate(p.BusyMS, d.BusyMS, sec)/10)}
		ops := diff(p.Reads, d.Reads) + diff(p.Writes, d.Writes)
		if ops > 0 {
			r.AwaitMS = float64(diff(p.ReadMS, d.ReadMS)+diff(p.WriteMS, d.WriteMS)) / float64(ops)
		}
		r.QueueDepth = rate(p.WeightedMS, d.WeightedMS, sec) / 1000
		out.Disk[name] = r
		if isWholeDisk(name) {
			out.TotalDiskRead += r.ReadBPS
			out.TotalDiskWrite += r.WriteBPS
		}
	}
	for name, n := range curr.Networks {
		p, ok := prev.Networks[name]
		if !ok {
			continue
		}
		if n.RX < p.RX || n.TX < p.TX || n.RXPackets < p.RXPackets || n.TXPackets < p.TXPackets || n.RXErrors < p.RXErrors || n.TXErrors < p.TXErrors || n.RXDrops < p.RXDrops || n.TXDrops < p.TXDrops {
			out.Errors = append(out.Errors, "network counter reset: "+name)
			continue
		}
		r := NetRate{RXBPS: rate(p.RX, n.RX, sec), TXBPS: rate(p.TX, n.TX, sec), RXPackets: rate(p.RXPackets, n.RXPackets, sec), TXPackets: rate(p.TXPackets, n.TXPackets, sec), Errors: rate(p.RXErrors+p.TXErrors, n.RXErrors+n.TXErrors, sec), Drops: rate(p.RXDrops+p.TXDrops, n.RXDrops+n.TXDrops, sec)}
		out.Network[name] = r
		if _, err := os.Stat(filepath.Join("/sys/class/net", name, "device")); err == nil {
			out.TotalRX += r.RXBPS
			out.TotalTX += r.TXBPS
		}
	}
	if curr.Cgroup.Available && prev.Cgroup.Available {
		if curr.Cgroup.CPUUsage < prev.Cgroup.CPUUsage || curr.Cgroup.IORead < prev.Cgroup.IORead || curr.Cgroup.IOWrite < prev.Cgroup.IOWrite {
			out.Errors = append(out.Errors, "cgroup counter reset")
			return out
		}
		out.CgroupCPUPercent = rate(prev.Cgroup.CPUUsage, curr.Cgroup.CPUUsage, sec) / 10000
		out.CgroupIORead = rate(prev.Cgroup.IORead, curr.Cgroup.IORead, sec)
		out.CgroupIOWrite = rate(prev.Cgroup.IOWrite, curr.Cgroup.IOWrite, sec)
	}
	return out
}
func isWholeDisk(name string) bool {
	root := filepath.Join("/sys/class/block", name)
	if _, e := os.Stat(root); e != nil {
		return false
	}
	if _, e := os.Stat(filepath.Join(root, "partition")); e == nil {
		return false
	}
	slaves, e := os.ReadDir(filepath.Join(root, "slaves"))
	return e == nil && len(slaves) == 0
}

func analyze(s *Sample, cfg Config, b *Baselines) {
	if s.Baseline || len(s.Errors) > 0 {
		return
	}
	metrics := map[string]float64{"cpu.percent": s.CPUPercent, "memory.percent": s.MemoryPercent, "swap.in": s.SwapInRate, "swap.out": s.SwapOutRate, "disk.read": s.TotalDiskRead, "disk.write": s.TotalDiskWrite, "network.rx": s.TotalRX, "network.tx": s.TotalTX, "cgroup.cpu": s.CgroupCPUPercent}
	if !s.Cgroup.Available {
		delete(metrics, "cgroup.cpu")
	}
	for kind, p := range s.Pressure {
		if p.Available {
			metrics["psi."+kind+".some10"] = p.Some10
			metrics["psi."+kind+".full10"] = p.Full10
		}
	}
	keys := make([]string, 0, len(metrics))
	for k := range metrics {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		v := metrics[k]
		if math.IsNaN(v) || math.IsInf(v, 0) {
			continue
		}
		z, anomaly := b.Check(k, v, cfg.MinSamples, cfg.ZScore)
		if anomaly {
			s.Alerts = append(s.Alerts, Alert{Metric: k, Severity: "warning", Value: v, Reason: "statistical baseline deviation", ZScore: z})
		}
	}
	threshold := func(k string, v, limit float64) {
		if limit > 0 && v >= limit {
			s.Alerts = append(s.Alerts, Alert{Metric: k, Severity: "critical", Value: v, Reason: fmt.Sprintf("threshold %.2f exceeded", limit)})
		}
	}
	threshold("cpu.percent", s.CPUPercent, cfg.ThresholdCPU)
	threshold("memory.percent", s.MemoryPercent, cfg.ThresholdMemory)
	threshold("disk.write.bytes_per_second", s.TotalDiskWrite, cfg.ThresholdIO)
	threshold("disk.read.bytes_per_second", s.TotalDiskRead, cfg.ThresholdIO)
	for k, p := range s.Pressure {
		if p.Available {
			threshold("psi."+k+".some10", p.Some10, cfg.ThresholdPSI)
		}
	}
}
func human(v float64) string {
	units := []string{"B", "KiB", "MiB", "GiB", "TiB"}
	i := 0
	for v >= 1024 && i < len(units)-1 {
		v /= 1024
		i++
	}
	return fmt.Sprintf("%.1f %s", v, units[i])
}
func printText(s Sample, cfg Config) {
	fmt.Printf("\nDELTA-SIGNAL v%s  %s  %s\n", version, s.Host, s.Time.Format(time.RFC3339))
	if s.Baseline {
		fmt.Println("BASELINE  waiting for valid next snapshot")
		for _, e := range s.Errors {
			fmt.Println("WARNING", e)
		}
		return
	}
	fmt.Printf("CPU %6.2f%%  LOAD %.2f %.2f %.2f  MEM %.2f%%  SWAP %.2f%%  ELAPSED %.2fs\n", s.CPUPercent, s.Load[0], s.Load[1], s.Load[2], s.MemoryPercent, s.SwapPercent, s.Elapsed)
	fmt.Printf("SWAP in %.2f pages/s out %.2f pages/s  DISK read %s/s write %s/s\n", s.SwapInRate, s.SwapOutRate, human(s.TotalDiskRead), human(s.TotalDiskWrite))
	fmt.Printf("NET rx %s/s tx %s/s\n", human(s.TotalRX), human(s.TotalTX))
	for _, kind := range []string{"cpu", "memory", "io"} {
		if p, ok := s.Pressure[kind]; ok && p.Available {
			fmt.Printf("PSI %-6s some %.2f%%/%.2f%%/%.2f%% full %.2f%%/%.2f%%/%.2f%%\n", kind, p.Some10, p.Some60, p.Some300, p.Full10, p.Full60, p.Full300)
		}
	}
	if s.Cgroup.Available {
		fmt.Printf("CGROUP %s CPU %.2f%% MEM %s PIDS %d IO %s/s %s/s\n", s.Cgroup.Path, s.CgroupCPUPercent, human(float64(s.Cgroup.MemoryCurrent)), s.Cgroup.PIDs, human(s.CgroupIORead), human(s.CgroupIOWrite))
	}
	if cfg.Devices {
		keys := make([]string, 0, len(s.Disk))
		for k := range s.Disk {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			d := s.Disk[k]
			fmt.Printf("DISK %-14s rIOPS %9.1f wIOPS %9.1f read %10s/s write %10s/s busy %5.1f%% await %7.2fms\n", k, d.ReadIOPS, d.WriteIOPS, human(d.ReadBPS), human(d.WriteBPS), d.BusyPercent, d.AwaitMS)
		}
	}
	if cfg.Interfaces {
		keys := make([]string, 0, len(s.Network))
		for k := range s.Network {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			n := s.Network[k]
			fmt.Printf("NET  %-14s rx %10s/s tx %10s/s errors %.2f/s drops %.2f/s\n", k, human(n.RXBPS), human(n.TXBPS), n.Errors, n.Drops)
		}
	}
	for _, a := range s.Alerts {
		fmt.Printf("ALERT %-8s %-28s value=%g z=%.2f %s\n", a.Severity, a.Metric, a.Value, a.ZScore, a.Reason)
	}
	for _, e := range s.Errors {
		fmt.Printf("WARNING %s\n", e)
	}
}

type Writer struct {
	csvFile   *os.File
	csvWriter *csv.Writer
	jsonFile  *os.File
}

func newWriter(cfg Config) (*Writer, error) {
	w := &Writer{}
	if cfg.CSV != "" {
		if e := os.MkdirAll(filepath.Dir(cfg.CSV), 0750); e != nil {
			return nil, e
		}
		f, e := os.OpenFile(cfg.CSV, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0640)
		if e != nil {
			return nil, e
		}
		w.csvFile = f
		w.csvWriter = csv.NewWriter(f)
		stat, e := f.Stat()
		if e != nil {
			w.Close()
			return nil, e
		}
		if stat.Size() == 0 {
			w.csvWriter.Write([]string{"time", "host", "elapsed_seconds", "cpu_percent", "memory_percent", "swap_percent", "swap_in_pages_per_second", "swap_out_pages_per_second", "disk_read_bytes_per_second", "disk_write_bytes_per_second", "network_rx_bytes_per_second", "network_tx_bytes_per_second", "cgroup_cpu_percent", "alerts"})
			w.csvWriter.Flush()
			if e = w.csvWriter.Error(); e != nil {
				w.Close()
				return nil, e
			}
		}
	}
	if cfg.JSONFile != "" {
		if e := os.MkdirAll(filepath.Dir(cfg.JSONFile), 0750); e != nil {
			w.Close()
			return nil, e
		}
		f, e := os.OpenFile(cfg.JSONFile, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0640)
		if e != nil {
			w.Close()
			return nil, e
		}
		w.jsonFile = f
	}
	return w, nil
}
func (w *Writer) Write(s Sample) error {
	if w.csvWriter != nil {
		row := []string{s.Time.Format(time.RFC3339Nano), s.Host, fmt.Sprint(s.Elapsed), fmt.Sprint(s.CPUPercent), fmt.Sprint(s.MemoryPercent), fmt.Sprint(s.SwapPercent), fmt.Sprint(s.SwapInRate), fmt.Sprint(s.SwapOutRate), fmt.Sprint(s.TotalDiskRead), fmt.Sprint(s.TotalDiskWrite), fmt.Sprint(s.TotalRX), fmt.Sprint(s.TotalTX), fmt.Sprint(s.CgroupCPUPercent), fmt.Sprint(len(s.Alerts))}
		if e := w.csvWriter.Write(row); e != nil {
			return e
		}
		w.csvWriter.Flush()
		if e := w.csvWriter.Error(); e != nil {
			return e
		}
	}
	if w.jsonFile != nil {
		b, e := json.Marshal(s)
		if e != nil {
			return e
		}
		if _, e = w.jsonFile.Write(append(b, '\n')); e != nil {
			return e
		}
	}
	return nil
}
func (w *Writer) Close() error {
	var first error
	if w.csvWriter != nil {
		w.csvWriter.Flush()
		first = w.csvWriter.Error()
	}
	if w.csvFile != nil {
		if e := w.csvFile.Close(); first == nil {
			first = e
		}
	}
	if w.jsonFile != nil {
		if e := w.jsonFile.Close(); first == nil {
			first = e
		}
	}
	return first
}
func parse() (Config, error) {
	var c Config
	interval := flag.Duration("interval", time.Second, "sampling interval")
	warmup := flag.Duration("warmup", 250*time.Millisecond, "single-shot sampling delay")
	flag.IntVar(&c.Count, "count", 0, "number of emitted samples, zero for continuous mode")
	flag.StringVar(&c.Format, "format", "text", "output format: text, json, ndjson")
	flag.StringVar(&c.CSV, "csv", "", "append flat CSV records")
	flag.StringVar(&c.JSONFile, "json-file", "", "append full JSONL records")
	flag.StringVar(&c.Cgroup, "cgroup", "", "absolute cgroup v2 relative path, e.g. /system.slice")
	flag.StringVar(&c.State, "state", "", "persistent anomaly baseline JSON file")
	flag.Float64Var(&c.ZScore, "zscore", 3.0, "statistical anomaly Z-score threshold")
	flag.IntVar(&c.MinSamples, "min-samples", 20, "minimum baseline observations")
	flag.BoolVar(&c.Devices, "devices", false, "show per-device disk metrics")
	flag.BoolVar(&c.Interfaces, "interfaces", false, "show per-interface network metrics")
	flag.Float64Var(&c.ThresholdCPU, "cpu-alert", 95, "CPU utilization alert threshold percent")
	flag.Float64Var(&c.ThresholdMemory, "memory-alert", 95, "memory utilization alert threshold percent")
	flag.Float64Var(&c.ThresholdIO, "io-alert", 0, "disk write bytes per second alert threshold, zero disables")
	flag.Float64Var(&c.ThresholdPSI, "psi-alert", 20, "PSI some avg10 threshold percent")
	showVersion := flag.Bool("version", false, "print version")
	flag.IntVar(&c.History, "history", 120, "rolling baseline window")
	flag.BoolVar(&c.Dashboard, "dashboard", false, "ANSI live dashboard")
	flag.BoolVar(&c.LearnAnomalies, "learn-anomalies", false, "include anomalous samples in baseline")
	flag.StringVar(&c.Replay, "replay", "", "replay NDJSON telemetry")
	flag.Parse()
	if *showVersion {
		fmt.Println(version)
		os.Exit(0)
	}
	c.Interval = *interval
	c.Warmup = *warmup
	if c.Interval <= 0 || c.Warmup <= 0 || c.Count < 0 || c.MinSamples < 2 || c.ZScore <= 0 || math.IsNaN(c.ZScore) || math.IsInf(c.ZScore, 0) || c.History < c.MinSamples || c.History > 100000 {
		return c, errors.New("invalid sampling or anomaly configuration")
	}
	if c.Format != "text" && c.Format != "json" && c.Format != "ndjson" {
		return c, errors.New("format must be text, json or ndjson")
	}
	for _, v := range []float64{c.ThresholdCPU, c.ThresholdMemory, c.ThresholdIO, c.ThresholdPSI} {
		if v < 0 || math.IsNaN(v) || math.IsInf(v, 0) {
			return c, errors.New("invalid threshold")
		}
	}
	if c.Format == "json" && c.Count != 1 && c.Replay == "" {
		return c, errors.New("json requires -count 1; use ndjson for streams")
	}
	if c.Dashboard && c.Format != "text" {
		return c, errors.New("dashboard requires text format")
	}
	return c, nil
}
func emit(s Sample, cfg Config) error {
	switch cfg.Format {
	case "json":
		b, e := json.MarshalIndent(s, "", "  ")
		if e != nil {
			return e
		}
		fmt.Println(string(b))
	case "ndjson":
		b, e := json.Marshal(s)
		if e != nil {
			return e
		}
		fmt.Println(string(b))
	default:
		if cfg.Dashboard {
			dashboard(s)
		} else {
			printText(s, cfg)
		}
	}
	return nil
}
func run(cfg Config) error {

	if cfg.Dashboard {
		fmt.Print("\x1b[?1049h\x1b[?25l")
		defer fmt.Print("\x1b[0m\x1b[?25h\x1b[?1049l")
	}
	if cfg.Replay != "" {
		return replay(cfg)
	}
	b, e := loadBaselines(cfg.State)
	if e != nil {
		return fmt.Errorf("load baseline: %w", e)
	}
	w, e := newWriter(cfg)
	if e != nil {
		return e
	}
	defer w.Close()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	prev := collect(cfg)
	kernel, _ := read("/proc/sys/kernel/osrelease")
	identity := prev.Host + "|" + strings.TrimSpace(kernel) + "|" + cfg.Cgroup
	if b.Identity != "" && b.Identity != identity {
		return errors.New("baseline identity mismatch")
	}
	b.Identity = identity
	b.History = cfg.History
	b.Learn = cfg.LearnAnomalies
	if cfg.Count == 1 {
		timer := time.NewTimer(cfg.Warmup)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		}
		curr := collect(cfg)
		s := derive(prev, curr, cfg)
		analyze(&s, cfg, b)
		if e = emit(s, cfg); e != nil {
			return e
		}
		if e = w.Write(s); e != nil {
			return e
		}
		return b.Save(cfg.State)
	}
	ticker := time.NewTicker(cfg.Interval)
	defer ticker.Stop()
	emitted := 0
	for {
		select {
		case <-ctx.Done():
			return b.Save(cfg.State)
		case <-ticker.C:
			curr := collect(cfg)
			s := derive(prev, curr, cfg)
			analyze(&s, cfg, b)
			if e = emit(s, cfg); e != nil {
				return e
			}
			if e = w.Write(s); e != nil {
				return e
			}
			prev = curr
			emitted++
			if cfg.State != "" && emitted%10 == 0 {
				if e = b.Save(cfg.State); e != nil {
					return e
				}
			}
			if cfg.Count > 0 && emitted >= cfg.Count {
				return b.Save(cfg.State)
			}
		}
	}
}
func main() {
	cfg, e := parse()
	if e == nil {
		e = run(cfg)
	}
	if e != nil {
		fmt.Fprintln(os.Stderr, "delta-signal:", e)
		os.Exit(1)
	}
}

func median(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	x := append([]float64(nil), values...)
	sort.Float64s(x)
	n := len(x)
	if n%2 == 1 {
		return x[n/2]
	}
	return (x[n/2-1] + x[n/2]) / 2
}
func dashboard(s Sample) {
	fmt.Print("\x1b[H\x1b[2J\x1b[38;2;100;210;230mDELTA-SIGNAL 3.0 | LINUX BEHAVIOURAL INTELLIGENCE\x1b[0m\n")
	fmt.Printf("%s | %s | %.2fs\n\n", s.Host, s.Time.Format(time.RFC3339), s.Elapsed)
	if s.Baseline {
		fmt.Println("Waiting for valid interval")
		for _, e := range s.Errors {
			fmt.Println(e)
		}
		return
	}
	bar := func(name string, v float64) {
		n := int(math.Max(0, math.Min(40, v*0.4)))
		fmt.Printf("%-15s \x1b[38;2;%d;%d;120m%s\x1b[38;2;65;75;90m%s\x1b[0m %6.2f%%\n", name, 50+int(math.Min(200, v*2)), 210-int(math.Min(160, v*1.6)), strings.Repeat("█", n), strings.Repeat("░", 40-n), v)
	}
	bar("CPU", s.CPUPercent)
	bar("Memory", s.MemoryPercent)
	bar("Swap", s.SwapPercent)
	for _, k := range []string{"cpu", "memory", "io"} {
		if p, ok := s.Pressure[k]; ok {
			bar("PSI "+k, p.Some10)
		}
	}
	fmt.Printf("\nDisk RX %s/s TX %s/s | Network RX %s/s TX %s/s\n", human(s.TotalDiskRead), human(s.TotalDiskWrite), human(s.TotalRX), human(s.TotalTX))
	for _, a := range s.Alerts {
		fmt.Printf("\x1b[38;2;240;150;90m%s %s z=%.2f\x1b[0m\n", a.Severity, a.Metric, a.ZScore)
	}
	for _, e := range s.Errors {
		fmt.Println("WARNING", e)
	}
	fmt.Println("\nCtrl+C to exit")
}
func replay(cfg Config) error {
	f, e := os.Open(cfg.Replay)
	if e != nil {
		return e
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 65536), 16<<20)
	n := 0
	for sc.Scan() {
		var s Sample
		if e = json.Unmarshal(sc.Bytes(), &s); e != nil {
			return e
		}
		if e = emit(s, cfg); e != nil {
			return e
		}
		n++
		if cfg.Count > 0 && n >= cfg.Count {
			break
		}
	}
	return sc.Err()
}
