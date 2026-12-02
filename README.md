# Delta-Signal 3.0

Linux behavioural telemetry and anomaly detection, written in Go using only the standard library. GPL-3.0.

## Build

    go build -o delta-signal main.go
    go test main.go main_test.go

## Usage

    ./delta-signal -dashboard -interval 2s
    ./delta-signal -count 1 -format json
    ./delta-signal -devices -interfaces -interval 5s -state baseline-v3.json
    ./delta-signal -count 60 -format ndjson -json-file telemetry.ndjson
    ./delta-signal -replay telemetry.ndjson -format ndjson
    ./delta-signal -cgroup /system.slice -count 5

All original flags remain available; use -h for details. JSON is single-shot; NDJSON is for streams. Replay displays recorded samples without retraining. Dashboard uses ANSI alternate screen. Ctrl+C exits. Kernel interfaces are read-only; state and export files are written only when requested.

## Statistics

Rolling accepted-observation window (-history, default 120), Welford variance recomputed from the window, median/MAD deviation and a relative variance floor. The larger absolute deviation score is used. EWMA is stored as a smoothed reference, not an independent alert detector. Anomalies are excluded by default; -learn-anomalies enables adaptation. Persistent changes can require a fresh baseline. Use a new state file for v3; host, kernel and cgroup path identify the baseline. State writes use a unique temporary file and atomic rename. Do not share a state file between concurrent instances.

## Accounting

Disk totals use sysfs whole leaf devices, excluding loop, ram and zram; stacked or virtual storage may require interpretation. Network totals include interfaces with a sysfs device link; virtual-only networks may report zero aggregate while per-interface metrics remain visible. Disk queue depth derives from weighted I/O time. CPU and swap counter regression invalidates the interval; disk and network regressions are reported and skipped. Collection errors suppress statistical training for the affected sample. Cgroup CPU is expressed as percent of one logical CPU and can exceed 100%.

## Limitations

Heuristic anomaly alerts are not proof of faults. Missing optional PSI and cgroup controller values are not fully distinguished from zero. No per-core telemetry, CUSUM, correlation, Prometheus exporter or extended VM statistics in this release. Dashboard uses fixed-width bars. Tested on Linux, not on the target Fedora server. State identity is not cryptographic integrity verification.
