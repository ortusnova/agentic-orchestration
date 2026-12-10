//go:build !linux

package machine

import (
	"context"
	"log/slog"
	"runtime"
	"time"
)

// CgroupScopeUnit returns a deterministic scope unit name for machineName.
func CgroupScopeUnit(machineName string) string {
	if machineName == "" {
		return "ortus-sandbox-machine.scope"
	}
	return "ortus-sandbox-" + machineName + ".scope"
}

func (s *Smolvm) runInBackseat(ctx context.Context, env, args []string, machineName string, cfg Cgroup) (string, bool, error) {
	cfg = cfg.normalized()
	s.logger().Warn("cgroup v2 back-seat slice unavailable on non-Linux host; running sandbox without cgroup isolation",
		slog.String("os", runtime.GOOS),
		slog.String("slice", cfg.Slice),
		slog.String("machine", machineName))
	return "", false, s.run(ctx, env, args)
}

func resolveMachineCgroupDir(_, _, _ string) string { return "" }

func readCgroupResourceStats(_ string) (rssBytes, peakMemBytes uint64, cpuUsageTotal time.Duration, ok bool) {
	return 0, 0, 0, false
}

func cleanupCgroupDir(_ string) {}
