//go:build linux

package transport

import (
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"unsafe"
)

const (
	ioctlTIOCGPTN   = 0x80045430
	ioctlTIOCSPTLCK = 0x40045431
	ioctlTIOCSWINSZ = 0x5414
)

type ptyWinsize struct {
	Row    uint16
	Col    uint16
	Xpixel uint16
	Ypixel uint16
}

// openPTY allocates a new Linux PTY master/slave pair via /dev/ptmx without
// requiring elevated privileges (works inside PodSecurity: restricted pods).
func openPTY(cols, rows uint16) (*os.File, *os.File, error) {
	master, err := os.OpenFile("/dev/ptmx", os.O_RDWR|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, nil, fmt.Errorf("open /dev/ptmx: %w", err)
	}

	var unlock int32
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, master.Fd(), ioctlTIOCSPTLCK, uintptr(unsafe.Pointer(&unlock))); errno != 0 { // #nosec G103 -- standard Linux TIOCSPTLCK ioctl
		_ = master.Close()
		return nil, nil, fmt.Errorf("unlock ptmx: %w", errno)
	}

	var ptyNum uint32
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, master.Fd(), ioctlTIOCGPTN, uintptr(unsafe.Pointer(&ptyNum))); errno != 0 { // #nosec G103 -- standard Linux TIOCGPTN ioctl
		_ = master.Close()
		return nil, nil, fmt.Errorf("query pty index: %w", errno)
	}

	slavePath := fmt.Sprintf("/dev/pts/%d", ptyNum)
	slave, err := os.OpenFile(slavePath, os.O_RDWR|syscall.O_NOCTTY|syscall.O_CLOEXEC, 0) // #nosec G304 -- kernel-assigned /dev/pts/<N>
	if err != nil {
		_ = master.Close()
		return nil, nil, fmt.Errorf("open %s: %w", slavePath, err)
	}

	if cols > 0 && rows > 0 {
		_ = setPTYSize(master, cols, rows)
	}
	return master, slave, nil
}

func setPTYSize(master *os.File, cols, rows uint16) error {
	ws := ptyWinsize{
		Row: rows,
		Col: cols,
	}
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, master.Fd(), ioctlTIOCSWINSZ, uintptr(unsafe.Pointer(&ws))); errno != 0 { // #nosec G103 -- standard Linux TIOCSWINSZ ioctl
		return errno
	}
	return nil
}

func startPTYCommand(cmd *exec.Cmd, slave *os.File) error {
	cmd.Stdin = slave
	cmd.Stdout = slave
	cmd.Stderr = slave
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setsid:  true,
		Setctty: true,
		Ctty:    0,
	}
	return cmd.Start()
}

func terminatePTYProcessGroup(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil || cmd.Process.Pid <= 0 {
		return
	}
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
}

func killPTYProcessGroup(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil || cmd.Process.Pid <= 0 {
		return
	}
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
}
