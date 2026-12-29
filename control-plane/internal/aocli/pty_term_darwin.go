//go:build darwin

package aocli

import (
	"bufio"
	"errors"
	"io"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"unsafe"
)

type termWinsize struct {
	Row    uint16
	Col    uint16
	Xpixel uint16
	Ypixel uint16
}

func isTerminalFD(fd uintptr) bool {
	var t syscall.Termios
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, fd, syscall.TIOCGETA, uintptr(unsafe.Pointer(&t))) // #nosec G103 -- standard Darwin TIOCGETA ioctl
	return errno == 0
}

func getTermSize(fd uintptr) (uint16, uint16, bool) {
	var ws termWinsize
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, fd, syscall.TIOCGWINSZ, uintptr(unsafe.Pointer(&ws))) // #nosec G103 -- standard Darwin TIOCGWINSZ ioctl
	if errno != 0 || ws.Col == 0 || ws.Row == 0 {
		return 0, 0, false
	}
	return ws.Col, ws.Row, true
}

func makeRawTerm(fd uintptr) (func(), error) {
	var oldState syscall.Termios
	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, fd, syscall.TIOCGETA, uintptr(unsafe.Pointer(&oldState))); errno != 0 { // #nosec G103 -- standard Darwin TIOCGETA ioctl
		return nil, errno
	}
	raw := oldState
	raw.Iflag &^= syscall.IGNBRK | syscall.BRKINT | syscall.PARMRK | syscall.ISTRIP | syscall.INLCR | syscall.IGNCR | syscall.ICRNL | syscall.IXON
	raw.Oflag &^= syscall.OPOST
	raw.Lflag &^= syscall.ECHO | syscall.ECHONL | syscall.ICANON | syscall.ISIG | syscall.IEXTEN
	raw.Cflag &^= syscall.CSIZE | syscall.PARENB
	raw.Cflag |= syscall.CS8
	raw.Cc[syscall.VMIN] = 1
	raw.Cc[syscall.VTIME] = 0

	if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, fd, syscall.TIOCSETA, uintptr(unsafe.Pointer(&raw))); errno != 0 { // #nosec G103 -- standard Darwin TIOCSETA ioctl
		return nil, errno
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			_, _, _ = syscall.Syscall(syscall.SYS_IOCTL, fd, syscall.TIOCSETA, uintptr(unsafe.Pointer(&oldState))) // #nosec G103 -- restore original terminal state
		})
	}, nil
}

func notifyWindowResize(ch chan<- os.Signal) {
	signal.Notify(ch, syscall.SIGWINCH)
}

func readNoEchoLine(r io.Reader) (string, error) {
	if f, ok := r.(*os.File); ok && isTerminalFD(f.Fd()) {
		var oldState syscall.Termios
		if _, _, errno := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), syscall.TIOCGETA, uintptr(unsafe.Pointer(&oldState))); errno == 0 { // #nosec G103 -- standard Darwin TIOCGETA ioctl
			noEcho := oldState
			noEcho.Lflag &^= syscall.ECHO
			if _, _, errno2 := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), syscall.TIOCSETA, uintptr(unsafe.Pointer(&noEcho))); errno2 == 0 { // #nosec G103 -- disable echo during token prompt
				defer func() {
					_, _, _ = syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), syscall.TIOCSETA, uintptr(unsafe.Pointer(&oldState))) // #nosec G103 -- restore terminal echo
				}()
			}
		}
	}
	line, err := bufio.NewReader(r).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", err
	}
	return strings.TrimSpace(line), nil
}
