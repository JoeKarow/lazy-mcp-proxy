//go:build !linux

package backend

import "syscall"

// setPdeathsig is a no-op off Linux: on macOS a proxy that is SIGKILLed
// relies on the Backend seeing stdin EOF (ADR 0004).
func setPdeathsig(*syscall.SysProcAttr) {}
