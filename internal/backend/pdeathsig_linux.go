package backend

import "syscall"

// setPdeathsig makes the kernel SIGKILL the Backend if the proxy dies without
// stopping it (ADR 0004). The signal fires when the launching OS thread ends,
// which for the Go runtime is normally process exit.
func setPdeathsig(a *syscall.SysProcAttr) { a.Pdeathsig = syscall.SIGKILL }
