package backend

import "syscall"

// setPdeathsig makes the kernel SIGKILL the Backend if the proxy dies without
// stopping it (ADR 0004). The signal fires when the launching OS thread ends,
// so launch keeps that thread pinned until the Backend process is reaped.
func setPdeathsig(a *syscall.SysProcAttr) { a.Pdeathsig = syscall.SIGKILL }
