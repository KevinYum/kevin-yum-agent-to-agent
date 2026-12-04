package node

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

func ProcessIdentity(pid int) (int, string, error) {
	info, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		return 0, "", err
	}
	if info == nil || int(info.Proc.P_pid) != pid {
		return 0, "", os.ErrNotExist
	}
	return int(info.Eproc.Pgid), fmt.Sprintf("%d.%06d", info.Proc.P_starttime.Sec, info.Proc.P_starttime.Usec), nil
}
