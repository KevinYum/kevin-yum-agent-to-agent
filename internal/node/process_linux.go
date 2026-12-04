package node

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

func ProcessIdentity(pid int) (int, string, error) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0, "", err
	}
	end := strings.LastIndexByte(string(data), ')')
	if end < 0 {
		return 0, "", fmt.Errorf("invalid process stat")
	}
	fields := strings.Fields(string(data[end+1:]))
	if len(fields) < 20 {
		return 0, "", fmt.Errorf("short process stat")
	}
	pgid, err := strconv.Atoi(fields[2])
	if err != nil {
		return 0, "", err
	}
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return 0, "", err
	}
	return pgid, strings.TrimSpace(string(boot)) + ":" + fields[19], nil
}
