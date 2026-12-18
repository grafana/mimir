// SPDX-License-Identifier: AGPL-3.0-only
//go:build linux || darwin

package mimirengine

import "golang.org/x/sys/unix"

func migrationSpace(dir string) (available, capacity uint64, err error) {
	var fs unix.Statfs_t
	if err := unix.Statfs(dir, &fs); err != nil {
		return 0, 0, err
	}
	return uint64(fs.Bavail) * uint64(fs.Bsize), uint64(fs.Blocks) * uint64(fs.Bsize), nil
}
