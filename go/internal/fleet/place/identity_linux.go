package place

import "golang.org/x/sys/unix"

var lastingSystems = map[int64]string{
	0xEF53:     "ext4",
	0x58465342: "xfs",
	0x9123683E: "btrfs",
	0x2FC12FC1: "zfs",
}

func statIdentity(path string) (identity, error) {
	var system unix.Statfs_t
	if err := unix.Statfs(path, &system); err != nil {
		return identity{}, err
	}
	var stat unix.Statx_t
	if err := unix.Statx(unix.AT_FDCWD, path, unix.AT_SYMLINK_NOFOLLOW, unix.STATX_INO|unix.STATX_BTIME, &stat); err != nil {
		return identity{}, err
	}
	found := identity{lasting: lastingSystems[int64(system.Type)], inode: stat.Ino}
	if stat.Mask&unix.STATX_BTIME != 0 {
		found.birthNs = stat.Btime.Sec*1_000_000_000 + int64(stat.Btime.Nsec)
	}
	if found.birthNs == 0 {
		found.lasting = ""
	}
	return found, nil
}
