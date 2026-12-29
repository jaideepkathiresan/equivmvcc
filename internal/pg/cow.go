package pg

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
)

// CloneDataDir copies a cleanly stopped PGDATA directory using APFS clonefile
// on macOS or reflinks on Linux, falling back to a plain copy.
func CloneDataDir(ctx context.Context, src, dst string) error {
	srcInfo, err := os.Stat(src)
	if err != nil {
		return fmt.Errorf("stat source data dir %s: %w", src, err)
	}
	if !srcInfo.IsDir() {
		return fmt.Errorf("source data dir %s is not a directory", src)
	}

	pidPath := filepath.Join(src, "postmaster.pid")
	if _, err := os.Stat(pidPath); err == nil {
		return fmt.Errorf("source data dir %s still contains postmaster.pid", src)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("stat %s: %w", pidPath, err)
	}

	if err := os.RemoveAll(dst); err != nil {
		return fmt.Errorf("remove existing destination %s: %w", dst, err)
	}

	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "darwin":
		cmd = exec.CommandContext(ctx, "cp", "-c", "-R", src, dst)
	case "linux":
		cmd = exec.CommandContext(ctx, "cp", "--reflink=auto", "-a", src, dst)
	}

	if cmd != nil {
		if err := cmd.Run(); err == nil {
			return nil
		}
		if ctx.Err() != nil {
			_ = os.RemoveAll(dst)
			return ctx.Err()
		}
		_ = os.RemoveAll(dst)
	}

	return copyDir(ctx, src, dst)
}

func copyDir(ctx context.Context, src, dst string) error {
	return filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)

		info, err := d.Info()
		if err != nil {
			return err
		}
		mode := info.Mode()
		if d.IsDir() {
			return os.MkdirAll(target, mode.Perm())
		}
		if mode&os.ModeSymlink != 0 {
			link, err := os.Readlink(path)
			if err != nil {
				return err
			}
			return os.Symlink(link, target)
		}
		if !mode.IsRegular() {
			return fmt.Errorf("unsupported non-regular file in PGDATA: %s (%s)", path, mode)
		}
		return copyFile(path, target, mode.Perm())
	})
}

func copyFile(src, dst string, perm fs.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()

	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}
