package journal

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// The journal decides whether a push inserts a row or reports it gone, so
// it is guarded before it is opened: who can read it, whether it is
// intact, where it lives, and that only one server writes it.

// Guard holds the journal directory lock for the life of the process.
type Guard struct {
	unlock func()
}

// Release lets another server take the journal.
func (g *Guard) Release() {
	if g != nil && g.unlock != nil {
		g.unlock()
		g.unlock = nil
	}
}

// GuardOptions tunes Prepare. The zero value is what serve uses.
type GuardOptions struct {
	// LockWait is how long to wait for another server to release the
	// journal before giving up. Zero means wait until ctx is done, which
	// is what a rolling update needs: the new server waits for the old.
	LockWait time.Duration
	Log      *slog.Logger
	// OnDamaged, when set, is told that a damaged journal was moved aside,
	// so operators can be alerted.
	OnDamaged func(movedTo, detail string)
}

// ErrNetworkFS means the journal is on a network filesystem, where SQLite's
// locking cannot be trusted.
var ErrNetworkFS = errors.New("journal is on a network filesystem")

// Prepare readies path for OpenSQLite. It creates the directory (0700) and
// the file (0600) when missing, refuses a journal that group or others can
// read, refuses a network filesystem, warns when a container would lose
// the journal on redeploy, takes the directory lock, and runs an integrity
// check, moving a damaged journal aside so a fresh one starts (the feed
// then rotates the epoch and clients bootstrap).
func Prepare(ctx context.Context, path string, opt GuardOptions) (*Guard, error) {
	log := opt.Log
	if log == nil {
		log = slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	if path == ":memory:" {
		return &Guard{}, nil
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	dir := filepath.Dir(abs)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("journal directory %s: %w", dir, err)
	}

	if name, network := networkFS(dir); network {
		return nil, fmt.Errorf("%w (%s at %s): SQLite locking is unreliable there and corrupts silently; put the journal on local or block storage (a Docker volume, EBS, Persistent Disk, Azure Disk)", ErrNetworkFS, name, dir)
	}
	if inContainer() && sameDevice(dir, "/") {
		log.Warn("journal is on the container's own filesystem and is lost on every redeploy; each loss makes every client download everything again. Mount a volume at the journal's directory",
			"journal", abs, "fix", "docker run -v since-data:"+dir+" ...")
	}

	unlock, err := lockDir(ctx, dir, opt.LockWait, log)
	if err != nil {
		return nil, err
	}
	g := &Guard{unlock: unlock}

	if err := checkMode(abs); err != nil {
		g.Release()
		return nil, err
	}
	if err := ensureFile(abs); err != nil {
		g.Release()
		return nil, err
	}
	if damaged, detail, err := quickCheck(abs); err != nil {
		g.Release()
		return nil, err
	} else if damaged {
		moved := abs + ".corrupt-" + time.Now().UTC().Format("20060102T150405Z")
		for _, suffix := range []string{"", "-wal", "-shm"} {
			if _, err := os.Stat(abs + suffix); err == nil {
				if err := os.Rename(abs+suffix, moved+suffix); err != nil {
					g.Release()
					return nil, fmt.Errorf("moving damaged journal aside: %w", err)
				}
			}
		}
		log.Error("journal failed its integrity check and was moved aside; starting a fresh journal, and clients will bootstrap",
			"moved_to", moved, "detail", detail)
		if opt.OnDamaged != nil {
			opt.OnDamaged(moved, detail)
		}
		if err := ensureFile(abs); err != nil {
			g.Release()
			return nil, err
		}
	}
	return g, nil
}

// checkMode refuses a journal file that group or others can access, the
// way ssh refuses a private key: the journal holds keys and tenant ids, and
// a forged entry could turn a client's edit into "gone".
func checkMode(path string) error {
	for _, suffix := range []string{"", "-wal", "-shm"} {
		info, err := os.Stat(path + suffix)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if perm := info.Mode().Perm(); perm&0o077 != 0 && enforcesModes() {
			return fmt.Errorf("journal %s is accessible to group or others (mode %04o); run: chmod 600 %s*", path+suffix, perm, path)
		}
	}
	return nil
}

// ensureFile creates the journal file with mode 0600 before SQLite opens
// it, so it never exists with the process umask's wider mode. SQLite gives
// the -wal and -shm files the same mode as the database file.
func ensureFile(path string) error {
	f, err := os.OpenFile(path, os.O_RDONLY|os.O_CREATE, 0o600)
	if err != nil {
		return fmt.Errorf("journal %s: %w", path, err)
	}
	return f.Close()
}

// quickCheck runs SQLite's quick_check. An empty file is a new journal and
// passes.
func quickCheck(path string) (damaged bool, detail string, err error) {
	info, err := os.Stat(path)
	if err != nil {
		return false, "", err
	}
	if info.Size() == 0 {
		return false, "", nil
	}
	db, err := sql.Open("sqlite3", "file:"+path+"?_busy_timeout=5000")
	if err != nil {
		return false, "", err
	}
	defer db.Close()
	rows, err := db.Query(`PRAGMA quick_check`)
	if err != nil {
		// A file SQLite cannot read as a database at all is damaged too.
		return true, err.Error(), nil
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return true, err.Error(), nil
		}
		lines = append(lines, s)
	}
	if err := rows.Err(); err != nil {
		return true, err.Error(), nil
	}
	if len(lines) == 1 && lines[0] == "ok" {
		return false, "", nil
	}
	return true, strings.Join(lines, "; "), nil
}

// inContainer reports whether the process runs in a container, from the
// markers Docker, containerd and Kubernetes leave.
func inContainer() bool {
	if os.Getenv("KUBERNETES_SERVICE_HOST") != "" {
		return true
	}
	if _, err := os.Stat("/.dockerenv"); err == nil {
		return true
	}
	if _, err := os.Stat("/run/.containerenv"); err == nil {
		return true
	}
	b, err := os.ReadFile("/proc/1/cgroup")
	if err != nil {
		return false
	}
	s := string(b)
	return strings.Contains(s, "docker") || strings.Contains(s, "kubepods") || strings.Contains(s, "containerd")
}
