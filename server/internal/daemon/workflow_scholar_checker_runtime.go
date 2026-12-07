package daemon

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
)

type checkerRuntime struct {
	ruby, python, pythonLibrary, sandbox string
	roots                                []string
	rubyLoadPath                         []string
}

func configuredCheckerRuntime() (checkerRuntime, bool) {
	config := checkerRuntime{
		ruby: os.Getenv("MULTICA_SCHOLAR_CHECKER_RUBY"), python: os.Getenv("MULTICA_SCHOLAR_CHECKER_PYTHON"),
		pythonLibrary: os.Getenv("MULTICA_SCHOLAR_CHECKER_PYTHON_LIBRARY"),
		sandbox:       os.Getenv("MULTICA_SCHOLAR_CHECKER_SANDBOX"),
	}
	err := json.Unmarshal([]byte(os.Getenv("MULTICA_SCHOLAR_CHECKER_RUNTIME_ROOTS")), &config.roots)
	rubyLoadErr := json.Unmarshal([]byte(os.Getenv("MULTICA_SCHOLAR_CHECKER_RUBY_LOAD_PATH")), &config.rubyLoadPath)
	return config, err == nil && rubyLoadErr == nil && config.valid()
}

func (c checkerRuntime) valid() bool {
	if !filepath.IsAbs(c.ruby) || !filepath.IsAbs(c.python) || !filepath.IsAbs(c.pythonLibrary) ||
		!filepath.IsAbs(c.sandbox) || len(c.roots) == 0 || len(c.rubyLoadPath) == 0 {
		return false
	}
	for _, root := range c.roots {
		if !filepath.IsAbs(root) || filepath.Clean(root) != root || root == "/" {
			return false
		}
	}
	for _, path := range append([]string{c.ruby, c.python, c.pythonLibrary}, c.rubyLoadPath...) {
		resolved, err := filepath.EvalSymlinks(path)
		if err != nil || !withinCheckerRoots(resolved, c.roots) {
			return false
		}
	}
	return runtime.GOOS == "darwin" && c.sandbox == "/usr/bin/sandbox-exec" ||
		runtime.GOOS == "linux" && filepath.Base(c.sandbox) == "bwrap"
}

func withinCheckerRoots(path string, roots []string) bool {
	for _, root := range roots {
		if path == root || strings.HasPrefix(path, root+string(filepath.Separator)) {
			return true
		}
	}
	return false
}

// Hash every regular dependency the executable is permitted to load, plus
// verified executable paths and the OS base used by this runtime.
func (c checkerRuntime) digest() (string, error) {
	if !c.valid() {
		return "", errors.New("checker requires a pinned sandbox and runtime")
	}
	hash := sha256.New()
	fmt.Fprintf(hash, "publication-checker-runtime-v1\x00%s\x00%s\x00", runtime.GOOS, runtime.GOARCH)
	fmt.Fprintf(hash, "%s\x00%s\x00%s\x00%s\x00", c.ruby, c.python, c.pythonLibrary, c.sandbox)
	for _, path := range c.rubyLoadPath {
		fmt.Fprintf(hash, "ruby-load-path\x00%s\x00", path)
	}
	if runtime.GOOS == "darwin" {
		osBuild, err := exec.Command("/usr/bin/sw_vers", "-buildVersion").Output()
		if err != nil {
			return "", err
		}
		fmt.Fprintf(hash, "sealed-os\x00%s\x00", strings.TrimSpace(string(osBuild)))
	}
	roots := append([]string(nil), c.roots...)
	roots = append(roots, c.sandbox)
	if runtime.GOOS == "darwin" {
		// Apple Ruby's rbconfig queries the sealed OS architecture.
		roots = append(roots, "/usr/bin/uname")
	}
	sort.Strings(roots)
	var total int64
	for index, root := range roots {
		err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			relative, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			if entry.IsDir() {
				return nil
			}
			if entry.Type()&os.ModeSymlink != 0 {
				link, err := os.Readlink(path)
				resolved, resolveErr := filepath.EvalSymlinks(path)
				if err != nil || resolveErr != nil || !withinCheckerRoots(resolved, c.roots) {
					return errors.New("checker runtime has a symlink outside its dependency roots")
				}
				fmt.Fprintf(hash, "%d\x00%s\x00link\x00%s\x00", index, relative, link)
				return nil
			}
			info, err := entry.Info()
			if err != nil {
				return err
			}
			if !info.Mode().IsRegular() || info.Size() > checkerMaxSnapshotBytes-total {
				return errors.New("checker runtime contains an invalid or oversized dependency")
			}
			total += info.Size()
			file, err := os.Open(path)
			if err != nil {
				return err
			}
			fmt.Fprintf(hash, "%d\x00%s\x00%s\x00%d\x00", index, relative, info.Mode().Perm(), info.Size())
			_, copyErr := io.CopyN(hash, file, info.Size())
			closeErr := file.Close()
			return errors.Join(copyErr, closeErr)
		})
		if err != nil {
			return "", err
		}
	}
	return fmt.Sprintf("sha256:%x", hash.Sum(nil)), nil
}

func checkerBundleDigest(tools, runtimeDigest string) string {
	raw := "publication-checker-bundle-v1\x00" + tools + "\x00" + runtimeDigest
	return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(raw)))
}

func (c checkerRuntime) command(ctx context.Context, program, tools, evidence, scratch, producerRepository string, argv ...string) (*exec.Cmd, error) {
	locks := filepath.Join(scratch, "checker-locks")
	if err := os.Mkdir(locks, 0700); err != nil {
		return nil, err
	}
	locks, err := filepath.EvalSymlinks(locks)
	if err != nil {
		return nil, err
	}
	ruby, err := filepath.EvalSymlinks(c.ruby)
	if err != nil {
		return nil, err
	}
	python, err := filepath.EvalSymlinks(c.python)
	if err != nil {
		return nil, err
	}
	var args []string
	switch runtime.GOOS {
	case "darwin":
		// Apple's dynamic loader reads sealed OS data outside the language roots.
		// The explicit interpreter load paths below govern executable dependencies.
		profile := "(version 1)(allow default)(deny network*)(deny file-write*)(deny process-exec)"
		profile += "(allow file-write* (subpath " + strconv.Quote(locks) + "))"
		profile += "(deny file-read-data (subpath " + strconv.Quote(producerRepository) + "))"
		profile += "(allow process-exec (literal " + strconv.Quote(ruby) + ") (literal " + strconv.Quote(python) + ") (literal \"/usr/bin/uname\"))"
		args = []string{"-p", profile, program}
	case "linux":
		args = []string{"--unshare-all", "--die-with-parent", "--new-session", "--dev", "/dev", "--proc", "/proc"}
		for _, path := range append(append([]string{}, c.roots...), tools, evidence) {
			args = append(args, "--ro-bind", path, path)
		}
		args = append(args, "--bind", locks, locks, "--chdir", evidence, "--", program)
	default:
		return nil, errors.New("no supported checker sandbox")
	}
	cmd := exec.CommandContext(ctx, c.sandbox, append(args, argv...)...)
	cmd.Dir = evidence
	cmd.Env = []string{
		"PATH=/usr/bin", "SDKROOT=/", "LANG=en_US.UTF-8", "LC_ALL=en_US.UTF-8", "MULTICA_LOCK_ROOT=" + locks,
		"PUB_CHECKER_PYTHON=" + python, "PUB_CHECKER_PYTHON_LIBRARY=" + c.pythonLibrary,
	}
	return cmd, nil
}
