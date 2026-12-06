// Package prune removes files from a mirrored repository directory that the
// latest sync no longer references, plus leftover temporary files.
package prune

import (
	"log"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"repomirror/downloader"
)

// Stats summarises what a prune run removed (or would remove).
type Stats struct {
	Files int
	Bytes int64
	Dirs  int
}

// Options controls one prune run.
type Options struct {
	// Keep lists absolute file paths that must not be removed.
	Keep map[string]bool
	// Skip lists directories that are never entered, such as other repos
	// nested inside this one.
	Skip []string
	// TempOnly removes only repomirror temporary files (.repomirror.part,
	// .repomirror.tmp, .repomirror.new) and leaves everything else.
	TempOnly bool
	DryRun   bool
	// Label prefixes log lines.
	Label string
}

const (
	maxListed   = 20
	walkWorkers = 16
)

type candidate struct {
	rel  string
	abs  string
	size int64
}

type dirState struct {
	entries int
	gone    int
}

type walker struct {
	o     Options
	base  string
	root  *os.Root
	skip  map[string]bool
	mu    sync.Mutex
	dirs  map[string]*dirState
	cands []candidate
	err   error
	st    Stats
}

// Run walks root and removes files that are not in o.Keep. Symlinks are left
// alone. Directories left empty are removed, except root itself. All
// removals go through an os.Root so nothing outside root can be touched.
func Run(root string, o Options) (Stats, error) {
	w := &walker{o: o, base: filepath.Clean(root), skip: map[string]bool{}, dirs: map[string]*dirState{}}
	for _, s := range o.Skip {
		w.skip[filepath.Clean(s)] = true
	}
	r, err := os.OpenRoot(w.base)
	if err != nil {
		if os.IsNotExist(err) {
			return w.st, nil
		}
		return w.st, err
	}
	defer func() { _ = r.Close() }()
	w.root = r

	if err := w.walk(); err != nil {
		return w.st, err
	}
	sort.Slice(w.cands, func(i, j int) bool { return walkOrderLess(w.cands[i].rel, w.cands[j].rel) })
	if o.DryRun {
		w.listDryRun()
		return w.st, nil
	}
	w.removeFiles()
	if !o.TempOnly {
		w.removeEmptyDirs()
	}
	return w.st, nil
}

func (w *walker) abs(rel string) string {
	if rel == "." {
		return w.base
	}
	return filepath.Join(w.base, filepath.FromSlash(rel))
}

func (w *walker) walk() error {
	queue := []string{"."}
	pending := 1
	var mu sync.Mutex
	cond := sync.NewCond(&mu)
	var wg sync.WaitGroup
	for range walkWorkers {
		wg.Go(func() {
			for {
				mu.Lock()
				for len(queue) == 0 && pending > 0 {
					cond.Wait()
				}
				if len(queue) == 0 {
					mu.Unlock()
					return
				}
				rel := queue[len(queue)-1]
				queue = queue[:len(queue)-1]
				mu.Unlock()

				subs := w.readDir(rel)

				mu.Lock()
				queue = append(queue, subs...)
				pending += len(subs) - 1
				cond.Broadcast()
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return w.err
}

func (w *walker) readDir(rel string) []string {
	w.mu.Lock()
	failed := w.err != nil
	w.mu.Unlock()
	if failed {
		return nil
	}
	entries, err := os.ReadDir(w.abs(rel))
	if err != nil {
		if !os.IsNotExist(err) {
			w.mu.Lock()
			if w.err == nil {
				w.err = err
			}
			w.mu.Unlock()
		}
		return nil
	}
	var subs []string
	var cands []candidate
	for _, d := range entries {
		childRel := path.Join(rel, d.Name())
		childAbs := w.abs(childRel)
		if d.IsDir() {
			if !w.skip[childAbs] {
				subs = append(subs, childRel)
			}
			continue
		}
		if !d.Type().IsRegular() || !w.shouldRemove(childAbs) {
			continue
		}
		info, err := d.Info()
		if err != nil {
			continue
		}
		cands = append(cands, candidate{rel: childRel, abs: childAbs, size: info.Size()})
	}
	w.mu.Lock()
	w.dirs[rel] = &dirState{entries: len(entries)}
	w.cands = append(w.cands, cands...)
	w.mu.Unlock()
	return subs
}

func (w *walker) shouldRemove(abs string) bool {
	if w.o.Keep[abs] {
		return false
	}
	return !w.o.TempOnly || downloader.IsTempFile(abs)
}

func (w *walker) listDryRun() {
	for i, c := range w.cands {
		if i < maxListed {
			log.Printf("%s would remove %s", w.o.Label, c.abs)
		}
		w.st.Files++
		w.st.Bytes += c.size
	}
}

func (w *walker) removeFiles() {
	errs := make([]error, len(w.cands))
	next := make(chan int)
	var wg sync.WaitGroup
	for range walkWorkers {
		wg.Go(func() {
			for i := range next {
				errs[i] = w.root.Remove(filepath.FromSlash(w.cands[i].rel))
			}
		})
	}
	for i := range w.cands {
		next <- i
	}
	close(next)
	wg.Wait()

	forget := make([]string, 0, len(w.cands))
	for i, c := range w.cands {
		if err := errs[i]; err != nil && !os.IsNotExist(err) {
			log.Printf("%s could not remove %s: %v", w.o.Label, c.abs, err)
			continue
		}
		w.st.Files++
		w.st.Bytes += c.size
		if d := w.dirs[path.Dir(c.rel)]; d != nil {
			d.gone++
		}
		forget = append(forget, c.abs)
	}
	downloader.ForgetPaths(forget)
}

func (w *walker) removeEmptyDirs() {
	rels := make([]string, 0, len(w.dirs))
	for rel := range w.dirs {
		if rel != "." {
			rels = append(rels, rel)
		}
	}
	sort.Slice(rels, func(i, j int) bool { return len(rels[i]) > len(rels[j]) })
	for _, rel := range rels {
		d := w.dirs[rel]
		if d.gone < d.entries || isUnder(w.abs(rel), w.o.Skip) {
			continue
		}
		if err := w.root.Remove(filepath.FromSlash(rel)); err == nil {
			w.st.Dirs++
			if parent := w.dirs[path.Dir(rel)]; parent != nil {
				parent.gone++
			}
		}
	}
}

func walkOrderLess(a, b string) bool {
	for {
		ai, bi := strings.IndexByte(a, '/'), strings.IndexByte(b, '/')
		ah, bh := a, b
		if ai >= 0 {
			ah = a[:ai]
		}
		if bi >= 0 {
			bh = b[:bi]
		}
		if ah != bh {
			return ah < bh
		}
		if ai < 0 || bi < 0 {
			return ai < bi
		}
		a, b = a[ai+1:], b[bi+1:]
	}
}

func isUnder(p string, roots []string) bool {
	for _, r := range roots {
		r = filepath.Clean(r)
		if p == r || strings.HasPrefix(p, r+string(filepath.Separator)) {
			return true
		}
	}
	return false
}
