package github

import (
	"context"
	"fmt"
	"path"
	"strings"
	"sync/atomic"

	"golang.org/x/sync/errgroup"
)

// proposalComparisonReadsInFlight bounds the tree reads one comparison sends
// at once. The comparison reads no more levels for being parallel, so the
// bound only caps how hard one pull request leans on the installation at a
// time, well inside GitHub's limit on concurrent requests. Tests vary it to
// show the request count does not depend on it.
var proposalComparisonReadsInFlight = 4

// comparisonSide names a ref in an error, so an operator can tell which side
// of the comparison a failed read was for.
type comparisonSide string

const (
	comparisonHead       comparisonSide = "head"
	comparisonDefaultTip comparisonSide = "default branch tip"
)

// comparisonCursor walks one path down the tree of one ref, a segment per
// round. While walking, treeSHA is the tree whose level the next segment is
// looked up in. Once done, found and entry hold what resolveComparableTreeEntry
// would have answered for the path at that ref.
type comparisonCursor struct {
	ref     string
	side    comparisonSide
	treeSHA string
	done    bool
	found   bool
	entry   TreeEntry
}

// pathComparison walks one path at the head and at the default branch tip in
// lockstep.
type pathComparison struct {
	path     string
	segments []string
	depth    int
	head     comparisonCursor
	tip      comparisonCursor
	// sameSubtree reports that both refs reached the same tree on the way
	// down the path, so the path is identical below it on both sides.
	sameSubtree bool
}

func (c *pathComparison) done() bool {
	return c.sameSubtree || (c.head.done && c.tip.done)
}

// differs reports what pathDiffersFromDefaultBranch reports for a finished
// comparison.
func (c *pathComparison) differs() bool {
	if c.sameSubtree {
		return false
	}
	if c.head.found != c.tip.found {
		// Added by this pull request, or deleted by it.
		return true
	}
	if !c.head.found {
		return false
	}
	return c.head.entry.SHA != c.tip.entry.SHA || c.head.entry.Type != c.tip.entry.Type || symlinkModeChanged(c.head.entry, c.tip.entry)
}

// pathsDifferFromDefaultBranch answers pathDiffersFromDefaultBranch for every
// path at once. It walks every path at both refs a depth at a time, reading
// the levels a depth needs together with at most
// proposalComparisonReadsInFlight in flight, so a pull request's comparison
// takes as long as its deepest path rather than as long as all of its reads.
//
// It never reads a level pathDiffersFromDefaultBranch would not: each walk
// visits the same trees, and a walk stops early when the two refs reach the
// same tree, since everything below a shared tree is identical at both refs.
// Every level read lands in levelCache, so a later walk over the same trees
// costs nothing. Any read that fails fails the whole comparison.
func (ic *InstallationClient) pathsDifferFromDefaultBranch(ctx context.Context, repo, headSHA, defaultTipSHA string, paths []string, levelCache map[string][]TreeEntry) (map[string]bool, error) {
	differs := make(map[string]bool, len(paths))
	comparisons := make([]*pathComparison, 0, len(paths))
	for _, objectPath := range paths {
		if _, seen := differs[objectPath]; seen {
			continue
		}
		cleanPath := path.Clean(objectPath)
		if cleanPath == "." {
			// The repo root resolves to the ref's root tree rather than to a
			// level entry; the serial resolver handles it.
			d, err := ic.pathDiffersFromDefaultBranch(ctx, repo, headSHA, defaultTipSHA, objectPath, levelCache)
			if err != nil {
				return nil, err
			}
			differs[objectPath] = d
			continue
		}
		if path.IsAbs(cleanPath) || cleanPath == ".." || strings.HasPrefix(cleanPath, "../") {
			return nil, fmt.Errorf("resolve %s at head %s: schema path %q is not repo-relative", objectPath, headSHA, objectPath)
		}
		differs[objectPath] = false
		comparisons = append(comparisons, &pathComparison{
			path:     objectPath,
			segments: strings.Split(cleanPath, "/"),
			head:     comparisonCursor{ref: headSHA, side: comparisonHead, treeSHA: headSHA},
			tip:      comparisonCursor{ref: defaultTipSHA, side: comparisonDefaultTip, treeSHA: defaultTipSHA},
		})
	}

	// probed records that a level this comparison had to read from GitHub
	// came back. Until one has, each round's first read goes alone.
	probed := false
	for active := comparisons; len(active) > 0; {
		read, err := ic.readComparisonLevels(ctx, repo, active, !probed, levelCache)
		if err != nil {
			return nil, err
		}
		probed = probed || read
		next := active[:0]
		for _, c := range active {
			advanceComparison(c, levelCache)
			if c.done() {
				differs[c.path] = c.differs()
				continue
			}
			next = append(next, c)
		}
		active = next
	}
	return differs, nil
}

// readComparisonLevels reads every level the active comparisons look up next
// that neither cache holds, at most proposalComparisonReadsInFlight at a time,
// and stores each one in levelCache and the client's cache.
//
// With probe set, the round's first read goes alone. A comparison that cannot
// read at all, because GitHub is down or the installation's quota reserve
// refuses the read, then spends one read finding that out, as a walk that
// reads one level at a time does, rather than one per read in flight. The
// caller keeps probe set until a read has come back, so a comparison whose
// first levels all come from the cache still probes before it fans out.
//
// A read that fails stops the round from starting any more, but the reads
// already in flight finish, and every level that came back is cached before
// the error is returned. A retry then resumes from those levels rather than
// sending the same reads again.
//
// read reports whether any level was read from GitHub.
func (ic *InstallationClient) readComparisonLevels(ctx context.Context, repo string, active []*pathComparison, probe bool, levelCache map[string][]TreeEntry) (read bool, err error) {
	type levelRead struct {
		treeSHA string
		// path and cursor name the first walk that needed the level, for
		// the error a failed read returns.
		path    string
		cursor  *comparisonCursor
		entries []TreeEntry
		// done reports that the read came back.
		done bool
	}
	var reads []*levelRead
	queued := make(map[string]bool)
	for _, c := range active {
		for _, cursor := range []*comparisonCursor{&c.head, &c.tip} {
			if cursor.done || queued[cursor.treeSHA] {
				continue
			}
			if _, cached := ic.cachedTreeLevel(repo, cursor.treeSHA, levelCache); cached {
				continue
			}
			queued[cursor.treeSHA] = true
			reads = append(reads, &levelRead{treeSHA: cursor.treeSHA, path: c.path, cursor: cursor})
		}
	}
	if len(reads) == 0 {
		return false, nil
	}
	var failed atomic.Bool
	readLevel := func(read *levelRead) error {
		if failed.Load() {
			return nil
		}
		entries, _, err := ic.fetchGitTreeShallow(ctx, repo, read.treeSHA)
		if err != nil {
			failed.Store(true)
			return fmt.Errorf("resolve %s at %s %s: %w", read.path, read.cursor.side, read.cursor.ref, err)
		}
		read.entries = entries
		read.done = true
		return nil
	}

	together := reads
	if probe {
		if err := readLevel(reads[0]); err != nil {
			return false, err
		}
		together = reads[1:]
	}
	// The group shares no cancelling context: a failed read must not cut
	// short the reads already in flight, whose levels are cached below.
	var group errgroup.Group
	group.SetLimit(proposalComparisonReadsInFlight)
	for _, levelRead := range together {
		group.Go(func() error { return readLevel(levelRead) })
	}
	err = group.Wait()
	for _, levelRead := range reads {
		if levelRead.done {
			ic.storeTreeLevel(repo, levelRead.treeSHA, levelRead.entries, levelCache)
			read = true
		}
	}
	return read, err
}

// advanceComparison moves both of a comparison's cursors down one segment,
// using levels readComparisonLevels has already cached.
func advanceComparison(c *pathComparison, levelCache map[string][]TreeEntry) {
	last := c.depth == len(c.segments)-1
	segment := c.segments[c.depth]
	for _, cursor := range []*comparisonCursor{&c.head, &c.tip} {
		if cursor.done {
			continue
		}
		matched, ok := findLevelEntry(levelCache[cursor.treeSHA], segment)
		switch {
		case !ok:
			cursor.done = true
		case last:
			cursor.done, cursor.found, cursor.entry = true, true, matched
		case matched.Type != "tree":
			// A path that runs through a file or symlink is absent, as
			// resolveComparableTreeEntry reports it.
			cursor.done = true
		default:
			cursor.treeSHA = matched.SHA
		}
	}
	c.depth++
	if !c.head.done && !c.tip.done && c.head.treeSHA == c.tip.treeSHA {
		c.sameSubtree = true
	}
}

func findLevelEntry(entries []TreeEntry, segment string) (TreeEntry, bool) {
	for _, entry := range entries {
		if entry.Path == segment {
			return entry, true
		}
	}
	return TreeEntry{}, false
}

// cachedTreeLevel returns treeSHA's level from levelCache, then from the
// client's cache of immutable levels, copying a client-cache hit into
// levelCache.
func (ic *InstallationClient) cachedTreeLevel(repo, treeSHA string, levelCache map[string][]TreeEntry) ([]TreeEntry, bool) {
	if entries, ok := levelCache[treeSHA]; ok {
		return entries, true
	}
	entries, ok := ic.treeLevels.get(repo, treeSHA)
	if ok && levelCache != nil {
		levelCache[treeSHA] = entries
	}
	return entries, ok
}

// storeTreeLevel records a level just read in the client's cache and in
// levelCache.
func (ic *InstallationClient) storeTreeLevel(repo, treeSHA string, entries []TreeEntry, levelCache map[string][]TreeEntry) {
	ic.treeLevels.put(repo, treeSHA, entries)
	if levelCache != nil {
		levelCache[treeSHA] = entries
	}
}
