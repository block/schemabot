package github

import "sync"

// maxIndexedConfigBytes bounds the memory a configBlobIndex holds: the key
// and value strings of its entries and an allowance for each entry's
// bookkeeping. An index that would grow past it starts over empty.
const maxIndexedConfigBytes = 16 << 20

// configBlobIndex records which blob a schemabot.yaml path held at a commit.
// A commit never changes, so the blob a path held there is the same for every
// later read of that path at that commit, and the content is then served from
// the installation's blob cache. One delivery discovers configs through
// several lookups that read the same files at the same commit; the index makes
// every read after the first free. A nil index holds nothing.
type configBlobIndex struct {
	mu    sync.Mutex
	shas  map[configBlobKey]string
	bytes int
}

type configBlobKey struct {
	repo, commit, path string
}

func newConfigBlobIndex() *configBlobIndex {
	return &configBlobIndex{shas: make(map[configBlobKey]string)}
}

// get returns the blob SHA recorded for path at commit. Only a full commit
// SHA is looked up: a branch name or short SHA can resolve to another commit
// later.
func (x *configBlobIndex) get(repo, commit, path string) (string, bool) {
	if x == nil || !fullObjectSHA.MatchString(commit) {
		return "", false
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	sha, ok := x.shas[configBlobKey{repo, commit, path}]
	return sha, ok
}

func (x *configBlobIndex) put(repo, commit, path, blobSHA string) {
	if x == nil || !fullObjectSHA.MatchString(commit) || !fullObjectSHA.MatchString(blobSHA) {
		return
	}
	size := len(repo) + len(commit) + len(path) + len(blobSHA) + blobEntryOverheadBytes
	if size > maxIndexedConfigBytes {
		return
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	key := configBlobKey{repo, commit, path}
	if _, ok := x.shas[key]; ok {
		return
	}
	if x.bytes+size > maxIndexedConfigBytes {
		x.shas = make(map[configBlobKey]string)
		x.bytes = 0
	}
	x.shas[key] = blobSHA
	x.bytes += size
}
