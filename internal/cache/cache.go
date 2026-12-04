// Package cache stores the Cache entry of each Server on disk: the Backend's
// initialize result and every list it advertises, so the proxy can answer
// them while no Backend runs (Disk cache design, issue #7, amended by #12).
//
// One JSON file per Cache entry in a 0700 directory, files 0600, written
// atomically. The file name is a salted HMAC of the Server's exact launch, so
// a changed argument or environment value starts a new entry, and no
// environment value is ever written anywhere.
package cache

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/JoeKarow/lazy-mcp-proxy/internal/config"
)

// FormatVersion is part of every key and of every file: bumping it makes all
// existing entries count as missing.
const FormatVersion = 1

const (
	saltFile  = "salt"
	entryExt  = ".json"
	saltBytes = 32
)

// List is one cached list: the result of its first page, when it was last
// refreshed, or a marker that the Server paginates it so it is always
// forwarded.
type List struct {
	Result      json.RawMessage `json:"result,omitempty"`
	At          time.Time       `json:"at"`
	Uncacheable bool            `json:"uncacheable,omitempty"`
}

// Entry is what the proxy remembers about one exact launch of a Server.
type Entry struct {
	Format        int             `json:"format"`
	Initialize    json.RawMessage `json:"initialize"`
	InitializedAt time.Time       `json:"initializedAt"`
	// Lists is keyed by JSON-RPC method: tools/list, prompts/list,
	// resources/list, resources/templates/list.
	Lists map[string]List `json:"lists,omitempty"`
}

// Clone returns a copy that can be changed without touching e.
func (e *Entry) Clone() *Entry {
	c := *e
	c.Lists = make(map[string]List, len(e.Lists))
	for k, v := range e.Lists {
		c.Lists[k] = v
	}
	return &c
}

// Store is the cache directory.
type Store struct {
	dir  string
	salt []byte
	log  *slog.Logger
}

// Open creates dir (0700) if need be and loads the per-install salt, creating
// it on first use.
func Open(dir string, log *slog.Logger) (*Store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	// MkdirAll leaves an existing directory's mode alone; it is ours, so
	// tighten it.
	if err := os.Chmod(dir, 0o700); err != nil {
		return nil, err
	}
	salt, err := loadOrCreateSalt(dir)
	if err != nil {
		return nil, err
	}
	return &Store{dir: dir, salt: salt, log: log}, nil
}

// loadOrCreateSalt reads the salt, or creates it exclusively (a hard link
// fails if the file exists) so concurrent first opens all end up with the
// winner's value. A salt of the wrong length is corrupt and is replaced.
func loadOrCreateSalt(dir string) ([]byte, error) {
	path := filepath.Join(dir, saltFile)
	if salt, err := os.ReadFile(path); err == nil && len(salt) == saltBytes {
		return salt, nil
	}
	f, err := os.CreateTemp(dir, ".tmp-salt-*") // 0600
	if err != nil {
		return nil, err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	_, werr := f.WriteString((rand.Text() + rand.Text())[:saltBytes])
	if cerr := f.Close(); werr == nil {
		werr = cerr
	}
	if werr != nil {
		return nil, werr
	}
	if err := os.Link(tmp, path); err != nil {
		if !os.IsExist(err) {
			return nil, err
		}
		if salt, err := os.ReadFile(path); err == nil && len(salt) == saltBytes {
			return salt, nil // a concurrent Open won
		}
		if err := os.Rename(tmp, path); err != nil { // corrupt salt: replace
			return nil, err
		}
	}
	return os.ReadFile(path)
}

// Key names the Cache entry of a Server launched with protocolVersion offered
// to the Backend: its name, command, arguments, configured environment (names
// and values, sorted), the protocol version and the format version, under an
// HMAC with the per-install salt. Only the digest is ever stored.
func (s *Store) Key(srv *config.Server, protocolVersion string) string {
	env := srv.Env.Reveal()
	names := make([]string, 0, len(env))
	for k := range env {
		names = append(names, k)
	}
	sort.Strings(names)
	pairs := make([][2]string, len(names))
	for i, k := range names {
		pairs[i] = [2]string{k, env[k]}
	}
	// JSON gives every field an unambiguous boundary.
	canon, _ := json.Marshal(struct {
		Format   int
		Name     string
		Command  string
		Args     []string
		Env      [][2]string
		Protocol string
	}{FormatVersion, srv.Name, srv.Command, srv.Args.Reveal(), pairs, protocolVersion})
	mac := hmac.New(sha256.New, s.salt)
	mac.Write(canon)
	return hex.EncodeToString(mac.Sum(nil))
}

// Load reads the entry for key, or returns nil when there is none. An
// unreadable, corrupt or old-format file counts as missing, with a warning
// that names the Server and nothing else.
func (s *Store) Load(key, server string) *Entry {
	data, err := os.ReadFile(filepath.Join(s.dir, key+entryExt))
	if os.IsNotExist(err) {
		return nil
	}
	var e Entry
	if err == nil {
		err = json.Unmarshal(data, &e)
	}
	if err != nil || e.Format != FormatVersion || len(e.Initialize) == 0 {
		s.log.Warn("cache entry unusable, treating as missing", "server", server)
		return nil
	}
	return &e
}

// Save writes the entry for key: a temp file in the same directory, fsync,
// rename.
func (s *Store) Save(key string, e *Entry) error {
	out := *e
	out.Format = FormatVersion
	data, err := json.Marshal(&out)
	if err != nil {
		return err
	}
	return writeAtomic(s.dir, key+entryExt, data)
}

// Prune deletes every entry file whose key is not in keep. The salt stays.
func (s *Store) Prune(keep map[string]bool) {
	files, err := os.ReadDir(s.dir)
	if err != nil {
		return
	}
	for _, f := range files {
		key, ok := strings.CutSuffix(f.Name(), entryExt)
		if !ok || keep[key] {
			continue
		}
		if err := os.Remove(filepath.Join(s.dir, f.Name())); err == nil {
			s.log.Info("removed a cache entry that matches no configured server")
		}
	}
}

func writeAtomic(dir, name string, data []byte) (err error) {
	f, err := os.CreateTemp(dir, ".tmp-*") // 0600
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = f.Close()
			_ = os.Remove(f.Name())
		}
	}()
	if _, err = f.Write(data); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), filepath.Join(dir, name))
}
