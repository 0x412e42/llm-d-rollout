//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	sessions  = 24
	tenants   = 40
	thinkTime = 800 * time.Millisecond

	loadSeed = 1
	// newDocumentPercent of the requests miss the cache on either version.
	newDocumentPercent = 5
	firstNewDocument   = 100_000
)

type message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// load sends chats of tenants that each have their own long documents, so a
// version with a cold KV cache answers slower until it has seen those of its tenants.
type load struct {
	url          string
	tenantHeader string
	tenantPrefix string
	turns        int
	// active is how many of the sessions send requests.
	active atomic.Int32
	// documents is how many documents each tenant uses.
	documents atomic.Int32
	// newDocuments counts the documents that were sent only once.
	newDocuments atomic.Int32

	mutex     sync.Mutex
	revisions map[string]int
	errors    map[string]int
}

func startLoad(t *testing.T, url, tenantHeader string, w workload) *load {
	l := &load{url: url, tenantHeader: tenantHeader, tenantPrefix: w.tenantPrefix, turns: w.turns,
		revisions: map[string]int{}, errors: map[string]int{}}
	l.active.Store(sessions)
	l.documents.Store(1)
	ctx, stop := context.WithCancel(context.Background())
	var running sync.WaitGroup
	for session := range int32(sessions) {
		running.Go(func() {
			random := rand.New(rand.NewPCG(loadSeed, uint64(session)))
			for ctx.Err() == nil {
				if session >= l.active.Load() {
					time.Sleep(thinkTime)
					continue
				}
				l.chat(ctx, random)
			}
		})
	}
	t.Cleanup(func() {
		stop()
		running.Wait()
	})
	return l
}

func (l *load) chat(ctx context.Context, random *rand.Rand) {
	id := fmt.Sprintf("%016x", random.Uint64())
	number := random.IntN(tenants)
	tenant := fmt.Sprintf("%s%d", l.tenantPrefix, number)
	// At four bytes per token, as the router estimates, it tracks as many
	// documents per pod as the simulator caches.
	documentID := number + tenants*random.IntN(int(l.documents.Load()))
	messages := []message{document(documentID)}
	for turn := range l.turns {
		messages = append(messages, message{"user", fmt.Sprintf("session %s question %d", id, turn)})
		request := messages
		if random.IntN(100) < newDocumentPercent {
			request = []message{document(firstNewDocument + int(l.newDocuments.Add(1))), messages[len(messages)-1]}
		}
		revision, err := l.ask(ctx, id, tenant, request)
		if ctx.Err() != nil {
			return
		}
		l.record(revision, err)
		messages = append(messages, message{"assistant", "noted"})
		select {
		case <-ctx.Done():
			return
		case <-time.After(thinkTime/2 + time.Duration(random.Int64N(int64(thinkTime)))):
		}
	}
}

func document(id int) message {
	return message{"system", strings.Repeat(fmt.Sprintf("doc%d is on ", id), 400)}
}

func (l *load) ask(ctx context.Context, session, tenant string, messages []message) (revision string, err error) {
	body, err := json.Marshal(map[string]any{"model": "sim", "messages": messages, "max_tokens": 20, "stream": true})
	if err != nil {
		return "", err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, l.url, bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Session-Id", session)
	request.Header.Set(l.tenantHeader, tenant)
	response, err := apiServer.Do(request)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	if _, err := io.Copy(io.Discard, response.Body); err != nil {
		return "", err
	}
	if response.StatusCode != http.StatusOK {
		return "", fmt.Errorf("status %d", response.StatusCode)
	}
	return response.Header.Get("x-llm-d-disagg-revision"), nil
}

func (l *load) record(revision string, err error) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if err != nil {
		l.errors[err.Error()]++
		return
	}
	l.revisions[revision]++
}

func (l *load) served(revision string) int {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return l.revisions[revision]
}

func (l *load) failures() map[string]int {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return maps.Clone(l.errors)
}
