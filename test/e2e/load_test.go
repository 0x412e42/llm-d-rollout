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
	sessions        = 24
	sharedDocuments = 40
	thinkTime       = 800 * time.Millisecond
)

type message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// load sends chats that share long documents, so a version with a cold KV cache
// answers slower until it has seen them.
type load struct {
	url    string
	turns  int
	paused atomic.Bool

	mutex     sync.Mutex
	revisions map[string]int
	errors    map[string]int
}

func startLoad(t *testing.T, url string, turns int) *load {
	l := &load{url: url, turns: turns, revisions: map[string]int{}, errors: map[string]int{}}
	ctx, stop := context.WithCancel(context.Background())
	var running sync.WaitGroup
	for range sessions {
		running.Go(func() {
			for ctx.Err() == nil {
				if l.paused.Load() {
					time.Sleep(thinkTime)
					continue
				}
				l.chat(ctx)
			}
		})
	}
	t.Cleanup(func() {
		stop()
		running.Wait()
	})
	return l
}

func (l *load) chat(ctx context.Context) {
	id := fmt.Sprintf("%016x", rand.Uint64())
	// At four bytes per token, as the router estimates, it tracks as many
	// documents per pod as the simulator caches.
	document := strings.Repeat(fmt.Sprintf("doc%d is on ", rand.IntN(sharedDocuments)), 400)
	messages := []message{{"system", document}}
	for turn := range l.turns {
		messages = append(messages, message{"user", fmt.Sprintf("session %s question %d", id, turn)})
		revision, err := l.ask(ctx, id, messages)
		if ctx.Err() != nil {
			return
		}
		l.record(revision, err)
		messages = append(messages, message{"assistant", "noted"})
		select {
		case <-ctx.Done():
			return
		case <-time.After(thinkTime/2 + rand.N(thinkTime)):
		}
	}
}

func (l *load) ask(ctx context.Context, session string, messages []message) (revision string, err error) {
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
