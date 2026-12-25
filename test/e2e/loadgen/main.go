// Command loadgen sends multi-turn chat sessions that share long documents, so
// a version with a cold KV cache answers slower until it has seen them.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"time"
)

type message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type tally struct {
	sync.Mutex
	counts map[string]int
}

func (t *tally) add(key string) {
	t.Lock()
	defer t.Unlock()
	t.counts[key]++
}

func (t *tally) report() {
	t.Lock()
	defer t.Unlock()
	line, err := json.Marshal(t.counts)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(line))
}

func main() {
	url := flag.String("url", "", "Chat completions URL.")
	model := flag.String("model", "sim", "Model name.")
	workers := flag.Int("workers", 24, "Concurrent sessions.")
	documents := flag.Int("documents", 40, "Shared documents.")
	turns := flag.Int("turns", 5, "Turns per session.")
	think := flag.Duration("think", 800*time.Millisecond, "Pause between turns.")
	flag.Parse()

	results := &tally{counts: map[string]int{}}
	for range *workers {
		go func() {
			for {
				session(*url, *model, document(rand.IntN(*documents)), *turns, *think, results)
			}
		}()
	}
	for range time.Tick(5 * time.Second) {
		results.report()
	}
}

func document(id int) string {
	return strings.Repeat(fmt.Sprintf("document%d says that ", id), 400)
}

func session(url, model, document string, turns int, think time.Duration, results *tally) {
	id := fmt.Sprintf("%016x", rand.Uint64())
	messages := []message{{"system", document}}
	for turn := range turns {
		messages = append(messages, message{"user", fmt.Sprintf("session %s question %d", id, turn)})
		answer, revision, err := ask(url, model, id, messages)
		if err != nil {
			results.add("error " + err.Error())
		} else {
			results.add("revision " + revision)
		}
		messages = append(messages, message{"assistant", answer})
		time.Sleep(think/2 + rand.N(think))
	}
}

func ask(url, model, session string, messages []message) (answer, revision string, err error) {
	body, err := json.Marshal(map[string]any{"model": model, "messages": messages, "max_tokens": 20, "stream": true})
	if err != nil {
		return "", "", err
	}
	request, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return "", "", err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Session-Id", session)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return "", "", fmt.Errorf("connection")
	}
	defer response.Body.Close()
	if _, err := io.Copy(io.Discard, response.Body); err != nil {
		return "", "", fmt.Errorf("stream")
	}
	if response.StatusCode != http.StatusOK {
		return "", "", fmt.Errorf("status %d", response.StatusCode)
	}
	return "noted", response.Header.Get("x-llm-d-disagg-revision"), nil
}
