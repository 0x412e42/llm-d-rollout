// Package rollout decides how a canary model-server version is stepped,
// analyzed, promoted, and rolled back. It knows neither Kubernetes nor Argo.
package rollout

import (
	"context"
	"time"

	"llm-d-rollout/internal/rollout/judge"
)

type TrafficRouter interface {
	// SetShare gives the canary class a fixed share, from 0 to 1. The stable
	// class gets the rest; the old and pending classes get none.
	SetShare(ctx context.Context, share float64) error
	// SplitByPods lets the canary and stable classes share traffic by their
	// Ready pods; the old and pending classes get none.
	SplitByPods(ctx context.Context) error
	// VerifyShare reports whether every router replica gives version that share.
	VerifyShare(ctx context.Context, version string, share float64) (bool, error)
}

type Metrics interface {
	// Check reads the signals, the requests, and the hit rate once. The error names
	// those that fail or have no data.
	Check(ctx context.Context, subject Subject, signals []judge.Signal, window time.Duration) error
	Compare(ctx context.Context, stable, canary Subject, signals []judge.Signal, window time.Duration) (judge.Comparison, error)
	// Warm returns the cache hit rate over consecutive windows, oldest first.
	Warm(ctx context.Context, subject Subject, window time.Duration, windows int) ([]judge.CacheSample, error)
}

type Workload interface {
	Snapshot(ctx context.Context) (Snapshot, error)
	// Scale ignores a Deployment that does not exist.
	Scale(ctx context.Context, deployment string, replicas int) error
	// Label ignores a pod that does not exist.
	Label(ctx context.Context, pod string, class Class) error
	// Delete ignores a Deployment that does not exist.
	Delete(ctx context.Context, deployment string) error
	// Protect ignores a Deployment that does not exist.
	Protect(ctx context.Context, deployment string, protection Protection) error
}

type Subject struct {
	Version string
	Pods    []string
}

type Class string

const (
	ClassStable  Class = "stable"
	ClassCanary  Class = "canary"
	ClassOld     Class = "old"
	ClassPending Class = "pending"
	ClassNone    Class = ""
)

type Snapshot struct {
	Deployments map[string]Deployment
	Orphans     []Pod
	Router      []Pod
}

type Deployment struct {
	Name         string
	Version      string
	SourceCommit string
	ImageTag     string
	Replicas     int
	Pods         []Pod
	Problem      string
}

type Pod struct {
	Instance
	Class Class
	Ready bool
}

type Instance struct {
	Name     string
	UID      string
	Restarts int32
}

// Protection is what the cluster should refuse to do to a Deployment.
type Protection struct {
	Deletion       bool
	TemplateChange bool
}

func (d Deployment) exists() bool {
	return d.Name != ""
}

func (d Deployment) ready(class Class) int {
	count := 0
	for _, pod := range d.Pods {
		if pod.Ready && pod.Class == class {
			count++
		}
	}
	return count
}

func (d Deployment) runs(class Class, count int) bool {
	return len(d.Pods) == count && d.ready(class) == count
}

func (d Deployment) revision() Revision {
	return Revision{Deployment: d.Name, Version: d.Version, SourceCommit: d.SourceCommit, ImageTag: d.ImageTag}
}

func (d Deployment) instances() []Instance {
	var instances []Instance
	for _, pod := range d.Pods {
		instances = append(instances, pod.Instance)
	}
	return instances
}

func (d Deployment) subject() Subject {
	subject := Subject{Version: d.Version}
	for _, pod := range d.Pods {
		subject.Pods = append(subject.Pods, pod.Name)
	}
	return subject
}
