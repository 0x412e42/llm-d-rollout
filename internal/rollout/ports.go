// Package rollout decides how a canary model-server version is stepped,
// analyzed, promoted, and rolled back. It knows neither Kubernetes nor Argo.
package rollout

import (
	"context"
	"time"
)

type TrafficRouter interface {
	// SetShare gives the canary class percent of traffic. The stable class
	// gets the rest; the old and pending classes get none.
	SetShare(ctx context.Context, percent int) error
	// VerifyShare reports whether the router has loaded the last written
	// split and gives version exactly percent of traffic.
	VerifyShare(ctx context.Context, version string, percent int) (bool, error)
}

type Metrics interface {
	Compare(ctx context.Context, stable, canary Subject, window time.Duration) (Comparison, error)
	// Warm returns the cache hit rate over consecutive windows, oldest first.
	Warm(ctx context.Context, subject Subject, window time.Duration, windows int) ([]CacheSample, error)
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

type Comparison struct {
	Stable Stats
	Canary Stats
	// ObservedShare is the canary's fraction of the requests the router placed.
	ObservedShare float64
	// OverflowRate is the fraction of canary requests sent to another version
	// because the canary was full.
	OverflowRate float64
}

// Stats holds nil latencies when the window has no observations.
type Stats struct {
	Requests  float64
	ErrorRate float64
	ITL       *float64
	TTFT      *float64
}

type CacheSample struct {
	Requests float64
	HitRate  float64
}

type Class string

const (
	ClassStable  Class = "stable"
	ClassCanary  Class = "canary"
	ClassOld     Class = "old"
	ClassPending Class = "pending"
	ClassNone    Class = ""
)

// Snapshot covers the pods the router's screener observes.
type Snapshot struct {
	Deployments map[string]Deployment
	Orphans     []Pod
}

type Deployment struct {
	Name     string
	Version  string
	Replicas int
	Pods     []Pod
	Problem  string
}

type Pod struct {
	Name     string
	Class    Class
	Ready    bool
	Instance Instance
}

// Instance identifies one life of a pod's cache.
type Instance struct {
	PodUID   string
	Restarts int32
}

// Protection is what the cluster should refuse to do to a Deployment.
type Protection struct {
	Deletion       bool
	TemplateChange bool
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

func (d Deployment) revision() Revision {
	return Revision{Deployment: d.Name, Version: d.Version}
}

func (d Deployment) readyInstances() []Instance {
	var instances []Instance
	for _, pod := range d.Pods {
		if pod.Ready {
			instances = append(instances, pod.Instance)
		}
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
