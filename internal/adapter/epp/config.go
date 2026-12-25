// Package epp drives the traffic split of the disaggregatedset-rollout-screener
// through the Endpoint Picker's ConfigMap.
package epp

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"go.yaml.in/yaml/v3"
)

const (
	screenerType         = "disaggregatedset-rollout-screener"
	defaultRevisionLabel = "disaggregatedset.x-k8s.io/revision"
)

type Classes struct {
	LabelKey string
	Canary   string
	Stable   string
	Old      string
	Pending  string
}

// Screener is the part of the screener's parameters a rollout depends on.
type Screener struct {
	Name          string
	Scope         string
	RevisionLabel string

	split  trafficSplit
	gating *yaml.Node
}

type trafficSplit struct {
	LabelKey string             `yaml:"labelKey"`
	Percent  map[string]float64 `yaml:"percent"`
}

type parameters struct {
	Scope struct {
		LabelSelector string `yaml:"labelSelector"`
	} `yaml:"scope"`
	RevisionGating struct {
		Mode             string       `yaml:"mode"`
		RevisionLabelKey string       `yaml:"revisionLabelKey"`
		RequiredRoles    []string     `yaml:"requiredRoles"`
		TrafficSplit     trafficSplit `yaml:"trafficSplit"`
	} `yaml:"revisionGating"`
}

type document struct {
	root     yaml.Node
	screener Screener
}

func parse(content, screenerName string) (*document, error) {
	doc := &document{}
	if err := yaml.Unmarshal([]byte(content), &doc.root); err != nil {
		return nil, fmt.Errorf("parse EPP config: %w", err)
	}
	if len(doc.root.Content) == 0 {
		return nil, errors.New("EPP config is empty")
	}
	plugin, err := findScreener(doc.root.Content[0], screenerName)
	if err != nil {
		return nil, err
	}
	paramsNode := child(plugin, "parameters")
	if paramsNode == nil {
		return nil, fmt.Errorf("%s has no parameters", screenerType)
	}
	var params parameters
	if err := paramsNode.Decode(&params); err != nil {
		return nil, fmt.Errorf("decode %s parameters: %w", screenerType, err)
	}
	gating := params.RevisionGating
	if gating.Mode != "sum" && gating.Mode != "max-role" {
		return nil, fmt.Errorf("revisionGating.mode %q does not support trafficSplit", gating.Mode)
	}
	if len(gating.RequiredRoles) != 1 {
		return nil, fmt.Errorf("only single-role pools are supported, requiredRoles is %v", gating.RequiredRoles)
	}
	if gating.RevisionLabelKey == "" {
		gating.RevisionLabelKey = defaultRevisionLabel
	}
	name := screenerType
	if node := child(plugin, "name"); node != nil && node.Value != "" {
		name = node.Value
	}
	doc.screener = Screener{
		Name:          name,
		Scope:         params.Scope.LabelSelector,
		RevisionLabel: gating.RevisionLabelKey,
		split:         gating.TrafficSplit,
		gating:        child(paramsNode, "revisionGating"),
	}
	return doc, nil
}

func findScreener(root *yaml.Node, name string) (*yaml.Node, error) {
	plugins := child(root, "plugins")
	if plugins == nil {
		return nil, errors.New("EPP config has no plugins")
	}
	var found []*yaml.Node
	for _, plugin := range plugins.Content {
		pluginType, pluginName := child(plugin, "type"), child(plugin, "name")
		if pluginType == nil || pluginType.Value != screenerType {
			continue
		}
		if name == "" || name == screenerType && pluginName == nil || pluginName != nil && pluginName.Value == name {
			found = append(found, plugin)
		}
	}
	if len(found) != 1 {
		return nil, fmt.Errorf("found %d %s plugins named %q, need exactly one", len(found), screenerType, name)
	}
	return found[0], nil
}

// setSplit edits only the classes a rollout owns and reports whether anything
// changed. Stable stays unlisted: a listed stable class would not take over
// the share of a canary that has no Ready pod.
func (d *document) setSplit(classes Classes, canaryPercent int) bool {
	want := map[string]int{classes.Canary: canaryPercent, classes.Old: 0, classes.Pending: 0}
	split := d.screener.split
	if split.LabelKey == classes.LabelKey && matches(split.Percent, want, classes.Stable) {
		return false
	}
	node := ensureMap(d.screener.gating, "trafficSplit")
	setScalar(node, "labelKey", "!!str", classes.LabelKey)
	percent := ensureMap(node, "percent")
	remove(percent, classes.Stable)
	for _, class := range []string{classes.Canary, classes.Old, classes.Pending} {
		setScalar(percent, class, "!!int", strconv.Itoa(want[class]))
	}
	return true
}

func matches(percent map[string]float64, want map[string]int, stable string) bool {
	if _, listed := percent[stable]; listed {
		return false
	}
	for class, value := range want {
		if current, listed := percent[class]; !listed || current != float64(value) {
			return false
		}
	}
	return true
}

func (d *document) render() (string, error) {
	var out bytes.Buffer
	encoder := yaml.NewEncoder(&out)
	encoder.SetIndent(2)
	if err := encoder.Encode(&d.root); err != nil {
		return "", fmt.Errorf("render EPP config: %w", err)
	}
	return out.String(), nil
}

func child(node *yaml.Node, key string) *yaml.Node {
	if i := indexOf(node, key); i >= 0 {
		return node.Content[i+1]
	}
	return nil
}

func indexOf(node *yaml.Node, key string) int {
	if node == nil || node.Kind != yaml.MappingNode {
		return -1
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		if node.Content[i].Value == key {
			return i
		}
	}
	return -1
}

func ensureMap(parent *yaml.Node, key string) *yaml.Node {
	if existing := child(parent, key); existing != nil {
		if existing.Kind != yaml.MappingNode {
			*existing = yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		}
		return existing
	}
	created := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	parent.Content = append(parent.Content, keyNode(key), created)
	return created
}

func setScalar(parent *yaml.Node, key, tag, value string) {
	if existing := child(parent, key); existing != nil {
		existing.Kind, existing.Tag, existing.Value, existing.Style = yaml.ScalarNode, tag, value, 0
		return
	}
	parent.Content = append(parent.Content, keyNode(key), &yaml.Node{Kind: yaml.ScalarNode, Tag: tag, Value: value})
}

func remove(parent *yaml.Node, key string) {
	if i := indexOf(parent, key); i >= 0 {
		parent.Content = slices.Delete(parent.Content, i, i+2)
	}
}

func keyNode(key string) *yaml.Node {
	return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}
}
