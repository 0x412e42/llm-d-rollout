// Package workload observes and changes Deployments and their pods.
package workload

import (
	"context"
	"fmt"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"llm-d-rollout/internal/rollout"
)

const (
	defaultContainerAnnotation = "kubectl.kubernetes.io/default-container"

	protectAnnotation = "rollout.llm-d.ai/protect"
	protectDeletion   = "deletion"
	protectTemplate   = "template"

	sourceCommitAnnotation = "rollout.llm-d.ai/source-commit"
	imageTagAnnotation     = "rollout.llm-d.ai/image-tag"
)

type Deployments struct {
	Client          client.Client
	Namespace       string
	Scope           labels.Selector
	VersionLabel    string
	ClassLabel      string
	ClassValues     map[rollout.Class]string
	RouterConfigMap string
}

func (d Deployments) Snapshot(ctx context.Context) (rollout.Snapshot, error) {
	var deployments appsv1.DeploymentList
	if err := d.Client.List(ctx, &deployments, client.InNamespace(d.Namespace)); err != nil {
		return rollout.Snapshot{}, fmt.Errorf("list Deployments: %w", err)
	}
	pods, err := d.pods(ctx, d.Scope)
	if err != nil {
		return rollout.Snapshot{}, err
	}

	snapshot := rollout.Snapshot{Deployments: map[string]rollout.Deployment{}}
	selectors := map[string]labels.Selector{}
	for i := range deployments.Items {
		deployment := &deployments.Items[i]
		if container := containerMounting(deployment.Spec.Template.Spec, d.RouterConfigMap); container != "" {
			router, err := d.routerPods(ctx, deployment, container)
			if err != nil {
				return rollout.Snapshot{}, err
			}
			snapshot.Router = append(snapshot.Router, router...)
		}
		if !d.Scope.Matches(labels.Set(deployment.Spec.Template.Labels)) {
			continue
		}
		selector, err := selectorOf(deployment)
		if err != nil {
			return rollout.Snapshot{}, err
		}
		selectors[deployment.Name] = selector
		snapshot.Deployments[deployment.Name] = rollout.Deployment{
			Name:         deployment.Name,
			Version:      deployment.Spec.Template.Labels[d.VersionLabel],
			SourceCommit: deployment.Annotations[sourceCommitAnnotation],
			ImageTag:     deployment.Annotations[imageTagAnnotation],
			Replicas:     replicas(deployment),
			Problem:      d.problem(deployment),
		}
	}
	for i := range pods {
		d.assign(&snapshot, selectors, &pods[i])
	}
	return snapshot, nil
}

func (d Deployments) routerPods(ctx context.Context, deployment *appsv1.Deployment, container string) ([]rollout.Pod, error) {
	selector, err := selectorOf(deployment)
	if err != nil {
		return nil, err
	}
	pods, err := d.pods(ctx, selector)
	if err != nil {
		return nil, err
	}
	router := make([]rollout.Pod, 0, len(pods))
	for i := range pods {
		router = append(router, rollout.Pod{Instance: instance(&pods[i], container), Ready: isReady(&pods[i])})
	}
	return router, nil
}

func (d Deployments) pods(ctx context.Context, selector labels.Selector) ([]corev1.Pod, error) {
	var pods corev1.PodList
	if err := d.Client.List(ctx, &pods, client.InNamespace(d.Namespace), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		return nil, fmt.Errorf("list pods with labels %s: %w", selector, err)
	}
	return slices.DeleteFunc(pods.Items, hasFinished), nil
}

// hasFinished finds pods, such as evicted ones, that their Deployment has already
// replaced.
func hasFinished(pod corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded
}

func selectorOf(deployment *appsv1.Deployment) (labels.Selector, error) {
	selector, err := metav1.LabelSelectorAsSelector(deployment.Spec.Selector)
	if err != nil {
		return nil, fmt.Errorf("selector of Deployment %s: %w", deployment.Name, err)
	}
	return selector, nil
}

func (d Deployments) assign(snapshot *rollout.Snapshot, selectors map[string]labels.Selector, pod *corev1.Pod) {
	observed := rollout.Pod{Instance: instance(pod, mainContainer(pod)), Class: d.classOf(pod), Ready: isReady(pod)}
	for name, selector := range selectors {
		deployment := snapshot.Deployments[name]
		if selector.Matches(labels.Set(pod.Labels)) && pod.Labels[d.VersionLabel] == deployment.Version {
			deployment.Pods = append(deployment.Pods, observed)
			snapshot.Deployments[name] = deployment
			return
		}
	}
	snapshot.Orphans = append(snapshot.Orphans, observed)
}

func (d Deployments) problem(deployment *appsv1.Deployment) string {
	template := deployment.Spec.Template.Labels
	selector := deployment.Spec.Selector.MatchLabels
	pending := d.ClassValues[rollout.ClassPending]
	switch {
	case template[d.VersionLabel] == "":
		return fmt.Sprintf("the pod template has no %s label", d.VersionLabel)
	case template[d.ClassLabel] != pending:
		return fmt.Sprintf("the pod template must carry %s: %s, or new pods get traffic before they are labeled", d.ClassLabel, pending)
	case selector[d.VersionLabel] == "":
		return fmt.Sprintf("the selector must include %s, or it also matches pods of other versions", d.VersionLabel)
	}
	if _, selected := selector[d.ClassLabel]; selected {
		return fmt.Sprintf("the selector must not include %s, because relabeled pods would be orphaned", d.ClassLabel)
	}
	return ""
}

func (d Deployments) classOf(pod *corev1.Pod) rollout.Class {
	for class, value := range d.ClassValues {
		if pod.Labels[d.ClassLabel] == value {
			return class
		}
	}
	return rollout.ClassNone
}

func (d Deployments) Scale(ctx context.Context, name string, count int) error {
	return d.patch(ctx, name, func(deployment *appsv1.Deployment) {
		desired := int32(count)
		deployment.Spec.Replicas = &desired
	})
}

func (d Deployments) Label(ctx context.Context, name string, class rollout.Class) error {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: d.Namespace, Name: name}}
	patched := pod.DeepCopy()
	patched.Labels = map[string]string{d.ClassLabel: d.ClassValues[class]}
	return client.IgnoreNotFound(d.Client.Patch(ctx, patched, client.MergeFrom(pod)))
}

func (d Deployments) Delete(ctx context.Context, name string) error {
	deployment := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: d.Namespace, Name: name}}
	return client.IgnoreNotFound(d.Client.Delete(ctx, deployment, client.PropagationPolicy(metav1.DeletePropagationBackground)))
}

func (d Deployments) Protect(ctx context.Context, name string, protection rollout.Protection) error {
	return d.patch(ctx, name, func(deployment *appsv1.Deployment) {
		if value := protectValue(protection); value != "" {
			metav1.SetMetaDataAnnotation(&deployment.ObjectMeta, protectAnnotation, value)
		} else {
			delete(deployment.Annotations, protectAnnotation)
		}
	})
}

func (d Deployments) patch(ctx context.Context, name string, change func(*appsv1.Deployment)) error {
	deployment := &appsv1.Deployment{}
	if err := d.Client.Get(ctx, client.ObjectKey{Namespace: d.Namespace, Name: name}, deployment); err != nil {
		return client.IgnoreNotFound(err)
	}
	original := deployment.DeepCopy()
	change(deployment)
	if equality.Semantic.DeepEqual(original, deployment) {
		return nil
	}
	return client.IgnoreNotFound(d.Client.Patch(ctx, deployment, client.MergeFrom(original)))
}

func protectValue(protection rollout.Protection) string {
	var values []string
	if protection.Deletion {
		values = append(values, protectDeletion)
	}
	if protection.TemplateChange {
		values = append(values, protectTemplate)
	}
	return strings.Join(values, ",")
}

func replicas(deployment *appsv1.Deployment) int {
	if deployment.Spec.Replicas == nil {
		return 1
	}
	return int(*deployment.Spec.Replicas)
}

// instance ignores restarts of other containers, because they leave the cache of
// this one intact.
func instance(pod *corev1.Pod, container string) rollout.Instance {
	observed := rollout.Instance{Name: pod.Name, UID: string(pod.UID)}
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == container {
			observed.Restarts = status.RestartCount
		}
	}
	return observed
}

func mainContainer(pod *corev1.Pod) string {
	if name := pod.Annotations[defaultContainerAnnotation]; name != "" {
		return name
	}
	if len(pod.Spec.Containers) == 0 {
		return ""
	}
	return pod.Spec.Containers[0].Name
}

func containerMounting(spec corev1.PodSpec, configMap string) string {
	for _, container := range spec.Containers {
		for _, mount := range container.VolumeMounts {
			if slices.ContainsFunc(spec.Volumes, func(v corev1.Volume) bool {
				return v.Name == mount.Name && holds(v, configMap)
			}) {
				return container.Name
			}
		}
	}
	return ""
}

func holds(volume corev1.Volume, configMap string) bool {
	if volume.ConfigMap != nil {
		return volume.ConfigMap.Name == configMap
	}
	return volume.Projected != nil && slices.ContainsFunc(volume.Projected.Sources, func(s corev1.VolumeProjection) bool {
		return s.ConfigMap != nil && s.ConfigMap.Name == configMap
	})
}

func isReady(pod *corev1.Pod) bool {
	if !pod.DeletionTimestamp.IsZero() {
		return false
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}
