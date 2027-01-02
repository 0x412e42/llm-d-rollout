package integration

import (
	"errors"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"llm-d-rollout/test/internal/testkube"
)

func TestDeploymentsOfARolloutAreProtected(t *testing.T) {
	t.Parallel()
	p := newPool(t, "protection")
	p.Create(newDeployment("3", 0))
	c := startController(t, p)
	canary := newCanary()
	canary.Spec.Steps[1].Analyze.Count = 1000
	p.Create(canary)
	p.WaitForPhase(20*time.Second, "Stable")

	waitUntilRejected(p, func() error { return p.dryRunDelete("v1") })
	waitUntilRejected(p, func() error { return p.dryRunImageChange("v1") })
	assertAllowed(t, p.dryRunImageChange("v2"), "a template change of the next canary")

	p.removeProtection("v1")
	// Enough time for the controller to put the mark back, if it did.
	time.Sleep(2 * time.Second)
	assertAllowed(t, p.dryRunImageChange("v1"), "a template change after removing the mark")
	assertAllowed(t, p.dryRunDelete("v1"), "deleting stable after removing the mark")

	p.StartRollout("v2")
	p.WaitForPhase(20*time.Second, "Progressing")
	waitUntilRejected(p, func() error { return p.dryRunImageChange("v1") })
	waitUntilRejected(p, func() error { return p.dryRunImageChange("v2") })
	assertAllowed(t, p.dryRunScale("v1"), "scaling")
	assertAllowed(t, p.dryRunDelete("v2"), "deleting the canary")
	assertAllowed(t, p.dryRunDelete("v3"), "deleting an unrelated Deployment")

	c.kill()
	if err := admin.Delete(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: p.Name}}); err != nil {
		t.Fatal(err)
	}
	testkube.WaitFor(t, 20*time.Second, func() error { return p.dryRunDelete("v1") })
}

func (p *pool) removeProtection(name string) {
	p.T.Helper()
	deployment := testkube.Get(p.Namespace, name, &appsv1.Deployment{})
	original := deployment.DeepCopy()
	delete(deployment.Annotations, "rollout.llm-d.ai/protect")
	if err := admin.Patch(p.T.Context(), deployment, client.MergeFrom(original)); err != nil {
		p.T.Fatal(err)
	}
}

func (p *pool) dryRunDelete(name string) error {
	return admin.Delete(p.T.Context(), testkube.Get(p.Namespace, name, &appsv1.Deployment{}), client.DryRunAll)
}

func (p *pool) dryRunImageChange(name string) error {
	return p.dryRunPatch(name, func(d *appsv1.Deployment) { d.Spec.Template.Spec.Containers[0].Image = "other" })
}

func (p *pool) dryRunScale(name string) error {
	return p.dryRunPatch(name, func(d *appsv1.Deployment) { d.Spec.Replicas = new(int32(7)) })
}

func (p *pool) dryRunPatch(name string, change func(*appsv1.Deployment)) error {
	deployment := testkube.Get(p.Namespace, name, &appsv1.Deployment{})
	original := deployment.DeepCopy()
	change(deployment)
	return admin.Patch(p.T.Context(), deployment, client.MergeFrom(original), client.DryRunAll)
}

// waitUntilRejected polls, because the API server loads a new policy, and the
// controller marks the Deployments, with a delay.
func waitUntilRejected(p *pool, change func() error) {
	p.T.Helper()
	testkube.WaitFor(p.T, 20*time.Second, func() error {
		err := change()
		if apierrors.IsInvalid(err) || apierrors.IsForbidden(err) {
			return nil
		}
		return errors.Join(errors.New("the change is not rejected"), err)
	})
}

func assertAllowed(t *testing.T, err error, change string) {
	t.Helper()
	if err != nil {
		t.Errorf("%s is rejected: %v", change, err)
	}
}
