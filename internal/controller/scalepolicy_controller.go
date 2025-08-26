package controller

import (
	"context"

	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	infrav1alpha1 "bitbucket.org/pryoninc/costcontroller/api/v1alpha1"
	"bitbucket.org/pryoninc/costcontroller/internal/scalepolicy"
)

// ScalePolicyReconciler reconciles a ScalePolicy object
type ScalePolicyReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	spClient *scalepolicy.Client
}

// +kubebuilder:rbac:groups=infra.pryon.k8s,resources=scalepolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=infra.pryon.k8s,resources=scalepolicies/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=infra.pryon.k8s,resources=scalepolicies/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;update;patch

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
func (r *ScalePolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	_ = logf.FromContext(ctx)
	return r.spClient.Reconcile(ctx, req)
}

// SetupWithManager sets up the controller with the Manager.
func (r *ScalePolicyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.spClient = scalepolicy.New(r.Client)
	return ctrl.NewControllerManagedBy(mgr).
		For(&infrav1alpha1.ScalePolicy{}).
		Named("scalepolicy").
		Complete(r)
}
