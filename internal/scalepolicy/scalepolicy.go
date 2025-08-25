package scalepolicy

import (
	"context"
	"fmt"

	infrav1alpha1 "bitbucket.org/pryoninc/costcontroller/api/v1alpha1"
	"bitbucket.org/pryoninc/costcontroller/internal/scheduler"
	"github.com/adhocore/gronx"
	apierr "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"

	kclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	finalizer = "infra.pryon.k8s/finalizer"
)

type Client struct {
	kclient kclient.Client
	sched   *scheduler.Client
}

func New(client kclient.Client) *Client {
	gron := gronx.New()
	sched := scheduler.New(gron, client)
	return &Client{
		kclient: client,
		sched:   sched,
	}
}

func (c *Client) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	in := &infrav1alpha1.ScalePolicy{}
	err := c.kclient.Get(ctx, req.NamespacedName, in)
	if err != nil {
		if apierr.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("failed to retrieve latest scale policy %s: %w", req.NamespacedName, err)
	}

	if in.ObjectMeta.DeletionTimestamp.IsZero() {
		// object not being deleted
		if !controllerutil.ContainsFinalizer(in, finalizer) {
			controllerutil.AddFinalizer(in, finalizer)
			err := c.kclient.Update(ctx, in)
			if err != nil {
				return ctrl.Result{}, err
			}
		}
	} else {
		// object being deleted
		if controllerutil.ContainsFinalizer(in, finalizer) {
			controllerutil.RemoveFinalizer(in, finalizer)
			c.sched.Delete(in.GetUID())
			err := c.kclient.Update(ctx, in)
			if err != nil {
				return ctrl.Result{}, err
			}
		}

		return ctrl.Result{}, nil
	}

	c.sched.CreateOrUpdate(in)

	return ctrl.Result{}, nil
}
