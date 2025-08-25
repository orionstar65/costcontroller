package scheduler

import (
	"testing"
	"time"

	"github.com/adhocore/gronx"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	infrav1alpha1 "bitbucket.org/pryoninc/costcontroller/api/v1alpha1"
)

func TestCreateOrUpdate(t *testing.T) {
	gron := gronx.New()
	s := New(gron)

	policyUID := types.UID("policy-1")

	tests := []struct {
		name         string
		initialSpec  infrav1alpha1.ScalePolicySpec
		updatedSpec  infrav1alpha1.ScalePolicySpec
		expectUpdate bool
	}{
		{
			name: "creates new job",
			initialSpec: infrav1alpha1.ScalePolicySpec{
				Sleep: "*/2 * * * *",
				Wake:  "*/5 * * * *",
			},
			expectUpdate: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			policy := &infrav1alpha1.ScalePolicy{
				ObjectMeta: metav1.ObjectMeta{
					Name: "test-policy",
					UID:  policyUID,
				},
				Spec: tt.initialSpec,
			}

			s.CreateOrUpdate(policy)
			// just testing crontab parsing ignore this
			time.Sleep(time.Hour)
		})
	}

	// Cleanup
	s.Delete(policyUID)
}
