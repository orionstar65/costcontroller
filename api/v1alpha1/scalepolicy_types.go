package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ScalePolicySpec defines the desired state of ScalePolicy
type ScalePolicySpec struct {
	Namespaces []string `json:"namespaces,omitempty"`

	Sleep string `json:"sleep,omitempty"`

	Wake string `json:"wake,omitempty"`

	// +optional
	Suspend bool `json:"suspend"`
}

// ScalePolicyStatus defines the observed state of ScalePolicy.
type ScalePolicyStatus struct {
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status

// ScalePolicy is the Schema for the scalepolicies API
type ScalePolicy struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty,omitzero"`

	// spec defines the desired state of ScalePolicy
	// +required
	Spec ScalePolicySpec `json:"spec"`

	// status defines the observed state of ScalePolicy
	// +optional
	Status ScalePolicyStatus `json:"status,omitempty,omitzero"`
}

// +kubebuilder:object:root=true

// ScalePolicyList contains a list of ScalePolicy
type ScalePolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ScalePolicy `json:"items"`
}

func init() {
	SchemeBuilder.Register(&ScalePolicy{}, &ScalePolicyList{})
}
