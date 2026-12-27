// Package k8ssandbox implements a Go-stdlib-only Kubernetes agent-sandbox
// (gVisor) machine backend targeting agents.x-k8s.io/v1beta1 (Sandbox) and
// extensions.agents.x-k8s.io/v1beta1 (SandboxClaim, SandboxWarmPool) resources
// over HTTPS with strict TLS verification.
package k8ssandbox

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Kubernetes agent-sandbox API constants and enforced security invariants.
const (
	// BackendName is the machine.Backend name served by this package.
	BackendName = "k8s-sandbox"

	// APIGroup, ExtensionsAPIGroup, and APIVersion identify the Kubernetes
	// agent-sandbox APIs (`sandboxes` in agents.x-k8s.io/v1beta1;
	// `sandboxclaims`/`sandboxwarmpools` in extensions.agents.x-k8s.io/v1beta1).
	APIGroup               = "agents.x-k8s.io"
	ExtensionsAPIGroup     = "extensions.agents.x-k8s.io"
	APIVersion             = "v1beta1"
	GroupVersion           = APIGroup + "/" + APIVersion
	ExtensionsGroupVersion = ExtensionsAPIGroup + "/" + APIVersion

	// Sandbox operatingMode values for agents.x-k8s.io/v1beta1.
	OperatingModeRunning   = "Running"
	OperatingModeSuspended = "Suspended"

	// RuntimeClassGVisor is the mandatory RuntimeClassName for every sandbox pod.
	RuntimeClassGVisor = "gvisor"

	// SeccompRuntimeDefault is the mandatory seccomp profile type for
	// PodSecurity: restricted compliance.
	SeccompRuntimeDefault = "RuntimeDefault"

	// CapabilityAll is the mandatory capability drop entry for
	// PodSecurity: restricted compliance.
	CapabilityAll = "ALL"

	// DefaultNamespace is used when neither config nor in-cluster namespace
	// specifies one.
	DefaultNamespace = "default"

	// DefaultContainerName is the primary container name in sandbox pods.
	DefaultContainerName = "sandbox"

	// DefaultRunAsUser and DefaultRunAsGroup are the default non-root UID/GID
	// enforced on PodSecurity: restricted sandbox pods.
	DefaultRunAsUser  int64 = 1000
	DefaultRunAsGroup int64 = 1000

	// AnnotationPodName is the upstream agent-sandbox annotation naming the
	// pod backing a Sandbox.
	AnnotationPodName = "agents.x-k8s.io/pod-name"

	// Worker-daemon annotations preserving full metadata when Kubernetes label
	// or name normalization shortens or sanitizes a value.
	AnnotationMachineName = "worker-daemon.ortusnova.io/machine-name"
	AnnotationJobID       = "worker-daemon.ortusnova.io/job-id"
	AnnotationWorkerID    = "worker-daemon.ortusnova.io/worker-id"
	AnnotationClaimName   = "worker-daemon.ortusnova.io/sandbox-claim"
)

// ErrNestedUnsupported is returned fail-closed when a caller requests nested
// virtualization on the gVisor Kubernetes sandbox backend.
var ErrNestedUnsupported = errors.New("k8s-sandbox: nested virtualization is not supported under gvisor")

// APIResourceList is a subset of Kubernetes metav1.APIResourceList returned by
// /apis/agents.x-k8s.io/v1beta1.
type APIResourceList struct {
	Kind         string        `json:"kind,omitempty"`
	APIVersion   string        `json:"apiVersion,omitempty"`
	GroupVersion string        `json:"groupVersion,omitempty"`
	Resources    []APIResource `json:"resources,omitempty"`
}

// APIResource describes one resource in an APIResourceList.
type APIResource struct {
	Name       string   `json:"name"`
	Namespaced bool     `json:"namespaced"`
	Kind       string   `json:"kind"`
	Verbs      []string `json:"verbs,omitempty"`
}

// ObjectMeta holds the Kubernetes metadata fields used by Sandbox and SandboxClaim.
type ObjectMeta struct {
	Name              string            `json:"name,omitempty"`
	Namespace         string            `json:"namespace,omitempty"`
	Labels            map[string]string `json:"labels,omitempty"`
	Annotations       map[string]string `json:"annotations,omitempty"`
	CreationTimestamp string            `json:"creationTimestamp,omitempty"`
}

// Condition is a standard Kubernetes metav1.Condition.
type Condition struct {
	Type    string `json:"type"`
	Status  string `json:"status"`
	Reason  string `json:"reason,omitempty"`
	Message string `json:"message,omitempty"`
}

// SeccompProfile configures a pod or container seccomp profile.
type SeccompProfile struct {
	Type string `json:"type"`
}

// Capabilities configures Linux capabilities on a container.
type Capabilities struct {
	Add  []string `json:"add,omitempty"`
	Drop []string `json:"drop,omitempty"`
}

// PodSecurityContext configures pod-level security settings.
type PodSecurityContext struct {
	RunAsNonRoot   *bool           `json:"runAsNonRoot,omitempty"`
	RunAsUser      *int64          `json:"runAsUser,omitempty"`
	RunAsGroup     *int64          `json:"runAsGroup,omitempty"`
	FSGroup        *int64          `json:"fsGroup,omitempty"`
	SeccompProfile *SeccompProfile `json:"seccompProfile,omitempty"`
}

// SecurityContext configures container-level security settings.
type SecurityContext struct {
	RunAsNonRoot             *bool           `json:"runAsNonRoot,omitempty"`
	RunAsUser                *int64          `json:"runAsUser,omitempty"`
	RunAsGroup               *int64          `json:"runAsGroup,omitempty"`
	AllowPrivilegeEscalation *bool           `json:"allowPrivilegeEscalation,omitempty"`
	Privileged               *bool           `json:"privileged,omitempty"`
	ReadOnlyRootFilesystem   *bool           `json:"readOnlyRootFilesystem,omitempty"`
	Capabilities             *Capabilities   `json:"capabilities,omitempty"`
	SeccompProfile           *SeccompProfile `json:"seccompProfile,omitempty"`
}

// EmptyDirVolumeSource is a Kubernetes emptyDir volume source.
type EmptyDirVolumeSource struct {
	SizeLimit string `json:"sizeLimit,omitempty"`
}

// Volume is a Kubernetes pod volume.
type Volume struct {
	Name     string                `json:"name"`
	EmptyDir *EmptyDirVolumeSource `json:"emptyDir,omitempty"`
}

// VolumeMount mounts a named volume into a container.
type VolumeMount struct {
	Name      string `json:"name"`
	MountPath string `json:"mountPath"`
	ReadOnly  bool   `json:"readOnly,omitempty"`
}

// ResourceRequirements specifies container compute resource requests and limits.
type ResourceRequirements struct {
	Requests map[string]string `json:"requests,omitempty"`
	Limits   map[string]string `json:"limits,omitempty"`
}

// EnvVar is a container environment variable.
type EnvVar struct {
	Name  string `json:"name"`
	Value string `json:"value,omitempty"`
}

// Container describes one container in a Sandbox pod template.
type Container struct {
	Name            string                `json:"name"`
	Image           string                `json:"image"`
	Command         []string              `json:"command,omitempty"`
	Args            []string              `json:"args,omitempty"`
	WorkingDir      string                `json:"workingDir,omitempty"`
	Env             []EnvVar              `json:"env,omitempty"`
	Resources       *ResourceRequirements `json:"resources,omitempty"`
	VolumeMounts    []VolumeMount         `json:"volumeMounts,omitempty"`
	SecurityContext *SecurityContext      `json:"securityContext,omitempty"`
}

// PodSpec is the subset of core/v1 PodSpec used by agent-sandbox pods.
type PodSpec struct {
	RuntimeClassName             *string             `json:"runtimeClassName,omitempty"`
	AutomountServiceAccountToken *bool               `json:"automountServiceAccountToken,omitempty"`
	HostNetwork                  bool                `json:"hostNetwork,omitempty"`
	HostPID                      bool                `json:"hostPID,omitempty"`
	HostIPC                      bool                `json:"hostIPC,omitempty"`
	SecurityContext              *PodSecurityContext `json:"securityContext,omitempty"`
	InitContainers               []Container         `json:"initContainers,omitempty"`
	Containers                   []Container         `json:"containers,omitempty"`
	Volumes                      []Volume            `json:"volumes,omitempty"`
}

// PodTemplateSpec is the pod template embedded in SandboxSpec.
type PodTemplateSpec struct {
	Metadata ObjectMeta `json:"metadata,omitempty"`
	Spec     PodSpec    `json:"spec"`
}

// Sandbox is an agents.x-k8s.io/v1beta1 Sandbox resource.
type Sandbox struct {
	APIVersion string        `json:"apiVersion"`
	Kind       string        `json:"kind"`
	Metadata   ObjectMeta    `json:"metadata"`
	Spec       SandboxSpec   `json:"spec"`
	Status     SandboxStatus `json:"status,omitempty"`
}

// SandboxSpec configures an agents.x-k8s.io/v1beta1 Sandbox.
type SandboxSpec struct {
	OperatingMode string          `json:"operatingMode,omitempty"`
	Replicas      *int32          `json:"replicas,omitempty"`
	PodTemplate   PodTemplateSpec `json:"podTemplate"`
}

// SandboxStatus reports the runtime status of a Sandbox.
type SandboxStatus struct {
	Conditions  []Condition `json:"conditions,omitempty"`
	Service     string      `json:"service,omitempty"`
	ServiceFQDN string      `json:"serviceFQDN,omitempty"`
	PodName     string      `json:"podName,omitempty"`
	Replicas    int32       `json:"replicas,omitempty"`
}

// SandboxList is a list of agents.x-k8s.io/v1beta1 Sandbox resources.
type SandboxList struct {
	APIVersion string    `json:"apiVersion,omitempty"`
	Kind       string    `json:"kind,omitempty"`
	Items      []Sandbox `json:"items"`
}

// NamedRef identifies a Kubernetes SandboxTemplate or SandboxWarmPool.
type NamedRef struct {
	Name string `json:"name"`
}

// SandboxTemplateRef references a SandboxTemplate.
type SandboxTemplateRef = NamedRef

// WarmPoolRef references a SandboxWarmPool for an extensions/v1beta1 SandboxClaim.
type WarmPoolRef = NamedRef

// SandboxClaim is an extensions.agents.x-k8s.io/v1beta1 SandboxClaim resource.
type SandboxClaim struct {
	APIVersion string             `json:"apiVersion"`
	Kind       string             `json:"kind"`
	Metadata   ObjectMeta         `json:"metadata"`
	Spec       SandboxClaimSpec   `json:"spec"`
	Status     SandboxClaimStatus `json:"status,omitempty"`
}

// SandboxClaimSpec configures an extensions.agents.x-k8s.io/v1beta1 SandboxClaim.
type SandboxClaimSpec struct {
	WarmPoolRef        *WarmPoolRef        `json:"warmPoolRef,omitempty"`
	SandboxTemplateRef *SandboxTemplateRef `json:"sandboxTemplateRef,omitempty"`
}

// SandboxWarmPool is an extensions.agents.x-k8s.io/v1beta1 SandboxWarmPool resource.
type SandboxWarmPool struct {
	APIVersion string              `json:"apiVersion,omitempty"`
	Kind       string              `json:"kind,omitempty"`
	Metadata   ObjectMeta          `json:"metadata"`
	Spec       SandboxWarmPoolSpec `json:"spec"`
}

// SandboxWarmPoolSpec configures a SandboxWarmPool.
type SandboxWarmPoolSpec struct {
	Replicas           *int32             `json:"replicas,omitempty"`
	SandboxTemplateRef SandboxTemplateRef `json:"sandboxTemplateRef"`
}

// SandboxWarmPoolList is a list of extensions.agents.x-k8s.io/v1beta1 SandboxWarmPool resources.
type SandboxWarmPoolList struct {
	APIVersion string            `json:"apiVersion,omitempty"`
	Kind       string            `json:"kind,omitempty"`
	Items      []SandboxWarmPool `json:"items"`
}

// SandboxRef identifies the Sandbox bound to a SandboxClaim.
type SandboxRef struct {
	Name string `json:"name"`
}

// SandboxClaimStatus reports the binding and readiness of a SandboxClaim.
type SandboxClaimStatus struct {
	Conditions []Condition `json:"conditions,omitempty"`
	Sandbox    *SandboxRef `json:"sandbox,omitempty"`
}

// SandboxClaimList is a list of agents.x-k8s.io/v1beta1 SandboxClaim resources.
type SandboxClaimList struct {
	APIVersion string         `json:"apiVersion,omitempty"`
	Kind       string         `json:"kind,omitempty"`
	Items      []SandboxClaim `json:"items"`
}

// Status is a subset of Kubernetes metav1.Status used for API errors and
// pod exec channel 3 exit status reporting.
type Status struct {
	APIVersion string         `json:"apiVersion,omitempty"`
	Kind       string         `json:"kind,omitempty"`
	Status     string         `json:"status,omitempty"`
	Message    string         `json:"message,omitempty"`
	Reason     string         `json:"reason,omitempty"`
	Details    *StatusDetails `json:"details,omitempty"`
	Code       int            `json:"code,omitempty"`
}

// StatusDetails holds structured causes on a Kubernetes Status object.
type StatusDetails struct {
	Causes []StatusCause `json:"causes,omitempty"`
}

// StatusCause is one cause entry inside StatusDetails.
// Note: Kubernetes metav1.StatusCause marshals its Type (CauseType) field under
// the JSON key "reason" (not "type").
type StatusCause struct {
	Type    string `json:"reason,omitempty"`
	Message string `json:"message,omitempty"`
	Field   string `json:"field,omitempty"`
}

// ValidateSandboxSecurity verifies fail-closed that sb enforces
// runtimeClassName: gvisor and all PodSecurity: restricted settings.
func ValidateSandboxSecurity(sb *Sandbox) error {
	return ValidateSandboxSecurityWithRuntimeClass(sb, RuntimeClassGVisor)
}

// ValidateSandboxSecurityWithRuntimeClass verifies fail-closed that sb enforces
// the required RuntimeClassName (defaulting to "gvisor" in ValidateSandboxSecurity;
// "" or "runc" permits pods with omitted runtimeClassName or "runc") and all
// PodSecurity: restricted settings.
func ValidateSandboxSecurityWithRuntimeClass(sb *Sandbox, requiredRuntimeClass string) error {
	if sb == nil {
		return errors.New("k8s-sandbox: nil sandbox")
	}
	pod := sb.Spec.PodTemplate.Spec
	got := ""
	if pod.RuntimeClassName != nil {
		got = *pod.RuntimeClassName
	}
	switch requiredRuntimeClass {
	case "", "runc":
		if got != "" && got != "runc" {
			return fmt.Errorf("k8s-sandbox: sandbox %q must omit runtimeClassName or set \"runc\", got %q", sb.Metadata.Name, got)
		}
	default:
		if pod.RuntimeClassName == nil || got != requiredRuntimeClass {
			return fmt.Errorf("k8s-sandbox: sandbox %q must set runtimeClassName=%q, got %q", sb.Metadata.Name, requiredRuntimeClass, got)
		}
	}
	if pod.AutomountServiceAccountToken == nil || *pod.AutomountServiceAccountToken {
		return fmt.Errorf("k8s-sandbox: sandbox %q must set automountServiceAccountToken=false", sb.Metadata.Name)
	}
	if pod.HostNetwork || pod.HostPID || pod.HostIPC {
		return fmt.Errorf("k8s-sandbox: sandbox %q must not enable hostNetwork, hostPID, or hostIPC", sb.Metadata.Name)
	}
	if pod.SecurityContext == nil {
		return fmt.Errorf("k8s-sandbox: sandbox %q must set pod securityContext", sb.Metadata.Name)
	}
	if pod.SecurityContext.RunAsNonRoot == nil || !*pod.SecurityContext.RunAsNonRoot {
		return fmt.Errorf("k8s-sandbox: sandbox %q must set pod securityContext.runAsNonRoot=true", sb.Metadata.Name)
	}
	if pod.SecurityContext.RunAsUser != nil && *pod.SecurityContext.RunAsUser <= 0 {
		return fmt.Errorf("k8s-sandbox: sandbox %q must not set pod securityContext.runAsUser<=0", sb.Metadata.Name)
	}
	if pod.SecurityContext.SeccompProfile == nil || pod.SecurityContext.SeccompProfile.Type != SeccompRuntimeDefault {
		return fmt.Errorf("k8s-sandbox: sandbox %q must set pod securityContext.seccompProfile.type=%q", sb.Metadata.Name, SeccompRuntimeDefault)
	}
	if len(pod.Containers) == 0 {
		return fmt.Errorf("k8s-sandbox: sandbox %q has no containers", sb.Metadata.Name)
	}
	checkContainer := func(kind string, c Container) error {
		sc := c.SecurityContext
		if sc == nil {
			return fmt.Errorf("k8s-sandbox: sandbox %q %s %q must set securityContext", sb.Metadata.Name, kind, c.Name)
		}
		if sc.RunAsNonRoot != nil && !*sc.RunAsNonRoot {
			return fmt.Errorf("k8s-sandbox: sandbox %q %s %q must not set runAsNonRoot=false", sb.Metadata.Name, kind, c.Name)
		}
		if sc.RunAsUser != nil && *sc.RunAsUser <= 0 {
			return fmt.Errorf("k8s-sandbox: sandbox %q %s %q must not set runAsUser<=0", sb.Metadata.Name, kind, c.Name)
		}
		if sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation {
			return fmt.Errorf("k8s-sandbox: sandbox %q %s %q must set allowPrivilegeEscalation=false", sb.Metadata.Name, kind, c.Name)
		}
		if sc.Privileged != nil && *sc.Privileged {
			return fmt.Errorf("k8s-sandbox: sandbox %q %s %q must not be privileged", sb.Metadata.Name, kind, c.Name)
		}
		if sc.Capabilities == nil || !slices.Contains(sc.Capabilities.Drop, CapabilityAll) {
			return fmt.Errorf("k8s-sandbox: sandbox %q %s %q must drop capability %q", sb.Metadata.Name, kind, c.Name, CapabilityAll)
		}
		if len(sc.Capabilities.Add) > 0 {
			return fmt.Errorf("k8s-sandbox: sandbox %q %s %q must not add Linux capabilities", sb.Metadata.Name, kind, c.Name)
		}
		if sc.SeccompProfile != nil && sc.SeccompProfile.Type != SeccompRuntimeDefault {
			return fmt.Errorf("k8s-sandbox: sandbox %q %s %q must set seccompProfile.type=%q", sb.Metadata.Name, kind, c.Name, SeccompRuntimeDefault)
		}
		return nil
	}
	for _, c := range pod.InitContainers {
		if err := checkContainer("initContainer", c); err != nil {
			return err
		}
	}
	for _, c := range pod.Containers {
		if err := checkContainer("container", c); err != nil {
			return err
		}
	}
	return nil
}

// resolvePodName returns the backing Pod name for sb.
func resolvePodName(sb *Sandbox) string {
	if sb == nil {
		return ""
	}
	if sb.Status.PodName != "" {
		return sb.Status.PodName
	}
	if name := sb.Metadata.Annotations[AnnotationPodName]; name != "" {
		return name
	}
	return sb.Metadata.Name
}

// readyCondition returns the Ready condition status and message if present.
func readyCondition(conds []Condition) (status, reason, message string, found bool) {
	for _, c := range conds {
		if strings.EqualFold(c.Type, "Ready") {
			return c.Status, c.Reason, c.Message, true
		}
	}
	return "", "", "", false
}
