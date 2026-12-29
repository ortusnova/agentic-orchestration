package k8ssandbox

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ortusnova/agentic-orchestration/worker-daemon/internal/machine"
)

// Compile-time interface assertions.
var (
	_ machine.Backend  = (*Backend)(nil)
	_ machine.Reopener = (*Backend)(nil)
	_ machine.Lister   = (*Backend)(nil)
	_ machine.Machine  = (*Machine)(nil)
)

// Defaults for sandbox readiness polling.
const (
	DefaultReadyTimeout = 2 * time.Minute
	DefaultPollInterval = 250 * time.Millisecond
)

// Options configures a [Backend].
type Options struct {
	// Client is a pre-built Kubernetes API client. When nil, ClientConfig is
	// used to construct one.
	Client *Client
	// ClientConfig constructs a Client when Client is nil.
	ClientConfig ClientConfig
	// Namespace is the Kubernetes namespace for Sandbox and SandboxClaim
	// resources. Defaults to ClientConfig.Namespace, then [DefaultNamespace].
	Namespace string
	// Template optionally names an agent-sandbox SandboxTemplate. When set
	// without WarmPool, Create discovers the SandboxWarmPool referencing this
	// template and creates a SandboxClaim targeting that warm pool.
	Template string
	// WarmPool optionally names an extensions.agents.x-k8s.io/v1beta1
	// SandboxWarmPool. When set, Create creates a SandboxClaim with warmPoolRef
	// targeting this warm pool and validates the bound Sandbox's security.
	WarmPool string
	// Image is the default container image used for direct Sandbox creation
	// when spec.Pack does not supply a container image reference.
	Image string
	// ContainerName names the container targeted by pod exec.
	// Default: [DefaultContainerName].
	ContainerName string
	// WorkerID is stamped as machine.LabelWorker when spec.Labels omits it.
	WorkerID string
	// RunAsUser and RunAsGroup set the non-root UID/GID for PodSecurity:
	// restricted sandboxes. Both default to 1000 and must be > 0 if set.
	RunAsUser  int64
	RunAsGroup int64
	// RuntimeClass optionally overrides the required Kubernetes RuntimeClassName.
	// When nil, RuntimeClassGVisor ("gvisor") is enforced fail-closed. Explicit
	// "" or "runc" permits local dev clusters while preserving all PodSecurity:
	// restricted invariants.
	RuntimeClass *string
	// ReadyTimeout bounds waiting for a Sandbox or SandboxClaim to become Ready.
	ReadyTimeout time.Duration
	// PollInterval sets the interval between readiness polls.
	PollInterval time.Duration
	// ForwarderHost is the cluster-reachable host/IP exposing the worker's
	// forwarders to sandbox pods (used with machine.Forward.GuestPort when
	// ForwarderAddrs has no explicit override for a flow).
	ForwarderHost string
	// ForwarderAddrs maps a flow name ("egress", "mcp", "llm") to its
	// host:port endpoint reachable from inside the sandbox pod.
	ForwarderAddrs map[string]string
}

// Backend implements [machine.Backend], [machine.Reopener], and
// [machine.Lister] over the Kubernetes agents.x-k8s.io/v1beta1 API.
type Backend struct {
	client         *Client
	namespace      string
	template       string
	warmPool       string
	image          string
	containerName  string
	workerID       string
	runAsUser      int64
	runAsGroup     int64
	runtimeClass   string
	readyTimeout   time.Duration
	pollInterval   time.Duration
	forwarderHost  string
	forwarderAddrs map[string]string
}

// New constructs a validated Kubernetes agent-sandbox backend.
func New(opt Options) (*Backend, error) {
	client := opt.Client
	if client == nil {
		var err error
		client, err = NewClient(opt.ClientConfig)
		if err != nil {
			return nil, err
		}
	}
	ns := opt.Namespace
	if ns == "" {
		ns = opt.ClientConfig.Namespace
	}
	if ns == "" {
		ns = DefaultNamespace
	}
	container := opt.ContainerName
	if container == "" {
		container = DefaultContainerName
	}
	uid := opt.RunAsUser
	if uid == 0 {
		uid = DefaultRunAsUser
	} else if uid < 0 {
		return nil, fmt.Errorf("k8s-sandbox: run_as_user must be positive, got %d", uid)
	}
	gid := opt.RunAsGroup
	if gid == 0 {
		gid = DefaultRunAsGroup
	} else if gid < 0 {
		return nil, fmt.Errorf("k8s-sandbox: run_as_group must be positive, got %d", gid)
	}
	runtimeClass := RuntimeClassGVisor
	if opt.RuntimeClass != nil {
		runtimeClass = *opt.RuntimeClass
	}
	readyTimeout := opt.ReadyTimeout
	if readyTimeout <= 0 {
		readyTimeout = DefaultReadyTimeout
	}
	pollInterval := opt.PollInterval
	if pollInterval <= 0 {
		pollInterval = DefaultPollInterval
	}
	var addrs map[string]string
	if len(opt.ForwarderAddrs) > 0 {
		addrs = make(map[string]string, len(opt.ForwarderAddrs))
		for k, v := range opt.ForwarderAddrs {
			if err := validateHostPort(v); err != nil {
				return nil, fmt.Errorf("k8s-sandbox: forwarder_addrs.%s: %w", k, err)
			}
			addrs[k] = v
		}
	}
	return &Backend{
		client:         client,
		namespace:      ns,
		template:       opt.Template,
		warmPool:       opt.WarmPool,
		image:          opt.Image,
		containerName:  container,
		workerID:       opt.WorkerID,
		runAsUser:      uid,
		runAsGroup:     gid,
		runtimeClass:   runtimeClass,
		readyTimeout:   readyTimeout,
		pollInterval:   pollInterval,
		forwarderHost:  opt.ForwarderHost,
		forwarderAddrs: addrs,
	}, nil
}

func validateHostPort(addr string) error {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return fmt.Errorf("must be host:port, got %q", addr)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("invalid port in %q", addr)
	}
	return nil
}

// Name implements [machine.Backend].
func (b *Backend) Name() string { return BackendName }

// Available implements [machine.Backend] by discovering agents.x-k8s.io/v1beta1
// (and extensions.agents.x-k8s.io/v1beta1 when SandboxClaim mode is configured).
func (b *Backend) Available(ctx context.Context) error {
	return b.client.DiscoverAgentSandbox(ctx, b.claimsEnabled())
}

func (b *Backend) claimsEnabled() bool {
	return b.warmPool != "" || b.template != ""
}

// Create implements [machine.Backend]. It refuses spec.Nested fail-closed,
// enforces runtimeClassName: gvisor and PodSecurity: restricted, stamps
// machine.LabelJob and machine.LabelWorker, waits for readiness, and syncs
// seed files from spec.Share into /run/worker inside the pod.
func (b *Backend) Create(ctx context.Context, spec machine.Spec) (machine.Machine, error) {
	if spec.Nested {
		return nil, ErrNestedUnsupported
	}
	if spec.Name == "" {
		return nil, errors.New("k8s-sandbox: machine name is required")
	}
	if err := machine.ValidateRepoMounts(spec.RepoMounts); err != nil {
		return nil, fmt.Errorf("k8s-sandbox: %w", err)
	}
	if err := validateMounts(spec.Mounts); err != nil {
		return nil, fmt.Errorf("k8s-sandbox: %w", err)
	}
	k8sName := sanitizeK8sName(spec.Name)
	labels, annotations := b.buildMetadata(spec)

	var (
		sb        *Sandbox
		claimName string
		err       error
	)
	if b.claimsEnabled() {
		claimName = k8sName
		annotations[AnnotationClaimName] = claimName
		sb, err = b.createViaClaim(ctx, claimName, labels, annotations)
	} else {
		sb, err = b.createDirectSandbox(ctx, k8sName, spec, labels, annotations)
	}
	if err != nil {
		return nil, err
	}

	m := &Machine{
		b:             b,
		name:          spec.Name,
		sandboxName:   sb.Metadata.Name,
		claimName:     claimName,
		podName:       resolvePodName(sb),
		containerName: b.resolveContainerName(sb),
		shareDir:      spec.Share,
		mounts:        slices.Clone(spec.Mounts),
		addrs:         b.forwardAddrs(spec.Forwards),
	}

	if spec.Share != "" || len(spec.Mounts) > 0 {
		if err := m.SyncAllToGuest(ctx); err != nil {
			dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
			_ = m.Delete(dctx)
			cancel()
			return nil, fmt.Errorf("k8s-sandbox: sync host files to guest: %w", err)
		}
	}
	return m, nil
}

func (b *Backend) resolveWarmPoolName(ctx context.Context) (string, error) {
	if b.warmPool != "" {
		return b.warmPool, nil
	}
	pools, err := b.client.ListSandboxWarmPools(ctx, b.namespace)
	if err != nil {
		return "", err
	}
	var matches []string
	for _, p := range pools.Items {
		if p.Spec.SandboxTemplateRef.Name == b.template && p.Metadata.Name != "" {
			matches = append(matches, p.Metadata.Name)
		}
	}
	if len(matches) == 0 {
		return "", fmt.Errorf("k8s-sandbox: no SandboxWarmPool in namespace %q references template %q (set k8s_sandbox.warm_pool explicitly)", b.namespace, b.template)
	}
	slices.Sort(matches)
	return matches[0], nil
}

func (b *Backend) createViaClaim(ctx context.Context, claimName string, labels, annotations map[string]string) (*Sandbox, error) {
	warmPoolName, err := b.resolveWarmPoolName(ctx)
	if err != nil {
		return nil, err
	}
	claim := &SandboxClaim{
		APIVersion: ExtensionsGroupVersion,
		Kind:       "SandboxClaim",
		Metadata: ObjectMeta{
			Name:        claimName,
			Namespace:   b.namespace,
			Labels:      labels,
			Annotations: annotations,
		},
		Spec: SandboxClaimSpec{
			WarmPoolRef: &WarmPoolRef{Name: warmPoolName},
		},
	}
	if _, err := b.client.CreateSandboxClaim(ctx, b.namespace, claim); err != nil {
		return nil, err
	}
	cleanup := func(sandboxName string) {
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
		defer cancel()
		_ = b.client.DeleteSandboxClaim(dctx, b.namespace, claimName)
		if sandboxName != "" {
			_ = b.client.DeleteSandbox(dctx, b.namespace, sandboxName)
		}
	}

	boundName, err := b.waitClaimBound(ctx, claimName)
	if err != nil {
		cleanup("")
		return nil, err
	}
	sb, err := b.waitSandboxReady(ctx, boundName)
	if err != nil {
		cleanup(boundName)
		return nil, err
	}
	if err := ValidateSandboxSecurityWithRuntimeClass(sb, b.runtimeClass); err != nil {
		cleanup(boundName)
		return nil, err
	}
	return sb, nil
}

func (b *Backend) createDirectSandbox(ctx context.Context, k8sName string, spec machine.Spec, labels, annotations map[string]string) (*Sandbox, error) {
	image := b.resolveImage(spec.Pack)
	if image == "" {
		return nil, errors.New("k8s-sandbox: no container image configured (set run.image or k8s_sandbox.image)")
	}
	sb := b.buildSandbox(k8sName, spec, image, labels, annotations)
	if err := ValidateSandboxSecurityWithRuntimeClass(sb, b.runtimeClass); err != nil {
		return nil, err
	}
	if _, err := b.client.CreateSandbox(ctx, b.namespace, sb); err != nil {
		return nil, err
	}
	ready, err := b.waitSandboxReady(ctx, k8sName)
	if err != nil {
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
		_ = b.client.DeleteSandbox(dctx, b.namespace, k8sName)
		cancel()
		return nil, err
	}
	if err := ValidateSandboxSecurityWithRuntimeClass(ready, b.runtimeClass); err != nil {
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
		_ = b.client.DeleteSandbox(dctx, b.namespace, k8sName)
		cancel()
		return nil, err
	}
	return ready, nil
}

func (b *Backend) resolveImage(pack string) string {
	if pack != "" && !strings.HasSuffix(pack, ".smolmachine") {
		return pack
	}
	return b.image
}

func (b *Backend) buildSandbox(k8sName string, spec machine.Spec, image string, labels, annotations map[string]string) *Sandbox {
	var runtimeClassPtr *string
	if b.runtimeClass != "" {
		rc := b.runtimeClass
		runtimeClassPtr = &rc
	}
	automount := false
	runAsNonRoot := true
	allowPrivEsc := false
	privileged := false
	uid := b.runAsUser
	gid := b.runAsGroup

	podLabels := make(map[string]string, len(labels))
	maps.Copy(podLabels, labels)

	var resources *ResourceRequirements
	if spec.CPUs > 0 || spec.MemMiB > 0 || spec.DiskGiB > 0 {
		req := map[string]string{}
		lim := map[string]string{}
		if spec.CPUs > 0 {
			v := strconv.Itoa(spec.CPUs)
			req["cpu"] = v
			lim["cpu"] = v
		}
		if spec.MemMiB > 0 {
			v := strconv.Itoa(spec.MemMiB) + "Mi"
			req["memory"] = v
			lim["memory"] = v
		}
		if spec.DiskGiB > 0 {
			v := strconv.Itoa(spec.DiskGiB) + "Gi"
			req["ephemeral-storage"] = v
			lim["ephemeral-storage"] = v
		}
		resources = &ResourceRequirements{Requests: req, Limits: lim}
	}

	volumeMounts := []VolumeMount{
		{Name: "workspace", MountPath: machine.GuestWorkspace},
		{Name: "worker-share", MountPath: machine.GuestShare},
	}
	volumes := []Volume{
		{Name: "workspace", EmptyDir: &EmptyDirVolumeSource{}},
		{Name: "worker-share", EmptyDir: &EmptyDirVolumeSource{}},
	}
	mountedPaths := map[string]bool{
		machine.GuestWorkspace: true,
		machine.GuestShare:     true,
	}
	for i, rm := range spec.RepoMounts {
		guestPath := rm.ResolvedGuestPath()
		volName := fmt.Sprintf("repo-%d", i)
		volumes = append(volumes, Volume{Name: volName, EmptyDir: &EmptyDirVolumeSource{}})
		volumeMounts = append(volumeMounts, VolumeMount{Name: volName, MountPath: guestPath})
		mountedPaths[path.Clean(guestPath)] = true
	}
	for i, mnt := range spec.Mounts {
		guestPath := path.Clean(strings.TrimSpace(mnt.Guest))
		if guestPath == "" || mountedPaths[guestPath] {
			continue
		}
		volName := fmt.Sprintf("mount-%d", i)
		volumes = append(volumes, Volume{Name: volName, EmptyDir: &EmptyDirVolumeSource{}})
		volumeMounts = append(volumeMounts, VolumeMount{Name: volName, MountPath: guestPath})
		mountedPaths[guestPath] = true
	}

	// Never inject raw credentials or host secrets into pod env.
	return &Sandbox{
		APIVersion: GroupVersion,
		Kind:       "Sandbox",
		Metadata: ObjectMeta{
			Name:        k8sName,
			Namespace:   b.namespace,
			Labels:      labels,
			Annotations: annotations,
		},
		Spec: SandboxSpec{
			OperatingMode: OperatingModeRunning,
			PodTemplate: PodTemplateSpec{
				Metadata: ObjectMeta{
					Labels: podLabels,
				},
				Spec: PodSpec{
					RuntimeClassName:             runtimeClassPtr,
					AutomountServiceAccountToken: &automount,
					SecurityContext: &PodSecurityContext{
						RunAsNonRoot:   &runAsNonRoot,
						RunAsUser:      &uid,
						RunAsGroup:     &gid,
						FSGroup:        &gid,
						SeccompProfile: &SeccompProfile{Type: SeccompRuntimeDefault},
					},
					Containers: []Container{
						{
							Name:         b.containerName,
							Image:        image,
							WorkingDir:   machine.GuestWorkspace,
							Resources:    resources,
							VolumeMounts: volumeMounts,
							SecurityContext: &SecurityContext{
								RunAsNonRoot:             &runAsNonRoot,
								RunAsUser:                &uid,
								RunAsGroup:               &gid,
								AllowPrivilegeEscalation: &allowPrivEsc,
								Privileged:               &privileged,
								Capabilities:             &Capabilities{Drop: []string{CapabilityAll}},
								SeccompProfile:           &SeccompProfile{Type: SeccompRuntimeDefault},
							},
						},
					},
					Volumes: volumes,
				},
			},
		},
	}
}

func (b *Backend) waitClaimBound(ctx context.Context, claimName string) (string, error) {
	waitCtx, cancel := context.WithTimeout(ctx, b.readyTimeout)
	defer cancel()
	for {
		claim, err := b.client.GetSandboxClaim(waitCtx, b.namespace, claimName)
		if err != nil {
			return "", err
		}
		if claim.Status.Sandbox != nil && claim.Status.Sandbox.Name != "" {
			if status, reason, msg, found := readyCondition(claim.Status.Conditions); found && status == "False" && isTerminalCondition(reason) {
				return "", fmt.Errorf("k8s-sandbox: claim %q failed (%s): %s", claimName, reason, msg)
			}
			return claim.Status.Sandbox.Name, nil
		}
		if status, reason, msg, found := readyCondition(claim.Status.Conditions); found && status == "False" && isTerminalCondition(reason) {
			return "", fmt.Errorf("k8s-sandbox: claim %q failed (%s): %s", claimName, reason, msg)
		}
		select {
		case <-waitCtx.Done():
			return "", fmt.Errorf("k8s-sandbox: waiting for claim %q to bind: %w", claimName, waitCtx.Err())
		case <-time.After(b.pollInterval):
		}
	}
}

func (b *Backend) waitSandboxReady(ctx context.Context, sandboxName string) (*Sandbox, error) {
	waitCtx, cancel := context.WithTimeout(ctx, b.readyTimeout)
	defer cancel()
	for {
		sb, err := b.client.GetSandbox(waitCtx, b.namespace, sandboxName)
		if err != nil {
			return nil, err
		}
		status, reason, msg, found := readyCondition(sb.Status.Conditions)
		if found && strings.EqualFold(status, "True") {
			return sb, nil
		}
		if found && strings.EqualFold(status, "False") && isTerminalCondition(reason) {
			return nil, fmt.Errorf("k8s-sandbox: sandbox %q failed (%s): %s", sandboxName, reason, msg)
		}
		select {
		case <-waitCtx.Done():
			return nil, fmt.Errorf("k8s-sandbox: waiting for sandbox %q to become ready: %w", sandboxName, waitCtx.Err())
		case <-time.After(b.pollInterval):
		}
	}
}

func isTerminalCondition(reason string) bool {
	switch strings.ToLower(reason) {
	case "failed", "error", "invalid", "templateinvalid", "templatenotfound", "podfailed":
		return true
	}
	return false
}

// Reopen implements [machine.Reopener]: returns a handle on the existing
// Sandbox (or SandboxClaim-bound Sandbox), or nil when it is gone.
func (b *Backend) Reopen(ctx context.Context, spec machine.Spec) (machine.Machine, error) {
	if spec.Nested {
		return nil, ErrNestedUnsupported
	}
	if spec.Name == "" {
		return nil, nil
	}
	k8sName := sanitizeK8sName(spec.Name)
	var claimName string
	sb, err := b.client.GetSandbox(ctx, b.namespace, k8sName)
	if err != nil {
		if !IsNotFound(err) {
			return nil, err
		}
		// If created via a SandboxClaim whose bound Sandbox has another name,
		// follow the claim binding.
		claim, cerr := b.client.GetSandboxClaim(ctx, b.namespace, k8sName)
		if cerr != nil {
			if IsNotFound(cerr) {
				return nil, nil
			}
			return nil, cerr
		}
		if claim.Status.Sandbox == nil || claim.Status.Sandbox.Name == "" {
			return nil, nil
		}
		claimName = claim.Metadata.Name
		sb, err = b.client.GetSandbox(ctx, b.namespace, claim.Status.Sandbox.Name)
		if err != nil {
			if IsNotFound(err) {
				return nil, nil
			}
			return nil, err
		}
	}
	if err := ValidateSandboxSecurityWithRuntimeClass(sb, b.runtimeClass); err != nil {
		return nil, err
	}
	if claimName == "" {
		claimName = sb.Metadata.Annotations[AnnotationClaimName]
	}
	return &Machine{
		b:             b,
		name:          spec.Name,
		sandboxName:   sb.Metadata.Name,
		claimName:     claimName,
		podName:       resolvePodName(sb),
		containerName: b.resolveContainerName(sb),
		shareDir:      spec.Share,
		mounts:        slices.Clone(spec.Mounts),
		addrs:         b.forwardAddrs(spec.Forwards),
	}, nil
}

// List implements [machine.Lister], returning all Sandboxes in the backend's
// namespace. When SandboxClaims are enabled, metadata stamped on a SandboxClaim
// (machine name, job/worker labels) is merged onto its bound Sandbox.
func (b *Backend) List(ctx context.Context) ([]machine.Listed, error) {
	list, err := b.client.ListSandboxes(ctx, b.namespace)
	if err != nil {
		return nil, err
	}
	claimsBySandbox := map[string]*SandboxClaim{}
	if b.claimsEnabled() {
		if claims, cerr := b.client.ListSandboxClaims(ctx, b.namespace); cerr == nil {
			for i := range claims.Items {
				cl := &claims.Items[i]
				if cl.Status.Sandbox != nil && cl.Status.Sandbox.Name != "" {
					claimsBySandbox[cl.Status.Sandbox.Name] = cl
				}
			}
		} else if !IsNotFound(cerr) {
			return nil, cerr
		}
	}
	out := make([]machine.Listed, 0, len(list.Items))
	for i := range list.Items {
		sb := &list.Items[i]
		claim := claimsBySandbox[sb.Metadata.Name]
		name := sb.Metadata.Name
		if claim != nil {
			if orig := claim.Metadata.Annotations[AnnotationMachineName]; orig != "" {
				name = orig
			} else if claim.Metadata.Name != "" {
				name = claim.Metadata.Name
			}
		}
		if orig := sb.Metadata.Annotations[AnnotationMachineName]; orig != "" {
			name = orig
		}
		labels := make(map[string]string, len(sb.Metadata.Labels))
		if claim != nil {
			maps.Copy(labels, claim.Metadata.Labels)
		}
		maps.Copy(labels, sb.Metadata.Labels)
		if jobID := annotationValue(AnnotationJobID, sb, claim); jobID != "" {
			labels[machine.LabelJob] = jobID
		}
		if workerID := annotationValue(AnnotationWorkerID, sb, claim); workerID != "" {
			labels[machine.LabelWorker] = workerID
		}
		var created time.Time
		if sb.Metadata.CreationTimestamp != "" {
			if t, err := time.Parse(time.RFC3339Nano, sb.Metadata.CreationTimestamp); err == nil {
				created = t
			}
		}
		state := sandboxState(sb)
		out = append(out, machine.Listed{
			Name:    name,
			Labels:  labels,
			Created: created,
			State:   state,
		})
	}
	return out, nil
}

func annotationValue(key string, sb *Sandbox, claim *SandboxClaim) string {
	if sb != nil {
		if v := sb.Metadata.Annotations[key]; v != "" {
			return v
		}
	}
	if claim != nil {
		return claim.Metadata.Annotations[key]
	}
	return ""
}

func sandboxState(sb *Sandbox) string {
	if strings.EqualFold(sb.Spec.OperatingMode, OperatingModeSuspended) {
		return "stopped"
	}
	if sb.Spec.Replicas != nil && *sb.Spec.Replicas == 0 {
		return "stopped"
	}
	if status, _, _, found := readyCondition(sb.Status.Conditions); found && strings.EqualFold(status, "True") {
		return "running"
	}
	return "pending"
}

func (b *Backend) resolveContainerName(sb *Sandbox) string {
	if sb != nil && len(sb.Spec.PodTemplate.Spec.Containers) > 0 {
		for _, c := range sb.Spec.PodTemplate.Spec.Containers {
			if c.Name == b.containerName {
				return c.Name
			}
		}
		if sb.Spec.PodTemplate.Spec.Containers[0].Name != "" {
			return sb.Spec.PodTemplate.Spec.Containers[0].Name
		}
	}
	return b.containerName
}

func (b *Backend) forwardAddrs(forwards []machine.Forward) map[string]string {
	addrs := make(map[string]string, len(forwards)+len(b.forwarderAddrs))
	host := b.forwarderHost
	if host == "" {
		host = "127.0.0.1"
	}
	for _, f := range forwards {
		if override, ok := b.forwarderAddrs[f.Name]; ok {
			addrs[f.Name] = override
			continue
		}
		addrs[f.Name] = net.JoinHostPort(host, strconv.Itoa(f.GuestPort))
	}
	for name, addr := range b.forwarderAddrs {
		if _, exists := addrs[name]; !exists {
			addrs[name] = addr
		}
	}
	return addrs
}

func (b *Backend) buildMetadata(spec machine.Spec) (labels, annotations map[string]string) {
	labels = make(map[string]string, len(spec.Labels)+2)
	annotations = map[string]string{
		AnnotationMachineName: spec.Name,
	}
	for k, v := range spec.Labels {
		if !validK8sLabelKey(k) {
			continue
		}
		labels[k] = sanitizeK8sLabelValue(v)
	}
	if jobID, ok := spec.Labels[machine.LabelJob]; ok && jobID != "" {
		labels[machine.LabelJob] = sanitizeK8sLabelValue(jobID)
		annotations[AnnotationJobID] = jobID
	}
	workerID := spec.Labels[machine.LabelWorker]
	if workerID == "" {
		workerID = b.workerID
	}
	if workerID != "" {
		labels[machine.LabelWorker] = sanitizeK8sLabelValue(workerID)
		annotations[AnnotationWorkerID] = workerID
	}
	return labels, annotations
}

// Machine is a running Kubernetes gVisor Sandbox implementing [machine.Machine].
type Machine struct {
	b             *Backend
	name          string
	sandboxName   string
	claimName     string
	podName       string
	containerName string
	shareDir      string
	mounts        []machine.Mount
	addrs         map[string]string
}

// Name implements [machine.Machine].
func (m *Machine) Name() string { return m.name }

// SandboxName returns the Kubernetes Sandbox resource name backing this machine.
func (m *Machine) SandboxName() string { return m.sandboxName }

// PodName returns the Kubernetes Pod name targeted by exec.
func (m *Machine) PodName() string { return m.podName }

// PodIP queries the Kubernetes API for this sandbox pod's cluster-routable IP.
func (m *Machine) PodIP(ctx context.Context) (string, error) {
	if m == nil || m.b == nil || m.b.client == nil {
		return "", errors.New("k8s-sandbox: machine has no Kubernetes client")
	}
	return m.b.client.GetPodIP(ctx, m.b.namespace, m.podName)
}

// GuestAddr implements [machine.Machine], returning the host:port endpoint for
// forward inside the sandbox without injecting raw credentials.
func (m *Machine) GuestAddr(forward string) string { return m.addrs[forward] }

// Exec implements [machine.Machine] over the Kubernetes pod exec WebSocket API.
func (m *Machine) Exec(ctx context.Context, e machine.Exec) (int, error) {
	return m.b.client.Exec(ctx, m.b.namespace, m.podName, m.containerName, e)
}

// SyncAllToGuest copies every regular file in the job's host share directory
// into machine.GuestShare (/run/worker) and recursively streams each configured
// machine.Mount directory into its exact guest path inside the sandbox pod
// (applying chmod -R a-w when ReadOnly is true).
func (m *Machine) SyncAllToGuest(ctx context.Context) error {
	if m.shareDir != "" {
		entries, err := os.ReadDir(m.shareDir)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		for _, entry := range entries {
			if !entry.Type().IsRegular() {
				continue
			}
			if err := m.SyncShareToGuest(ctx, entry.Name()); err != nil {
				return err
			}
		}
	}
	for _, mnt := range m.mounts {
		if err := m.syncMountToGuest(ctx, mnt); err != nil {
			return err
		}
	}
	return nil
}

func validateMounts(mounts []machine.Mount) error {
	seen := make(map[string]struct{}, len(mounts))
	for _, mnt := range mounts {
		host := strings.TrimSpace(mnt.Host)
		guest := strings.TrimSpace(mnt.Guest)
		if mnt.CopyOnWrite {
			return fmt.Errorf("k8s-sandbox: CopyOnWrite mount %q is unsupported on k8s-sandbox backend", guest)
		}
		if host == "" || guest == "" {
			return errors.New("mount host and guest paths must be non-empty")
		}
		if strings.ContainsRune(host, 0) || strings.ContainsRune(guest, 0) {
			return fmt.Errorf("mount path contains NUL byte: host=%q guest=%q", host, guest)
		}
		if !strings.HasPrefix(guest, "/") {
			return fmt.Errorf("mount guest path %q must be absolute", guest)
		}
		for seg := range strings.SplitSeq(guest, "/") {
			if seg == ".." {
				return fmt.Errorf("mount guest path %q must not contain '..'", guest)
			}
		}
		cleanGuest := path.Clean(guest)
		if cleanGuest == "/" || cleanGuest == machine.GuestShare || strings.HasPrefix(cleanGuest, machine.GuestShare+"/") {
			return fmt.Errorf("mount guest path %q is reserved", guest)
		}
		if _, dup := seen[cleanGuest]; dup {
			return fmt.Errorf("duplicate mount guest path %q", cleanGuest)
		}
		seen[cleanGuest] = struct{}{}
	}
	return nil
}

func (m *Machine) syncMountToGuest(ctx context.Context, mnt machine.Mount) error {
	hostPath := strings.TrimSpace(mnt.Host)
	guestPath := path.Clean(strings.TrimSpace(mnt.Guest))
	info, err := os.Stat(hostPath)
	if err != nil {
		return fmt.Errorf("k8s-sandbox: stat mount host %q: %w", hostPath, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("k8s-sandbox: mount host %q must be a directory", hostPath)
	}
	archive, err := archiveMountDir(hostPath)
	if err != nil {
		return fmt.Errorf("k8s-sandbox: archive mount %q: %w", hostPath, err)
	}
	script := `set -e; mkdir -p -- "$1" && tar -xf - -C "$1"`
	if mnt.ReadOnly {
		script = `set -e; mkdir -p -- "$1" && tar -xf - -C "$1" && chmod -R a-w -- "$1"`
	}
	var stderr bytes.Buffer
	code, err := m.Exec(ctx, machine.Exec{
		Argv:   []string{"sh", "-c", script, "sh", guestPath},
		Stdin:  bytes.NewReader(archive),
		Stdout: io.Discard,
		Stderr: &stderr,
	})
	if err != nil {
		return fmt.Errorf("k8s-sandbox: sync mount %q -> %q: %w", hostPath, guestPath, err)
	}
	if code != 0 {
		return fmt.Errorf("k8s-sandbox: sync mount %q -> %q exited %d: %s", hostPath, guestPath, code, strings.TrimSpace(stderr.String()))
	}
	return nil
}

const (
	maxSyncFromGuestBytes       int64 = 512 << 20
	maxSyncFromGuestEntries           = 50000
	maxSyncFromGuestTrailingPad int64 = 1 << 20
)

// SyncMountFromGuest streams guestPath out of the sandbox pod via tar-over-exec
// and replaces hostDir's contents atomically (confined against path traversal,
// symlinks, entry floods, and byte overflow) so checkpointing captures live
// sandbox edits.
func (m *Machine) SyncMountFromGuest(ctx context.Context, hostDir, guestPath string) error {
	cleanHost := filepath.Clean(strings.TrimSpace(hostDir))
	cleanGuest := path.Clean(strings.TrimSpace(guestPath))
	if cleanHost == "" || cleanHost == "." || cleanHost == "/" ||
		cleanGuest == "" || !strings.HasPrefix(cleanGuest, "/") ||
		cleanGuest == "/" || cleanGuest == machine.GuestShare || strings.HasPrefix(cleanGuest, machine.GuestShare+"/") ||
		strings.Contains(guestPath, "..") || strings.ContainsRune(guestPath, 0) {
		return fmt.Errorf("k8s-sandbox: invalid mount sync paths host=%q guest=%q", hostDir, guestPath)
	}
	if info, lerr := os.Lstat(cleanHost); lerr == nil && info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("k8s-sandbox: refusing to sync into symlink host path %q", cleanHost)
	}
	if err := os.MkdirAll(filepath.Dir(cleanHost), 0o700); err != nil {
		return fmt.Errorf("k8s-sandbox: prepare host parent dir: %w", err)
	}
	stageDir, err := os.MkdirTemp(filepath.Dir(cleanHost), ".k8s-sync-*")
	if err != nil {
		return fmt.Errorf("k8s-sandbox: create staging dir: %w", err)
	}
	cleanupStage := true
	defer func() {
		if cleanupStage {
			_ = os.RemoveAll(stageDir)
		}
	}()

	pr, pw := io.Pipe()
	extractErrCh := make(chan error, 1)
	go func() {
		var err error
		defer func() {
			if rec := recover(); rec != nil {
				err = fmt.Errorf("k8s-sandbox: tar extractor panic: %v", rec)
			}
			_ = pr.CloseWithError(err)
			extractErrCh <- err
		}()
		err = extractGuestTarConfined(stageDir, pr, maxSyncFromGuestBytes)
		if err == nil {
			// Drain bounded GNU tar trailing zero-padding blocks after the tar EOF
			// marker so the pod exec writer never hits a closed-pipe write error.
			_, _ = io.Copy(io.Discard, io.LimitReader(pr, maxSyncFromGuestTrailingPad))
		}
	}()

	var stderr bytes.Buffer
	code, execErr := m.Exec(ctx, machine.Exec{
		Argv:   []string{"sh", "-c", `set -e; test -d "$1" && tar -cf - -C "$1" .`, "sh", cleanGuest},
		Stdout: pw,
		Stderr: &stderr,
	})
	_ = pw.Close()
	extractErr := <-extractErrCh

	if execErr != nil {
		return fmt.Errorf("k8s-sandbox: sync mount %q -> %q: %w", cleanGuest, cleanHost, execErr)
	}
	if code != 0 {
		return fmt.Errorf("k8s-sandbox: sync mount %q -> %q exited %d: %s", cleanGuest, cleanHost, code, strings.TrimSpace(stderr.String()))
	}
	if extractErr != nil {
		return fmt.Errorf("k8s-sandbox: extract mount %q -> %q: %w", cleanGuest, cleanHost, extractErr)
	}

	if err := replaceDirContents(cleanHost, stageDir); err != nil {
		return fmt.Errorf("k8s-sandbox: commit synced mount %q: %w", cleanHost, err)
	}
	cleanupStage = false
	return nil
}

func extractGuestTarConfined(targetDir string, r io.Reader, maxBytes int64) error {
	if maxBytes <= 0 {
		maxBytes = maxSyncFromGuestBytes
	}
	root, err := os.OpenRoot(targetDir)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()

	tr := tar.NewReader(r)
	var totalBytes int64
	entries := 0
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		entries++
		if entries > maxSyncFromGuestEntries {
			return fmt.Errorf("synced workspace exceeds entry limit (%d)", maxSyncFromGuestEntries)
		}
		rawName := strings.TrimPrefix(hdr.Name, "./")
		if rawName == "" || rawName == "." {
			continue
		}
		if hdr.Typeflag == tar.TypeSymlink || hdr.Typeflag == tar.TypeLink {
			// Skip symlinks inside guest workspaces rather than persisting links on host.
			continue
		}
		if strings.ContainsRune(rawName, 0) || strings.Contains(rawName, `\`) || strings.HasPrefix(rawName, "/") {
			return fmt.Errorf("unsafe tar path %q", hdr.Name)
		}
		cleanRel := path.Clean(rawName)
		if cleanRel == "." || cleanRel == ".." || strings.HasPrefix(cleanRel, "../") {
			return fmt.Errorf("tar path %q escapes target", hdr.Name)
		}
		if hdr.Typeflag == tar.TypeDir {
			if err := mkdirAllRoot(root, cleanRel, 0o700); err != nil {
				return err
			}
			continue
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		if dir := path.Dir(cleanRel); dir != "." && dir != "" {
			if err := mkdirAllRoot(root, dir, 0o700); err != nil {
				return err
			}
		}
		limit := maxBytes - totalBytes
		if limit < 0 {
			return fmt.Errorf("synced workspace exceeds limit %d bytes", maxBytes)
		}
		perm := os.FileMode(0o600)
		if hdr.Mode&0o111 != 0 {
			perm = 0o700
		}
		f, err := root.OpenFile(cleanRel, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
		if err != nil {
			return err
		}
		n, err := io.Copy(f, io.LimitReader(tr, limit+1))
		cerr := f.Close()
		if err != nil {
			return err
		}
		if cerr != nil {
			return cerr
		}
		totalBytes += n
		if totalBytes > maxBytes {
			return fmt.Errorf("synced workspace exceeds limit %d bytes", maxBytes)
		}
	}
}

func mkdirAllRoot(root *os.Root, relDir string, perm os.FileMode) error {
	cleaned := path.Clean(relDir)
	if cleaned == "." || cleaned == "" {
		return nil
	}
	cur := ""
	for part := range strings.SplitSeq(cleaned, "/") {
		if part == "" || part == "." {
			continue
		}
		if cur == "" {
			cur = part
		} else {
			cur = cur + "/" + part
		}
		if err := root.Mkdir(cur, perm); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
	}
	return nil
}

func replaceDirContents(dstDir, stageDir string) error {
	// Atomic sibling swap with rollback when dstDir exists, falling back to
	// direct rename if dstDir does not exist yet.
	if _, err := os.Lstat(dstDir); errors.Is(err, os.ErrNotExist) {
		return os.Rename(stageDir, dstDir)
	} else if err != nil {
		return err
	}
	backupDir := dstDir + ".k8s-sync-old-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	if err := os.Rename(dstDir, backupDir); err != nil {
		return err
	}
	if err := os.Rename(stageDir, dstDir); err != nil {
		_ = os.Rename(backupDir, dstDir)
		return err
	}
	_ = os.RemoveAll(backupDir)
	return nil
}

func archiveMountDir(root string) ([]byte, error) {
	realRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		realRoot = filepath.Clean(root)
	}
	dirRoot, err := os.OpenRoot(realRoot)
	if err != nil {
		return nil, err
	}
	defer func() { _ = dirRoot.Close() }()

	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	err = filepath.WalkDir(realRoot, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(realRoot, p)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		relSlash := filepath.ToSlash(rel)
		if d.Type()&os.ModeSymlink != 0 {
			target, err := os.Readlink(p)
			if err != nil {
				return err
			}
			if err := validateMountSymlinkHops(realRoot, p, relSlash); err != nil {
				return err
			}
			hdr := &tar.Header{
				Name:     relSlash,
				Mode:     0o777,
				Typeflag: tar.TypeSymlink,
				Linkname: target,
			}
			return tw.WriteHeader(hdr)
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if d.IsDir() {
			hdr := &tar.Header{
				Name:     relSlash + "/",
				Mode:     int64(info.Mode().Perm()),
				Typeflag: tar.TypeDir,
				ModTime:  info.ModTime(),
			}
			return tw.WriteHeader(hdr)
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		hdr := &tar.Header{
			Name:     relSlash,
			Mode:     int64(info.Mode().Perm()),
			Size:     info.Size(),
			Typeflag: tar.TypeReg,
			ModTime:  info.ModTime(),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		f, err := dirRoot.Open(rel)
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(tw, f)
		closeErr := f.Close()
		if copyErr != nil {
			return copyErr
		}
		return closeErr
	})
	if err != nil {
		_ = tw.Close()
		return nil, err
	}
	if err := tw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

const maxMountSymlinkHops = 40

// validateMountSymlinkHops rejects host-absolute symlinks fail-closed and
// iteratively chases relative symlink hops against realRoot with cycle and
// max-hop guards so 1-hop and multi-hop dangling escapes cannot slip through.
func validateMountSymlinkHops(realRoot, startPath, relLabel string) error {
	cur := filepath.Clean(startPath)
	seen := map[string]struct{}{cur: {}}
	for range maxMountSymlinkHops {
		target, err := os.Readlink(cur)
		if err != nil {
			return fmt.Errorf("symlink %q: %w", relLabel, err)
		}
		if filepath.IsAbs(target) {
			return fmt.Errorf("absolute symlink %q -> %q refused inside mount root", relLabel, target)
		}
		next := filepath.Clean(filepath.Join(filepath.Dir(cur), target))
		if evalParent, perr := filepath.EvalSymlinks(filepath.Dir(next)); perr == nil {
			next = filepath.Join(evalParent, filepath.Base(next))
		}
		within, rerr := filepath.Rel(realRoot, next)
		if rerr != nil || within == ".." || strings.HasPrefix(within, ".."+string(filepath.Separator)) {
			return fmt.Errorf("symlink %q escapes mount root", relLabel)
		}
		info, lerr := os.Lstat(next)
		if lerr != nil {
			if errors.Is(lerr, os.ErrNotExist) {
				// Dangling endpoint stays strictly inside realRoot.
				return nil
			}
			return fmt.Errorf("symlink %q: %w", relLabel, lerr)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			if _, dup := seen[next]; dup {
				return fmt.Errorf("symlink %q: symlink cycle detected", relLabel)
			}
			seen[next] = struct{}{}
			cur = next
			continue
		}
		realFinal, evalErr := filepath.EvalSymlinks(next)
		if evalErr != nil {
			return fmt.Errorf("symlink %q: %w", relLabel, evalErr)
		}
		withinFinal, rerr := filepath.Rel(realRoot, realFinal)
		if rerr != nil || withinFinal == ".." || strings.HasPrefix(withinFinal, ".."+string(filepath.Separator)) {
			return fmt.Errorf("symlink %q escapes mount root", relLabel)
		}
		return nil
	}
	return fmt.Errorf("symlink %q: too many symlink hops", relLabel)
}

// SyncShareToGuest copies a single file from the host share directory to
// /run/worker/<name> inside the sandbox pod via Kubernetes exec.
func (m *Machine) SyncShareToGuest(ctx context.Context, name string) error {
	if m.shareDir == "" {
		return errors.New("k8s-sandbox: machine has no share directory configured")
	}
	if err := validateShareFileName(name); err != nil {
		return err
	}
	hostPath := filepath.Join(m.shareDir, name)
	f, err := os.Open(hostPath) // #nosec G304 -- validated filename inside job share directory
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("k8s-sandbox: share path %q is not a regular file", name)
	}
	guestPath := machine.GuestShare + "/" + name
	var stderr bytes.Buffer
	code, err := m.Exec(ctx, machine.Exec{
		Argv:   []string{"sh", "-c", `mkdir -p -- "$1" && cat > "$2"`, "sh", machine.GuestShare, guestPath},
		Stdin:  f,
		Stdout: io.Discard,
		Stderr: &stderr,
	})
	if err != nil {
		return err
	}
	if code != 0 {
		return fmt.Errorf("k8s-sandbox: copy %s to %s exited %d: %s", name, guestPath, code, strings.TrimSpace(stderr.String()))
	}
	return nil
}

// SyncShareFromGuest copies /run/worker/<name> from the sandbox pod back into
// the host share directory atomically via Kubernetes exec.
func (m *Machine) SyncShareFromGuest(ctx context.Context, name string) error {
	if m.shareDir == "" {
		return errors.New("k8s-sandbox: machine has no share directory configured")
	}
	if err := validateShareFileName(name); err != nil {
		return err
	}
	if err := os.MkdirAll(m.shareDir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(m.shareDir, ".k8s-share-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	guestPath := machine.GuestShare + "/" + name
	var stderr bytes.Buffer
	code, err := m.Exec(ctx, machine.Exec{
		Argv:   []string{"sh", "-c", `test -f "$1" || exit 3; exec cat -- "$1"`, "sh", guestPath},
		Stdout: tmp,
		Stderr: &stderr,
	})
	if err != nil {
		return err
	}
	if code == 3 {
		return fmt.Errorf("k8s-sandbox: %s: %w", guestPath, os.ErrNotExist)
	}
	if code != 0 {
		return fmt.Errorf("k8s-sandbox: copy %s from pod exited %d: %s", guestPath, code, strings.TrimSpace(stderr.String()))
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmpPath, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, filepath.Join(m.shareDir, name)); err != nil {
		return err
	}
	cleanupTmp = false
	return nil
}

func validateShareFileName(name string) error {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, `/\`) || strings.ContainsRune(name, 0) {
		return fmt.Errorf("k8s-sandbox: invalid share file name %q", name)
	}
	return nil
}

// Stop implements [machine.Machine], suspending the Sandbox via spec.operatingMode=Suspended.
// Stopping an already-deleted Sandbox is idempotent and returns nil.
func (m *Machine) Stop(ctx context.Context) error {
	if err := m.b.client.PatchSandboxOperatingMode(ctx, m.b.namespace, m.sandboxName, OperatingModeSuspended); err != nil {
		if IsNotFound(err) {
			return nil
		}
		return err
	}
	return nil
}

// Delete implements [machine.Machine], deleting the SandboxClaim (if any) and
// Sandbox. Deleting an already-deleted Sandbox is idempotent and returns nil.
func (m *Machine) Delete(ctx context.Context) error {
	var errs []error
	if m.claimName != "" {
		if err := m.b.client.DeleteSandboxClaim(ctx, m.b.namespace, m.claimName); err != nil && !IsNotFound(err) {
			errs = append(errs, err)
		}
	}
	if err := m.b.client.DeleteSandbox(ctx, m.b.namespace, m.sandboxName); err != nil && !IsNotFound(err) {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

var (
	dns1123LabelPattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
	k8sLabelNamePattern = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9_.-]{0,61}[A-Za-z0-9])?$`)
	k8sLabelValPattern  = regexp.MustCompile(`^([A-Za-z0-9]([A-Za-z0-9_.-]{0,61}[A-Za-z0-9])?)?$`)
)

// sanitizeK8sName converts a machine name into a valid RFC 1123 DNS label
// (lowercase alphanumeric and '-', max 63 chars), appending a short hash when
// normalization alters or truncates the name so distinct names never collide.
func sanitizeK8sName(name string) string {
	if dns1123LabelPattern.MatchString(name) {
		return name
	}
	var b strings.Builder
	prevDash := false
	for _, r := range strings.ToLower(name) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'):
			b.WriteRune(r)
			prevDash = false
		default:
			if !prevDash && b.Len() > 0 {
				b.WriteByte('-')
				prevDash = true
			}
		}
	}
	clean := strings.Trim(b.String(), "-")
	sum := sha256.Sum256([]byte(name))
	hash := hex.EncodeToString(sum[:])[:8]
	maxPrefix := 63 - 1 - len(hash)
	if len(clean) > maxPrefix {
		clean = strings.TrimRight(clean[:maxPrefix], "-")
	}
	if clean == "" {
		return "sb-" + hash
	}
	return clean + "-" + hash
}

func validK8sLabelKey(k string) bool {
	if k == "" {
		return false
	}
	prefix, name, hasPrefix := strings.Cut(k, "/")
	if !hasPrefix {
		return k8sLabelNamePattern.MatchString(k)
	}
	if len(prefix) == 0 || len(prefix) > 253 {
		return false
	}
	for part := range strings.SplitSeq(prefix, ".") {
		if !dns1123LabelPattern.MatchString(part) {
			return false
		}
	}
	return k8sLabelNamePattern.MatchString(name)
}

func sanitizeK8sLabelValue(v string) string {
	if k8sLabelValPattern.MatchString(v) {
		return v
	}
	var b strings.Builder
	for _, r := range v {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.':
			b.WriteRune(r)
		default:
			b.WriteByte('-')
		}
	}
	clean := strings.Trim(b.String(), "-_.")
	sum := sha256.Sum256([]byte(v))
	hash := hex.EncodeToString(sum[:])[:8]
	maxPrefix := 63 - 1 - len(hash)
	if len(clean) > maxPrefix {
		clean = strings.TrimRight(clean[:maxPrefix], "-_.")
	}
	if clean == "" {
		return hash
	}
	return clean + "-" + hash
}
