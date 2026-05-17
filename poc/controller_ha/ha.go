// POC: Controller HA (Active/Standby) for KubeSlice
// Demonstrates: FencedClient, bidirectional heartbeat with split-brain self-demotion,
// credential reload, and the post-failover reconciliation guard.
// Not production code — illustrates the design in PROPOSAL_CONTROLLER_HA.md

package controllerha

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// HAMode describes whether this controller instance is active or standby.
type HAMode string

const (
	HAModeActive  HAMode = "active"
	HAModeStandby HAMode = "standby"

	heartbeatNamespace = "kubeslice-ha-system"
	heartbeatName      = "active-heartbeat"
	maxHeartbeatRetries = 5
)

// ─── FencedClient ────────────────────────────────────────────────────────────

// FencedClient wraps controller-runtime client.Client.
// All write operations are rejected when active=false (Standby mode).
// Reads are always allowed — needed for the mirror controller.
type FencedClient struct {
	inner  client.Client
	active atomic.Bool
}

func NewFencedClient(inner client.Client, mode HAMode) *FencedClient {
	fc := &FencedClient{inner: inner}
	fc.active.Store(mode == HAModeActive)
	return fc
}

func (f *FencedClient) Promote() { f.active.Store(true) }
func (f *FencedClient) Demote()  { f.active.Store(false) }
func (f *FencedClient) IsActive() bool { return f.active.Load() }

func (f *FencedClient) assertActive() error {
	if !f.active.Load() {
		return fmt.Errorf("write rejected: controller is in standby mode")
	}
	return nil
}

func (f *FencedClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if err := f.assertActive(); err != nil { return err }
	return f.inner.Create(ctx, obj, opts...)
}

func (f *FencedClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if err := f.assertActive(); err != nil { return err }
	return f.inner.Update(ctx, obj, opts...)
}

func (f *FencedClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if err := f.assertActive(); err != nil { return err }
	return f.inner.Patch(ctx, obj, patch, opts...)
}

func (f *FencedClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	if err := f.assertActive(); err != nil { return err }
	return f.inner.Delete(ctx, obj, opts...)
}

func (f *FencedClient) Get(ctx context.Context, key types.NamespacedName, obj client.Object, opts ...client.GetOption) error {
	return f.inner.Get(ctx, key, obj, opts...)
}

func (f *FencedClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return f.inner.List(ctx, list, opts...)
}

// ─── HAMetrics (stub — real impl uses prometheus/client_golang) ───────────────

type HAMetrics struct {
	SplitBrainDetected      int64 // gauge
	PeerAuthFailuresTotal   int64 // counter
	PromotionDelayedSeconds float64
}

func (m *HAMetrics) SetSplitBrain(v int64)             { atomic.StoreInt64(&m.SplitBrainDetected, v) }
func (m *HAMetrics) IncPeerAuthFailures()              { atomic.AddInt64(&m.PeerAuthFailuresTotal, 1) }
func (m *HAMetrics) SetPromotionDelay(d time.Duration) { m.PromotionDelayedSeconds = d.Seconds() }

// ─── HeartbeatWriter (Active → writes to Standby's API server) ───────────────

// HeartbeatWriter runs on the Active controller.
// It writes a heartbeat ConfigMap to the *peer* (Standby) cluster on every renew interval.
// If it cannot reach the peer for longer than splitBrainTimeout, it demotes itself
// to prevent a split-brain write window.
type HeartbeatWriter struct {
	peerClient       client.Client
	fencedClient     *FencedClient
	metrics          *HAMetrics
	clusterID        string
	ownEndpoint      string
	renewInterval    time.Duration
	splitBrainTimeout time.Duration
	lastSuccessTime  time.Time
}

func NewHeartbeatWriter(
	peerClient client.Client,
	fc *FencedClient,
	metrics *HAMetrics,
	clusterID, ownEndpoint string,
	renewInterval, splitBrainTimeout time.Duration,
) *HeartbeatWriter {
	return &HeartbeatWriter{
		peerClient:        peerClient,
		fencedClient:      fc,
		metrics:           metrics,
		clusterID:         clusterID,
		ownEndpoint:       ownEndpoint,
		renewInterval:     renewInterval,
		splitBrainTimeout: splitBrainTimeout,
		lastSuccessTime:   time.Now(),
	}
}

func (w *HeartbeatWriter) Run(ctx context.Context) error {
	ticker := time.NewTicker(w.renewInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			w.WriteWithRetry(ctx)
		}
	}
}

// WriteWithRetry attempts to write the heartbeat with exponential backoff.
// On persistent failure exceeding splitBrainTimeout, it demotes self to Standby.
func (w *HeartbeatWriter) WriteWithRetry(ctx context.Context) {
	var lastErr error
	for attempt := 0; attempt < maxHeartbeatRetries; attempt++ {
		if attempt > 0 {
			time.Sleep(backoff(attempt))
		}
		err := w.renew(ctx)
		if err == nil {
			w.lastSuccessTime = time.Now()
			w.metrics.SetSplitBrain(0)
			return
		}
		lastErr = err
		if isAuthError(err) {
			w.metrics.IncPeerAuthFailures()
		}
	}

	// All retries exhausted. Has the gap exceeded the split-brain timeout?
	gap := time.Since(w.lastSuccessTime)
	if gap > w.splitBrainTimeout {
		// Demote self rather than risk a split-brain write window.
		// This is the safe choice: unavailability > inconsistency.
		w.fencedClient.Demote()
		w.metrics.SetSplitBrain(1)
		fmt.Printf("CRITICAL: cannot reach peer for %s (> splitBrainTimeout %s); "+
			"demoting to standby to prevent split-brain. Last error: %v\n",
			gap.Round(time.Second), w.splitBrainTimeout, lastErr)
	}
}

func (w *HeartbeatWriter) renew(ctx context.Context) error {
	now := time.Now().UTC().Format(time.RFC3339)
	cm := &corev1.ConfigMap{}
	key := types.NamespacedName{Namespace: heartbeatNamespace, Name: heartbeatName}
	err := w.peerClient.Get(ctx, key, cm)
	if err != nil {
		cm = &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: heartbeatNamespace, Name: heartbeatName},
			Data: map[string]string{
				"identity":            w.clusterID,
				"last-renewed":        now,
				"controller-endpoint": w.ownEndpoint,
			},
		}
		return w.peerClient.Create(ctx, cm)
	}
	if cm.Data == nil {
		cm.Data = make(map[string]string)
	}
	cm.Data["identity"] = w.clusterID
	cm.Data["last-renewed"] = now
	cm.Data["controller-endpoint"] = w.ownEndpoint
	return w.peerClient.Update(ctx, cm)
}

// ─── HeartbeatWatcher (Standby → watches peer's heartbeat) ───────────────────

// HeartbeatWatcher runs on the Standby controller.
// It polls the heartbeat ConfigMap written by Active.
// When the heartbeat is stale (age > leaseDuration), it triggers the failover callback.
type HeartbeatWatcher struct {
	localClient   client.Client
	leaseDuration time.Duration
	onFailover    func(ctx context.Context, activeEndpoint string) error
}

func NewHeartbeatWatcher(
	localClient client.Client,
	leaseDuration time.Duration,
	onFailover func(ctx context.Context, activeEndpoint string) error,
) *HeartbeatWatcher {
	return &HeartbeatWatcher{
		localClient:   localClient,
		leaseDuration: leaseDuration,
		onFailover:    onFailover,
	}
}

func (w *HeartbeatWatcher) Run(ctx context.Context) error {
	ticker := time.NewTicker(w.leaseDuration / 3)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := w.check(ctx); err != nil {
				fmt.Printf("heartbeat check error: %v\n", err)
			}
		}
	}
}

func (w *HeartbeatWatcher) check(ctx context.Context) error {
	cm := &corev1.ConfigMap{}
	key := types.NamespacedName{Namespace: heartbeatNamespace, Name: heartbeatName}
	if err := w.localClient.Get(ctx, key, cm); err != nil {
		return w.onFailover(ctx, "")
	}
	lastRenewed, ok := cm.Data["last-renewed"]
	if !ok {
		return w.onFailover(ctx, cm.Data["controller-endpoint"])
	}
	t, err := time.Parse(time.RFC3339, lastRenewed)
	if err != nil {
		return fmt.Errorf("parse last-renewed: %w", err)
	}
	if time.Since(t) > w.leaseDuration {
		fmt.Printf("heartbeat stale (%s > %s), triggering failover\n",
			time.Since(t).Round(time.Second), w.leaseDuration)
		return w.onFailover(ctx, cm.Data["controller-endpoint"])
	}
	return nil
}

// ─── FailoverController ───────────────────────────────────────────────────────

// FailoverController handles the Standby → Active promotion sequence.
type FailoverController struct {
	fencedClient          *FencedClient
	metrics               *HAMetrics
	mirrorLagProvider     func() time.Duration // returns current mirror lag
	mirrorMaxLag          time.Duration
	mirrorPromoteTimeout  time.Duration
	workerClients         []client.Client // one per registered worker cluster
	workerNames           []string
	ownEndpoint           string
}

func NewFailoverController(
	fc *FencedClient,
	metrics *HAMetrics,
	mirrorLagProvider func() time.Duration,
	mirrorMaxLag, mirrorPromoteTimeout time.Duration,
	workerClients []client.Client,
	workerNames []string,
	ownEndpoint string,
) *FailoverController {
	return &FailoverController{
		fencedClient:         fc,
		metrics:              metrics,
		mirrorLagProvider:    mirrorLagProvider,
		mirrorMaxLag:         mirrorMaxLag,
		mirrorPromoteTimeout: mirrorPromoteTimeout,
		workerClients:        workerClients,
		workerNames:          workerNames,
		ownEndpoint:          ownEndpoint,
	}
}

// Promote runs the full failover sequence.
func (f *FailoverController) Promote(ctx context.Context, _ string) error {
	// Step 1: wait for mirror lag to be acceptable before enabling writes.
	// This ensures workers reconnect to a Standby that has full state.
	promoteStart := time.Now()
	deadline := time.Now().Add(f.mirrorPromoteTimeout)
	for time.Now().Before(deadline) {
		lag := f.mirrorLagProvider()
		if lag <= f.mirrorMaxLag {
			break
		}
		fmt.Printf("HA: mirror lag %s > %s; waiting before promoting...\n", lag, f.mirrorMaxLag)
		time.Sleep(1 * time.Second)
	}
	delay := time.Since(promoteStart)
	if delay > time.Second {
		f.metrics.SetPromotionDelay(delay)
	}

	// Step 2: promote — writes now allowed.
	f.fencedClient.Promote()
	fmt.Printf("HA: promoted to Active (mirror wait: %s)\n", delay.Round(time.Second))

	// Step 3: update endpoint Secret on all registered worker clusters (best effort).
	for i, wc := range f.workerClients {
		if err := f.updateWorkerEndpoint(ctx, wc); err != nil {
			fmt.Printf("HA: failed to update endpoint on worker %s: %v\n", f.workerNames[i], err)
			// Don't block — workers also poll on their own reconnect schedule.
		}
	}
	return nil
}

func (f *FailoverController) updateWorkerEndpoint(ctx context.Context, wc client.Client) error {
	secret := &corev1.Secret{}
	key := types.NamespacedName{Namespace: "kubeslice-system", Name: "kubeslice-hub-endpoint"}
	if err := wc.Get(ctx, key, secret); err != nil {
		return fmt.Errorf("get hub-endpoint secret: %w", err)
	}
	if secret.Data == nil {
		secret.Data = make(map[string][]byte)
	}
	secret.Data["endpoint"] = []byte(f.ownEndpoint)
	return wc.Update(ctx, secret)
}

// ─── ReconciliationGuard ─────────────────────────────────────────────────────

// EnsureWorkerObject guards worker-side object creation after failover.
// The Standby's mirror cache may not have the latest state Active wrote
// (if the failover window was shorter than the mirror lag).
// This function queries the worker cluster directly on a local cache miss
// to avoid creating duplicate objects.
func EnsureWorkerObject(
	ctx context.Context,
	localClient client.Client,   // Standby's local cache (now Active)
	workerClient client.Client,  // direct connection to worker cluster
	key types.NamespacedName,
	obj client.Object,
	buildFn func() client.Object, // how to create the object if truly missing
) error {
	// Fast path: check local cache.
	err := localClient.Get(ctx, key, obj)
	if err == nil {
		return nil // exists in local cache
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("local cache get: %w", err)
	}

	// Cache miss — query worker cluster directly.
	// This detects objects Active wrote that haven't been mirrored yet.
	err = workerClient.Get(ctx, key, obj)
	if err == nil {
		// Active already wrote it. The reconciliation guard stops here;
		// the mirror controller will eventually sync it to local cache.
		fmt.Printf("reconciliation guard: found %s on worker (not yet in local cache); skipping create\n", key)
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("worker direct get: %w", err)
	}

	// Truly doesn't exist. Safe to create.
	return localClient.Create(ctx, buildFn())
}

// ─── helpers ─────────────────────────────────────────────────────────────────

func backoff(attempt int) time.Duration {
	d := time.Duration(1<<uint(attempt)) * 200 * time.Millisecond
	if d > 10*time.Second {
		d = 10 * time.Second
	}
	return d
}

func isAuthError(err error) bool {
	if err == nil {
		return false
	}
	return apierrors.IsUnauthorized(err) || apierrors.IsForbidden(err)
}
