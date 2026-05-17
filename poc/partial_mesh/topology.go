// POC: Partial Mesh Topology for KubeSlice
// Demonstrates the core edge-computation and CRD-change approach.
// Not production code — illustrates the design described in PROPOSAL_PARTIAL_MESH.md

package partialmesh

import (
	"context"
	"fmt"
	"strings"

	workerv1alpha1 "github.com/kubeslice/kubeslice-controller/apis/worker/v1alpha1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// TopologyMode defines which connectivity pattern the slice uses.
type TopologyMode string

const (
	TopologyModeFullMesh    TopologyMode = "FullMesh"
	TopologyModeHubAndSpoke TopologyMode = "HubAndSpoke"
)

// TopologyConfig is the new optional field on SliceConfigSpec.
// When nil, behavior is identical to existing full-mesh (backward compatible).
type TopologyConfig struct {
	Mode TopologyMode `json:"mode"`
	Hubs []string     `json:"hubs"`
	// Spokes is optional. If empty, all non-hub clusters become spokes.
	Spokes []string `json:"spokes,omitempty"`
}

// EdgePair represents a desired bidirectional gateway between two clusters.
type EdgePair struct {
	Source      string
	Destination string
}

func (e EdgePair) Key() string {
	return fmt.Sprintf("%s:%s", e.Source, e.Destination)
}

// computeDesiredEdges returns the set of gateway pairs the topology requires.
// This replaces the hardcoded i/j+1 nested loop in createMinimumGatewaysIfNotExists.
func computeDesiredEdges(topology *TopologyConfig, allClusters []string) []EdgePair {
	if topology == nil || topology.Mode == TopologyModeFullMesh {
		return fullMeshEdges(allClusters)
	}

	if topology.Mode == TopologyModeHubAndSpoke {
		return hubAndSpokeEdges(topology, allClusters)
	}

	// unknown mode: fall back to full mesh (defensive)
	return fullMeshEdges(allClusters)
}

func fullMeshEdges(clusters []string) []EdgePair {
	var edges []EdgePair
	for i := 0; i < len(clusters); i++ {
		for j := i + 1; j < len(clusters); j++ {
			edges = append(edges, EdgePair{clusters[i], clusters[j]})
		}
	}
	return edges
}

func hubAndSpokeEdges(topology *TopologyConfig, allClusters []string) []EdgePair {
	hubSet := sets.NewString(topology.Hubs...)

	spokes := topology.Spokes
	if len(spokes) == 0 {
		// auto-derive: non-hub clusters become spokes
		for _, c := range allClusters {
			if !hubSet.Has(c) {
				spokes = append(spokes, c)
			}
		}
	}

	var edges []EdgePair

	// every hub connects to every spoke
	for _, hub := range topology.Hubs {
		for _, spoke := range spokes {
			edges = append(edges, EdgePair{hub, spoke})
		}
	}

	// hub-to-hub edges (for multi-hub HA setups)
	for i := 0; i < len(topology.Hubs); i++ {
		for j := i + 1; j < len(topology.Hubs); j++ {
			edges = append(edges, EdgePair{topology.Hubs[i], topology.Hubs[j]})
		}
	}

	return edges
}

// desiredEdgeSet converts []EdgePair to a lookup map for O(1) membership tests.
func desiredEdgeSet(edges []EdgePair) sets.String {
	s := sets.NewString()
	for _, e := range edges {
		s.Insert(e.Key())
		// both directions are the same bidirectional pair
		s.Insert(fmt.Sprintf("%s:%s", e.Destination, e.Source))
	}
	return s
}

// GatewayReconciler mirrors the shape of WorkerSliceGatewayService to show how
// createMinimumGatewaysIfNotExists changes when topology-awareness is added.
type GatewayReconciler struct {
	client    client.Client
	namespace string
}

func (r *GatewayReconciler) ReconcileGateways(
	ctx context.Context,
	sliceName string,
	clusters []string,
	topology *TopologyConfig,
) error {
	desired := computeDesiredEdges(topology, clusters)
	desiredSet := desiredEdgeSet(desired)

	// create gateways for all desired edges (idempotent)
	for _, edge := range desired {
		if err := r.ensureGatewayPair(ctx, sliceName, edge.Source, edge.Destination); err != nil {
			return fmt.Errorf("ensure gateway %s: %w", edge.Key(), err)
		}
	}

	// clean up gateways for edges no longer in the desired set
	return r.cleanupObsoleteGateways(ctx, sliceName, desiredSet)
}

// ensureGatewayPair creates a WorkerSliceGateway pair (server + client) if either is absent.
// Mirrors createMinimumGateWayPairIfNotExists, minus cert generation and metrics.
func (r *GatewayReconciler) ensureGatewayPair(ctx context.Context, slice, src, dst string) error {
	serverName := fmt.Sprintf("%s-%s-%s", slice, src, dst)
	clientName := fmt.Sprintf("%s-%s-%s", slice, dst, src)

	serverExists, err := r.gatewayExists(ctx, serverName)
	if err != nil {
		return err
	}
	clientExists, err := r.gatewayExists(ctx, clientName)
	if err != nil {
		return err
	}
	if serverExists && clientExists {
		return nil
	}

	ownerLabels := map[string]string{
		"original-slice-name": slice,
		"kubeslice-manager":   "controller",
	}

	if !serverExists {
		gw := r.buildGateway(serverName, slice, src, dst, "Server", ownerLabels)
		if err := r.client.Create(ctx, gw); err != nil && !errors.IsAlreadyExists(err) {
			return fmt.Errorf("create server gateway %s: %w", serverName, err)
		}
	}
	if !clientExists {
		gw := r.buildGateway(clientName, slice, dst, src, "Client", ownerLabels)
		if err := r.client.Create(ctx, gw); err != nil && !errors.IsAlreadyExists(err) {
			return fmt.Errorf("create client gateway %s: %w", clientName, err)
		}
	}
	return nil
}

func (r *GatewayReconciler) gatewayExists(ctx context.Context, name string) (bool, error) {
	gw := &workerv1alpha1.WorkerSliceGateway{}
	err := r.client.Get(ctx, client.ObjectKey{Name: name, Namespace: r.namespace}, gw)
	if err == nil {
		return true, nil
	}
	if errors.IsNotFound(err) {
		return false, nil
	}
	return false, err
}

func (r *GatewayReconciler) buildGateway(
	name, slice, local, remote, hostType string,
	labels map[string]string,
) *workerv1alpha1.WorkerSliceGateway {
	lbls := make(map[string]string, len(labels)+2)
	for k, v := range labels {
		lbls[k] = v
	}
	lbls["worker-cluster"] = local
	lbls["remote-cluster"] = remote

	return &workerv1alpha1.WorkerSliceGateway{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: r.namespace,
			Labels:    lbls,
		},
		Spec: workerv1alpha1.WorkerSliceGatewaySpec{
			SliceName:       slice,
			GatewayHostType: hostType,
			LocalGatewayConfig: workerv1alpha1.SliceGatewayConfig{
				ClusterName: local,
				GatewayName: name,
			},
			RemoteGatewayConfig: workerv1alpha1.SliceGatewayConfig{
				ClusterName: remote,
				GatewayName: fmt.Sprintf("%s-%s-%s", slice, remote, local),
			},
			GatewayCredentials: workerv1alpha1.GatewayCredentials{
				SecretName: name,
			},
		},
	}
}

// cleanupObsoleteGateways lists all WorkerSliceGateway CRDs for this slice and
// deletes any whose source:destination pair is no longer in desiredSet.
// This is the key new behaviour — the existing code only ever adds gateways, never removes them
// when a cluster is removed or topology mode changes.
func (r *GatewayReconciler) cleanupObsoleteGateways(
	ctx context.Context,
	slice string,
	desiredSet sets.String,
) error {
	var gwList workerv1alpha1.WorkerSliceGatewayList
	if err := r.client.List(ctx, &gwList,
		client.InNamespace(r.namespace),
		client.MatchingLabels{"original-slice-name": slice},
	); err != nil {
		return fmt.Errorf("list gateways for slice %s: %w", slice, err)
	}

	for i := range gwList.Items {
		gw := &gwList.Items[i]

		// derive source and destination from the gateway name: {slice}-{source}-{destination}
		// Strip the slice prefix and split the remainder on the first "-".
		rest := strings.TrimPrefix(gw.Name, slice+"-")
		// ClusterName fields are the authoritative source when present.
		src := gw.Spec.LocalGatewayConfig.ClusterName
		dst := gw.Spec.RemoteGatewayConfig.ClusterName
		if src == "" || dst == "" {
			// fallback: parse from name (clusters never contain "-" in this POC)
			parts := strings.SplitN(rest, "-", 2)
			if len(parts) != 2 {
				continue
			}
			src, dst = parts[0], parts[1]
		}

		pairKey := fmt.Sprintf("%s:%s", src, dst)
		if desiredSet.Has(pairKey) {
			continue
		}

		if err := r.client.Delete(ctx, gw); err != nil && !errors.IsNotFound(err) {
			return fmt.Errorf("delete obsolete gateway %s: %w", gw.Name, err)
		}
	}
	return nil
}

// ValidateTopologyConfig validates the TopologyConfig against the cluster list.
// This runs in the validating webhook for SliceConfig.
func ValidateTopologyConfig(topology *TopologyConfig, allClusters []string) error {
	if topology == nil {
		return nil
	}

	clusterSet := sets.NewString(allClusters...)

	if len(topology.Hubs) == 0 {
		return fmt.Errorf("topologyConfig.hubs must have at least one entry")
	}

	hubSet := sets.NewString(topology.Hubs...)

	for _, hub := range topology.Hubs {
		if !clusterSet.Has(hub) {
			return fmt.Errorf("hub %q is not in spec.clusters", hub)
		}
	}

	spokeSet := sets.NewString(topology.Spokes...)
	for _, spoke := range topology.Spokes {
		if !clusterSet.Has(spoke) {
			return fmt.Errorf("spoke %q is not in spec.clusters", spoke)
		}
	}

	overlap := hubSet.Intersection(spokeSet)
	if overlap.Len() > 0 {
		return fmt.Errorf("clusters cannot be both hub and spoke: %v", overlap.List())
	}

	return nil
}
