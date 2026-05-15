// POC: Partial Mesh Topology for KubeSlice
// Demonstrates the core edge-computation and CRD-change approach.
// Not production code — illustrates the design described in PROPOSAL_PARTIAL_MESH.md

package partialmesh

import (
	"context"
	"fmt"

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
	Mode   TopologyMode `json:"mode"`
	Hubs   []string     `json:"hubs"`
	// Spokes is optional. If empty, all non-hub clusters become spokes.
	Spokes []string     `json:"spokes,omitempty"`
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

// GatewayReconciler is a trimmed-down version of the existing service to show
// how createMinimumGatewaysIfNotExists changes shape.
type GatewayReconciler struct {
	client client.Client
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
	return r.cleanupObsoleteGateways(ctx, sliceName, clusters, desiredSet)
}

func (r *GatewayReconciler) ensureGatewayPair(ctx context.Context, slice, src, dst string) error {
	// In the real code this calls createMinimumGatewayPairIfNotExists.
	// Gateway CRD name pattern: {slice}-{source}-{destination}
	_ = fmt.Sprintf("%s-%s-%s", slice, src, dst)
	_ = fmt.Sprintf("%s-%s-%s", slice, dst, src)
	return nil
}

func (r *GatewayReconciler) cleanupObsoleteGateways(
	ctx context.Context,
	slice string,
	clusters []string,
	desiredSet sets.String,
) error {
	// In the real code: list all WorkerSliceGateway CRDs for this slice,
	// parse source/destination from the name, check desiredSet membership.
	// If not desired → delete both directions.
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
