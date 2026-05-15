package partialmesh

import (
	"testing"
)

func TestComputeDesiredEdges_NilTopology(t *testing.T) {
	clusters := []string{"c1", "c2", "c3", "c4"}
	edges := computeDesiredEdges(nil, clusters)
	// nil topology = full mesh: 4*(4-1)/2 = 6 edges
	if len(edges) != 6 {
		t.Errorf("expected 6 edges for nil topology, got %d", len(edges))
	}
}

func TestComputeDesiredEdges_FullMeshExplicit(t *testing.T) {
	clusters := []string{"c1", "c2", "c3"}
	topo := &TopologyConfig{Mode: TopologyModeFullMesh}
	edges := computeDesiredEdges(topo, clusters)
	if len(edges) != 3 {
		t.Errorf("expected 3 edges, got %d", len(edges))
	}
}

func TestComputeDesiredEdges_HubAndSpoke_ExplicitSpokes(t *testing.T) {
	clusters := []string{"hub", "spoke1", "spoke2", "spoke3"}
	topo := &TopologyConfig{
		Mode:   TopologyModeHubAndSpoke,
		Hubs:   []string{"hub"},
		Spokes: []string{"spoke1", "spoke2", "spoke3"},
	}
	edges := computeDesiredEdges(topo, clusters)
	// 1 hub * 3 spokes = 3 edges, no hub-to-hub
	if len(edges) != 3 {
		t.Errorf("expected 3 edges, got %d: %v", len(edges), edges)
	}
	set := desiredEdgeSet(edges)
	if !set.Has("hub:spoke1") {
		t.Error("expected hub:spoke1 edge")
	}
	// spoke-to-spoke must NOT exist
	if set.Has("spoke1:spoke2") {
		t.Error("spoke1:spoke2 edge must not exist in hub-and-spoke topology")
	}
}

func TestComputeDesiredEdges_HubAndSpoke_ImplicitSpokes(t *testing.T) {
	// When spokes is empty, all non-hub clusters become spokes
	clusters := []string{"hub", "c1", "c2", "c3"}
	topo := &TopologyConfig{
		Mode: TopologyModeHubAndSpoke,
		Hubs: []string{"hub"},
	}
	edges := computeDesiredEdges(topo, clusters)
	if len(edges) != 3 {
		t.Errorf("expected 3 edges (1 hub * 3 implicit spokes), got %d", len(edges))
	}
}

func TestComputeDesiredEdges_MultiHub(t *testing.T) {
	clusters := []string{"hub1", "hub2", "spoke1", "spoke2"}
	topo := &TopologyConfig{
		Mode: TopologyModeHubAndSpoke,
		Hubs: []string{"hub1", "hub2"},
	}
	edges := computeDesiredEdges(topo, clusters)
	// 2 hubs * 2 spokes = 4 hub-spoke edges + 1 hub-hub edge = 5
	if len(edges) != 5 {
		t.Errorf("expected 5 edges, got %d: %v", len(edges), edges)
	}
}

func TestComputeDesiredEdges_GatewayReduction(t *testing.T) {
	// 8 clusters: full mesh = 28 edges, hub-and-spoke = 7 edges
	clusters := make([]string, 8)
	for i := range clusters {
		clusters[i] = "cluster" + string(rune('A'+i))
	}
	fullMesh := computeDesiredEdges(nil, clusters)
	if len(fullMesh) != 28 {
		t.Errorf("expected 28 full-mesh edges, got %d", len(fullMesh))
	}

	topo := &TopologyConfig{
		Mode: TopologyModeHubAndSpoke,
		Hubs: []string{"clusterA"},
	}
	hubSpoke := computeDesiredEdges(topo, clusters)
	if len(hubSpoke) != 7 {
		t.Errorf("expected 7 hub-and-spoke edges (75%% reduction), got %d", len(hubSpoke))
	}
}

func TestValidateTopologyConfig_Valid(t *testing.T) {
	topo := &TopologyConfig{
		Mode:   TopologyModeHubAndSpoke,
		Hubs:   []string{"hub"},
		Spokes: []string{"s1", "s2"},
	}
	if err := ValidateTopologyConfig(topo, []string{"hub", "s1", "s2"}); err != nil {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestValidateTopologyConfig_HubNotInClusters(t *testing.T) {
	topo := &TopologyConfig{
		Mode: TopologyModeHubAndSpoke,
		Hubs: []string{"hub-missing"},
	}
	err := ValidateTopologyConfig(topo, []string{"c1", "c2"})
	if err == nil {
		t.Error("expected validation error: hub not in clusters")
	}
}

func TestValidateTopologyConfig_HubSpokeOverlap(t *testing.T) {
	topo := &TopologyConfig{
		Mode:   TopologyModeHubAndSpoke,
		Hubs:   []string{"hub"},
		Spokes: []string{"hub", "spoke1"}, // hub appears in both
	}
	err := ValidateTopologyConfig(topo, []string{"hub", "spoke1"})
	if err == nil {
		t.Error("expected validation error: hub and spoke overlap")
	}
}

func TestValidateTopologyConfig_EmptyHubs(t *testing.T) {
	topo := &TopologyConfig{
		Mode: TopologyModeHubAndSpoke,
		Hubs: []string{},
	}
	err := ValidateTopologyConfig(topo, []string{"c1", "c2"})
	if err == nil {
		t.Error("expected validation error: empty hubs")
	}
}
