package rollout

import "testing"

func TestAppliesStages(t *testing.T) {
	ro := Rollout{Stage: StageFull}
	if !Applies(ro, "c1", "s1", "fp") {
		t.Fatal("full must admit everything")
	}
	shadow := Rollout{Stage: StageShadow}
	if Applies(shadow, "c1", "s1", "fp") {
		t.Fatal("shadow must never admit")
	}
	partialAll := Rollout{Stage: StagePartial, Percent: 100}
	if !Applies(partialAll, "c1", "s1", "fp") {
		t.Fatal("partial 100% must admit")
	}
	partialNone := Rollout{Stage: StagePartial, Percent: 0}
	if Applies(partialNone, "c1", "s1", "fp") {
		t.Fatal("partial 0% must not admit")
	}
	unknown := Rollout{Stage: "bogus"}
	if Applies(unknown, "c1", "s1", "fp") {
		t.Fatal("unknown stage must fail closed")
	}
}

func TestSelectorUnionAndBuckets(t *testing.T) {
	// Cluster selector admits only c1; a c2 alert falls through.
	ro := Rollout{Stage: StagePartial, Percent: 100, Clusters: []string{"c1"}}
	if !Applies(ro, "c1", "s1", "fp-a") {
		t.Fatal("selected cluster rejected")
	}
	if Applies(ro, "c2", "s1", "fp-a") {
		t.Fatal("unselected cluster admitted")
	}
	// Sources are a union with clusters.
	ro2 := Rollout{Stage: StagePartial, Percent: 100, Clusters: []string{"c1"}, Sources: []string{"s9"}}
	if !Applies(ro2, "c2", "s9", "fp-a") {
		t.Fatal("source selector must admit (union)")
	}
	// Percent gating is stable and boundary-correct.
	b := Bucket("fp-stable")
	if Bucket("fp-stable") != b {
		t.Fatal("bucket not deterministic")
	}
	below := Rollout{Stage: StagePartial, Percent: b}
	if Applies(below, "c1", "s1", "fp-stable") {
		t.Fatalf("bucket %d must NOT be admitted by percent=%d (strict <)", b, b)
	}
	above := Rollout{Stage: StagePartial, Percent: b + 1}
	if b < 100 && !Applies(above, "c1", "s1", "fp-stable") {
		t.Fatalf("bucket %d must be admitted by percent=%d", b, b+1)
	}
}

func TestValidate(t *testing.T) {
	if err := Validate(Rollout{Stage: "bogus"}); err == nil {
		t.Fatal("bad stage accepted")
	}
	if err := Validate(Rollout{Stage: StagePartial, Percent: 101}); err == nil {
		t.Fatal("percent > 100 accepted")
	}
	if err := Validate(Rollout{Stage: StagePartial, Percent: -1}); err == nil {
		t.Fatal("negative percent accepted")
	}
	if err := Validate(Rollout{Stage: StageShadow, Percent: 0}); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
}