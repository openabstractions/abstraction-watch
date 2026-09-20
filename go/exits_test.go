package watch

import "testing"

func TestExitsDeclaresNoneWithoutHeldProcess(t *testing.T) {
	source, err := Exits(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if source.Mechanism() != None || source.Exited() != nil {
		t.Fatal("an absent process handle must leave exit notification disabled")
	}
	select {
	case <-source.Done():
	default:
		t.Fatal("an unsupported source left a wait running")
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
}
