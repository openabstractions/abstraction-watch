package watch

import (
	"os"
	"testing"

	"github.com/openabstractions/abstraction-watch/go/internal/personfolders"
)

// TestMain runs the tests with the person's per-user folders inside a
// temporary folder (personfolders.Main).
func TestMain(m *testing.M) {
	os.Exit(personfolders.Main(m))
}
