package watch

import (
	"encoding/binary"
	"testing"
	"unicode/utf16"
)

func TestGuardedNameChangedChecksEveryRecordAndFailsOnLoss(t *testing.T) {
	record := func(name string, more bool) []byte {
		units := utf16.Encode([]rune(name))
		size := len(units) * 2
		data := make([]byte, (12+size+3)&^3)
		if more {
			binary.LittleEndian.PutUint32(data, uint32(len(data)))
		}
		binary.LittleEndian.PutUint32(data[4:], 3)
		binary.LittleEndian.PutUint32(data[8:], uint32(size))
		for i, unit := range units {
			binary.LittleEndian.PutUint16(data[12+i*2:], unit)
		}
		return data
	}
	names := []string{"Long Ancestor Path", "LONGAN~1"}
	unchanged := func() bool { return false }
	if guardedNameChanged(record("unrelated", false), names, unchanged) {
		t.Fatal("unrelated sibling notification retired coverage")
	}
	if !guardedNameChanged(append(record("unrelated", true), record("long ancestor path", false)...), names, unchanged) {
		t.Fatal("matching component after an unrelated record was missed")
	}
	if !guardedNameChanged(record("longan~1", false), names, unchanged) {
		t.Fatal("a known DOS short-name notification was missed")
	}
	rechecks := 0
	if !guardedNameChanged(record("NEWALT~1", false), names, func() bool { rechecks++; return true }) || rechecks != 1 {
		t.Fatalf("ambiguous short name got %d checks", rechecks)
	}
	if !guardedNameChanged(nil, names, unchanged) ||
		!guardedNameChanged(record("unrelated", true), names, unchanged) ||
		!guardedNameChanged(record("unrelated", false)[:13], names, unchanged) {
		t.Fatal("lost or malformed notification preserved coverage")
	}
	invalidAction := record("unrelated", false)
	binary.LittleEndian.PutUint32(invalidAction[4:], 6)
	if !guardedNameChanged(invalidAction, names, unchanged) ||
		!guardedNameChanged(append(record("unrelated", false), 0), names, unchanged) {
		t.Fatal("invalid action or overlong trailing bytes preserved coverage")
	}

	notification := directoryNotification{leaves: []string{"Long enrollment document.json"}}
	alias := record("LONGEN~1.JSO", false)
	copy(notification.buffer[:], alias)
	if !notification.relevantLeafChange(uint32(len(alias))) {
		t.Fatal("an ambiguous DOS alias suppressed a watched leaf recheck")
	}
	unrelated := record("Unrelated directory notification.txt", false)
	copy(notification.buffer[:], unrelated)
	if notification.relevantLeafChange(uint32(len(unrelated))) {
		t.Fatal("an unrelated long spelling woke the leaf observer")
	}
	leaf := record("long enrollment document.json", false)
	copy(notification.buffer[:], leaf)
	if !notification.relevantLeafChange(uint32(len(leaf))) || !notification.relevantLeafChange(0) {
		t.Fatal("watched leaf or overflow did not wake the observer")
	}
}
