package watch

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/sys/windows"
)

func nativePathGuard(dirs []string) (<-chan struct{}, func(), func() error, error) {
	children := map[string][]string{}
	for _, dir := range dirs {
		parent := filepath.Dir(dir)
		if parent != dir {
			children[parent] = append(children[parent], filepath.Base(dir))
		}
	}
	events := newNotices()
	var opened []*directoryNotification
	for parent, longNames := range children {
		var components []windowsGuardComponent
		names := slices.Clone(longNames)
		for _, name := range longNames {
			component, err := readWindowsGuardComponent(filepath.Join(parent, name))
			if err != nil {
				closeDirectoryNotifications(opened, events)()
				return nil, nil, nil, err
			}
			components = append(components, component)
			if !strings.EqualFold(name, component.shortName) {
				names = append(names, component.shortName)
			}
		}
		recheck := func() bool {
			for _, component := range components {
				current, err := readWindowsGuardComponent(component.path)
				if err != nil || component.attributes != current.attributes || !os.SameFile(component.info, current.info) ||
					!strings.EqualFold(component.shortName, current.shortName) {
					return true
				}
			}
			return false
		}
		const filter = windows.FILE_NOTIFY_CHANGE_DIR_NAME | windows.FILE_NOTIFY_CHANGE_ATTRIBUTES | windows.FILE_NOTIFY_CHANGE_SECURITY
		d, err := openNotification(parent, filter)
		if err != nil {
			closeDirectoryNotifications(opened, events)()
			return nil, nil, nil, err
		}
		d.guardLost = func(packet []byte) bool { return guardedNameChanged(packet, names, recheck) }
		opened = append(opened, d)
		go d.report(events)
		if recheck() {
			closeDirectoryNotifications(opened, events)()
			return nil, nil, nil, ErrRootGone
		}
	}
	return events.ch, closeDirectoryNotifications(opened, events), events.cause, nil
}

type windowsGuardComponent struct {
	path       string
	info       os.FileInfo
	attributes uint32
	shortName  string
}

func readWindowsGuardComponent(path string) (windowsGuardComponent, error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return windowsGuardComponent{}, err
	}
	handle, err := windows.CreateFile(name, windows.FILE_LIST_DIRECTORY,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil,
		windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		return windowsGuardComponent{}, err
	}
	file := os.NewFile(uintptr(handle), path)
	defer file.Close()
	var data windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(handle, &data); err != nil {
		return windowsGuardComponent{}, err
	}
	if data.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY == 0 || data.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		return windowsGuardComponent{}, ErrRootGone
	}
	info, err := file.Stat()
	if err != nil {
		return windowsGuardComponent{}, err
	}
	buf := make([]uint16, windows.MAX_LONG_PATH)
	n, err := windows.GetShortPathName(name, &buf[0], uint32(len(buf)))
	if err != nil {
		return windowsGuardComponent{}, err
	}
	if n == 0 || n >= uint32(len(buf)) {
		return windowsGuardComponent{}, errors.New("short path name exceeds the buffer")
	}
	short := filepath.Base(windows.UTF16ToString(buf[:n]))
	return windowsGuardComponent{path: path, info: info, attributes: data.FileAttributes, shortName: short}, nil
}

// guardedNameChanged parses complete FILE_NOTIFY_INFORMATION records
// (offset, action, UTF-16 byte length, name). An empty or malformed packet
// cannot establish coverage and is treated as lost.
func guardedNameChanged(packet []byte, names []string, recheck func() bool) bool {
	uncertainAlias := false
	for len(packet) >= 12 {
		next, action, size := binary.LittleEndian.Uint32(packet), binary.LittleEndian.Uint32(packet[4:]), binary.LittleEndian.Uint32(packet[8:])
		if action < windows.FILE_ACTION_ADDED || action > windows.FILE_ACTION_RENAMED_NEW_NAME ||
			size == 0 || size%2 != 0 || size > uint32(len(packet)-12) {
			return true
		}
		units := make([]uint16, size/2)
		for i := range units {
			units[i] = binary.LittleEndian.Uint16(packet[12+i*2:])
			if units[i] == 0 {
				return true
			}
		}
		name := windows.UTF16ToString(units)
		for _, guarded := range names {
			if strings.EqualFold(name, guarded) {
				return true
			}
		}
		// DOS aliases occupy at most eight name units, a dot and
		// three extension units. Check the original child identities
		// if an unrecognized short spelling could name one of them.
		uncertainAlias = uncertainAlias || len(units) <= 12
		aligned := (12 + size + 3) &^ 3
		if next == 0 {
			return uint32(len(packet)) > aligned || uncertainAlias && recheck()
		}
		if next != aligned || next > uint32(len(packet)) {
			return true
		}
		packet = packet[next:]
	}
	return true
}
