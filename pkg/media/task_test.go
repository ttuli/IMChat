package media

import "testing"

func TestObjectKeyScope(t *testing.T) {
	const name = "0123456789abcdef0123456789abcdef"
	for _, test := range []struct {
		dir, key string
		ok       bool
	}{
		{"", name, true},
		{"chat/", "chat/" + name, true},
		{"", "/" + name, false},
		{"", "stickers/" + name, false},
		{"", name + "/original", false},
		{"", name + ".png", false},
		{"chat/", name, false},
		{"chat", "chat" + name, false},
		{"../", "../" + name, false},
		{"/", "/" + name, false},
	} {
		if ValidKey(test.dir, test.key) != test.ok {
			t.Errorf("dir %q, key %q: expected %v", test.dir, test.key, test.ok)
		}
	}
}
