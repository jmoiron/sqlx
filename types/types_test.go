package types

import "testing"

func TestGzipText(t *testing.T) {
	g := GzippedText("Hello, world")
	v, err := g.Value()
	if err != nil {
		t.Errorf("Was not expecting an error")
	}
	err = (&g).Scan(v)
	if err != nil {
		t.Errorf("Was not expecting an error")
	}
	if string(g) != "Hello, world" {
		t.Errorf("Was expecting the string we sent in (Hello World), got %s", string(g))
	}
}

func TestJSONText(t *testing.T) {
	j := JSONText(`{"foo": 1, "bar": 2}`)
	v, err := j.Value()
	if err != nil {
		t.Errorf("Was not expecting an error")
	}
	err = (&j).Scan(v)
	if err != nil {
		t.Errorf("Was not expecting an error")
	}
	m := map[string]interface{}{}
	j.Unmarshal(&m)

	if m["foo"].(float64) != 1 || m["bar"].(float64) != 2 {
		t.Errorf("Expected valid json but got some garbage instead? %#v", m)
	}

	j = JSONText(`{"foo": 1, invalid, false}`)
	_, err = j.Value()
	if err == nil {
		t.Errorf("Was expecting invalid json to fail!")
	}

	j = JSONText("")
	v, err = j.Value()
	if err != nil {
		t.Errorf("Was not expecting an error")
	}

	err = (&j).Scan(v)
	if err != nil {
		t.Errorf("Was not expecting an error")
	}

	j = JSONText(nil)
	v, err = j.Value()
	if err != nil {
		t.Errorf("Was not expecting an error")
	}

	err = (&j).Scan(v)
	if err != nil {
		t.Errorf("Was not expecting an error")
	}
}

func TestNullJSONText(t *testing.T) {
	j := NullJSONText{}
	err := j.Scan(`{"foo": 1, "bar": 2}`)
	if err != nil {
		t.Errorf("Was not expecting an error")
	}
	v, err := j.Value()
	if err != nil {
		t.Errorf("Was not expecting an error")
	}
	err = (&j).Scan(v)
	if err != nil {
		t.Errorf("Was not expecting an error")
	}
	m := map[string]interface{}{}
	j.Unmarshal(&m)

	if m["foo"].(float64) != 1 || m["bar"].(float64) != 2 {
		t.Errorf("Expected valid json but got some garbage instead? %#v", m)
	}

	j = NullJSONText{}
	err = j.Scan(nil)
	if err != nil {
		t.Errorf("Was not expecting an error")
	}
	if j.Valid != false {
		t.Errorf("Expected valid to be false, but got true")
	}
}

// Scanning NULL, then a short value, into the same destination must not
// change what an unrelated empty or NULL JSONText looks like.
func TestJSONTextEmptyNotShared(t *testing.T) {
	check := func(t *testing.T) {
		t.Helper()
		var n NullJSONText
		if err := n.Scan(nil); err != nil {
			t.Fatalf("Was not expecting an error: %v", err)
		}
		if string(n.JSONText) != "{}" {
			t.Errorf("NullJSONText after NULL: expected {}, got %q", string(n.JSONText))
		}
		var j JSONText
		if err := j.Scan(nil); err != nil {
			t.Fatalf("Was not expecting an error: %v", err)
		}
		if string(j) != "{}" {
			t.Errorf("JSONText after NULL: expected {}, got %q", string(j))
		}
		var zero JSONText
		b, err := zero.MarshalJSON()
		if err != nil {
			t.Fatalf("Was not expecting an error: %v", err)
		}
		if string(b) != "{}" {
			t.Errorf("zero JSONText.MarshalJSON: expected {}, got %q", string(b))
		}
	}

	t.Run("NullJSONText.Scan", func(t *testing.T) {
		var dest NullJSONText
		for _, src := range []interface{}{nil, []byte("[]"), nil, []byte("1")} {
			if err := dest.Scan(src); err != nil {
				t.Fatalf("Was not expecting an error: %v", err)
			}
		}
		check(t)
	})

	t.Run("JSONText.Scan", func(t *testing.T) {
		var dest JSONText
		for _, src := range []interface{}{nil, []byte("[]"), []byte{}, "1"} {
			if err := dest.Scan(src); err != nil {
				t.Fatalf("Was not expecting an error: %v", err)
			}
		}
		check(t)
	})

	t.Run("JSONText.Unmarshal", func(t *testing.T) {
		var dest JSONText
		var m map[string]interface{}
		if err := dest.Unmarshal(&m); err != nil {
			t.Fatalf("Was not expecting an error: %v", err)
		}
		if err := dest.UnmarshalJSON([]byte("[]")); err != nil {
			t.Fatalf("Was not expecting an error: %v", err)
		}
		check(t)
	})

	t.Run("MarshalJSON", func(t *testing.T) {
		var zero JSONText
		b, err := zero.MarshalJSON()
		if err != nil {
			t.Fatalf("Was not expecting an error: %v", err)
		}
		copy(b, "[]")
		check(t)
	})
}

func TestBitBool(t *testing.T) {
	// Test true value
	var b BitBool = true

	v, err := b.Value()
	if err != nil {
		t.Errorf("Cannot return error")
	}
	err = (&b).Scan(v)
	if err != nil {
		t.Errorf("Was not expecting an error")
	}
	if !b {
		t.Errorf("Was expecting the bool we sent in (true), got %v", b)
	}

	// Test false value
	b = false

	v, err = b.Value()
	if err != nil {
		t.Errorf("Cannot return error")
	}
	err = (&b).Scan(v)
	if err != nil {
		t.Errorf("Was not expecting an error")
	}
	if b {
		t.Errorf("Was expecting the bool we sent in (false), got %v", b)
	}
}
