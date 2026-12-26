package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// A name with a control character is legal on Linux and macOS, and the server refuses it. Push and verify both go
// through joinRemote, so what one sends the other finds.
func TestJoinRemoteShowsControlCharacters(t *testing.T) {
	for _, c := range []struct{ prefix, rel, want string }{
		{"", "Icon\r", "Icon␍"},
		{"a folder\r", "b.dcm", "a folder␍/b.dcm"},
		{"study", "line\nbreak/a\tb.dcm", "study/line␊break/a␉b.dcm"},
		{"study", "Hjärna 0,40.mhd", "study/Hjärna 0,40.mhd"},
		{"study", `DICOM\I0`, "study/DICOM/I0"},
		{"study", "./a//b.dcm", "study/a/b.dcm"},
	} {
		if got := joinRemote(c.prefix, c.rel); got != c.want {
			t.Errorf("joinRemote(%q, %q) = %q, want %q", c.prefix, c.rel, got, c.want)
		}
	}
}

func TestRefusedMirrorsTheServer(t *testing.T) {
	for p, ok := range map[string]bool{
		"a/b.dcm":                         true,
		strings.Repeat("ä", 255):          true,
		strings.Repeat("a", 256):          false,
		"a/../b":                          false,
		"a/.bifrost-parts/x":              false,
		strings.Repeat("d/", 63) + "file": true,
		strings.Repeat("d/", 64) + "file": false,
	} {
		if err := refused(p); (err == nil) != ok {
			t.Errorf("refused(%.40q) = %v, want accepted %v", p, err, ok)
		}
	}
}

// One name the bridge cannot take used to end the plan of every file beside it.
func TestPlanCarriesOnPastARefusedName(t *testing.T) {
	var asked []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Files []planFile }
		_ = json.NewDecoder(r.Body).Decode(&req)
		type miss struct {
			Path string `json:"path"`
		}
		out := struct {
			Missing []miss `json:"missing"`
		}{}
		for _, f := range req.Files {
			asked = append(asked, f.Path)
			out.Missing = append(out.Missing, miss{f.Path})
		}
		w.Header().Set("content-type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	}))
	defer srv.Close()
	files := []localFile{{rel: "a.dcm", size: 1}, {rel: ".bifrost-x", size: 1}, {rel: "b\r", size: 1}, {rel: "b␍", size: 1}}
	prog := newProgress(true)
	missing, _, _, err := planChunk(context.Background(), &Client{cfg: Config{URL: srv.URL, Token: "t"}, http: srv.Client(), patient: srv.Client()}, files, func(r string) string { return joinRemote("", r) }, prog)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(asked, "|"); got != "a.dcm|b␍" {
		t.Fatalf("the plan asked for %q", got)
	}
	if len(missing) != 2 || missing[1].rel != "b\r" {
		t.Fatalf("to send: %v", missing)
	}
	if n := atomic.LoadInt64(&prog.failed); n != 2 {
		t.Fatalf("%d files counted as failed, want the reserved name and the second file on one path", n)
	}
}
