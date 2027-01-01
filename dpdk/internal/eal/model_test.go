//go:build linux && cgo && dpdk && (amd64 || arm64)

package eal

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// TestArenaAgainstAModel does every short sequence of what cards and a caller do right and wrong, and many long
// ones, and compares the arena with a model after each step: see testdata/arena_model.c. An arena with a mistake
// in it has to be told apart from the model, or this proves nothing.
func TestArenaAgainstAModel(t *testing.T) {
	cc := os.Getenv("CC")
	if cc == "" {
		cc = "cc"
	}
	triplet := map[string]string{"amd64": "x86_64", "arm64": "aarch64"}[runtime.GOARCH] + "-linux-gnu"
	source, err := os.ReadFile("arena.c")
	if err != nil {
		t.Fatal(err)
	}
	cannot := t.Skipf
	if os.Getenv("PACKETIO_CONFORM_REQUIRED") != "" {
		cannot = t.Fatalf
	}
	// build makes the program with this as arena.c.
	build := func(t *testing.T, arena string) string {
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, "testdata"), 0o755); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"shim.c", "shim.h", "arena.h", "pool.h", "testdata/arena_model.c"} {
			b, err := os.ReadFile(name)
			if err == nil {
				err = os.WriteFile(filepath.Join(dir, name), b, 0o644)
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(dir, "arena.c"), []byte(arena), 0o644); err != nil {
			t.Fatal(err)
		}
		bin := filepath.Join(dir, "model")
		if out, err := exec.Command(cc, "-O2", "-g", "-I/usr/include/dpdk", "-I/usr/include/"+triplet+"/dpdk", "-o", bin,
			filepath.Join(dir, "testdata/arena_model.c"), "-lrte_eal", "-lrte_log", "-lrte_ethdev", "-lrte_mempool", "-lrte_mbuf",
			"-lrte_ring", "-lpthread").CombinedOutput(); err != nil {
			cannot("the model does not build here: %v\n%s", err, out)
		}
		return bin
	}
	runs := [][]string{{"all", "3"}, {"random", "20000", "1"}}

	good := build(t, string(source))
	for _, args := range runs {
		if out, err := exec.Command(good, args...).CombinedOutput(); err != nil || !strings.Contains(string(out), "went through") {
			t.Fatalf("%v: %v\n%s", args, err, out)
		}
	}

	for _, m := range []struct{ name, is, becomes string }{
		{"a driver may free any queue's", "owner < PIO_OWNER_QUEUE || a->queue[owner].place != place", "owner < PIO_OWNER_QUEUE"},
		{"a send may free the receive ring", "owner != a->at[place].rx", "1"},
		{"a receive may free what was sent", "owner == a->at[place].rx && !hold.lacked : 1", "!hold.lacked : 1"},
		{"a receive may free when it lacks buffers", " && !hold.lacked", ""},
		{"it may deliver any queue's", "s.owner[f] != owner)) {\n\t\t\tends_here(a, PIO_FAULT_GAVE", "s.owner[f] < PIO_OWNER_QUEUE)) {\n\t\t\tends_here(a, PIO_FAULT_GAVE"},
		{"it may take one more", "a->queue[rx].most - a->queue[rx].out < n", "a->queue[rx].most + 1 - a->queue[rx].out < n"},
		{"a refused batch keeps a frame", "k < i; k++)\n\t\t\ts.owner[frames[k]] = PIO_OWNER_CALLER", "k + 1 < i; k++)\n\t\t\ts.owner[frames[k]] = PIO_OWNER_CALLER"},
		{"a receive asks again after the end", "k < 0 || pio_arena_fault(a)", "k < 0"},
		{"a send asks after the end", "if (unlikely(pio_arena_fault(a))) {\n\t\tfor", "if (0) {\n\t\tfor"},
		{"a refused packet may be another", "mbufs[i] != mbuf_of(a, f) || a->owner[f] != q->owner", "a->owner[f] != q->owner"},
		{"a refused packet may be freed", "mbufs[i] != mbuf_of(a, f) || a->owner[f] != q->owner", "mbufs[i] != mbuf_of(a, f)"},
		{"what is refused counts as sent", "\t\t\t--*out;\n", ""},
		{"a dropped packet keeps its chain", "\t\tm->next = NULL;\n", ""},
		{"a frame may be kept twice", "\t\ta->owner[kept[i]] = 0;\n", ""},
		{"a new frame has an old packet", ".offset = RTE_PKTMBUF_HEADROOM }", ".offset = RTE_PKTMBUF_HEADROOM, .length = 60 }"},
		{"a port may close without its frames", "if (out != 0)", "if (0)"},
		{"a packet may be longer than its buffer", "m->pkt_len != len", "0"},
		{"a refused packet may be somebody else's, too", "if (unlikely(odd(a, mbufs[i]))) {", "if (0) {"},
		{"a driver may free what others have", "if (unlikely(written && odd_in(s.mp, obj[i]))) {", "if (0) {"},
		{"a buffer may be anywhere", " ||\n\t       m->buf_addr != (const void *)(m + 1);\n}", ";\n}"},
		{"a buffer may start within a frame", "(uint64_t)p < s->inv", "1"},
		{"a buffer may start a byte later", "(uint64_t)p < s->inv", "(uint64_t)p <= s->inv"},
		{"a refill goes back in part", "while (i-- > 0) /* after", "while (i-- > 64) /* after"},
		{"a refill goes back and is taken", "s.owner[*++top] = PIO_OWNER_POOL;", "a->level--, s.owner[*++top] = PIO_OWNER_POOL;"},
		{"a packet may be sent twice", "f >= s.frames || s.owner[f] != PIO_OWNER_CALLER", "f >= s.frames"},
		{"a link goes along", "not_alone(m) || m->next != NULL", "not_alone(m)"},
		{"a batch with a mistake is half freed", "\telse\n\t\twhile (i-- > 0)\n\t\t\ta->owner[frames[i]] = PIO_OWNER_CALLER;\n", ""},
		{"a driver's batch with a mistake does not count", "set_level(a, a->level + (uint32_t)i);", "set_level(a, a->level + (i == n ? n : 0));"},
		{"a send may take buffers", "if (unlikely(hold.doing == PIO_DOING_SEND)) {", "if (0) {"},
		{"drops do not count", "most -= got)", "most -= r.n > 0 ? got : 0)"},
		{"a call goes on that came too late", "if (unlikely(pio_arena_fault(a)))\n\t\treturn pio_hold_end();", ""},
		{"an ended arena takes frames back", "if (unlikely(pio_arena_fault(a)))\n\t\treturn 0;", ""},
		{"a fault comes with bytes", "{ .fault = fault }; }", "{ .fault = fault, .bytes = 1 }; }"},
		{"the last fault counts", "if (__atomic_compare_exchange_n(&a->fault, &first, mine", "a->fault = first;\n\tif (__atomic_compare_exchange_n(&a->fault, &first, mine"},
	} {
		t.Run(m.name, func(t *testing.T) {
			t.Parallel()
			if n := strings.Count(string(source), m.is); n != 1 {
				t.Fatalf("%q is in arena.c %d times", m.is, n)
			}
			bin := build(t, strings.Replace(string(source), m.is, m.becomes, 1))
			for _, args := range runs {
				out, err := exec.Command(bin, args...).CombinedOutput()
				if err == nil {
					continue
				}
				// Not that it crashed: the model has to say what differs, and after which steps.
				if e, ok := err.(*exec.ExitError); !ok || e.ExitCode() != 1 || !strings.Contains(string(out), "the last of") {
					t.Errorf("%v, and not a word of the model\n%s", err, out)
				}
				return
			}
			t.Error("the model did not notice")
		})
	}
}
