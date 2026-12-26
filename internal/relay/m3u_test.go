package relay

import (
	"slices"
	"strconv"
	"strings"
	"testing"
)

func TestHash52IsTheAppsHash(t *testing.T) {
	for text, want := range map[string]uint64{
		"a": 1086646154030220,
		"http://cdn.example.test/live/news-one/index.m3u8": 1299392414484624,
		"http://play.example.test/play.php":                1722337044165062,
		"http://play.example.test/play.php?id=1":           3145936008960288,
		"http://play.example.test/play.php?id=2":           3149234543844921,
		"http://cdn.example.test/kanal/türkçe/index.m3u8":  1514146244615702,
	} {
		if got := hash52(text); got != want {
			t.Errorf("hash52(%q) = %d, want %d", text, got, want)
		}
	}
}

func TestEntryIDIsTheAppsIDOfALiveEntry(t *testing.T) {
	for address, want := range map[string]uint64{
		"http://panel.example.test/u/p/789":                         789,
		"http://panel.example.test/live/u/p/789.ts?token=abc":       789,
		"http://panel.example.test/movie":                           hash52("http://panel.example.test/movie"),
		"http://cdn.example.test/live/news-one/index.m3u8?token=1":  1299392414484624,
		"http://cdn.example.test/live/news-one/index.m3u8#fragment": 1299392414484624,
		"http://panel.example.test/u/p/1234567890123456.ts":         hash52("http://panel.example.test/u/p/1234567890123456.ts"),
	} {
		if got, live := entryID(address); !live || got != want {
			t.Errorf("entryID(%q) = %d, %v, want %d", address, got, live, want)
		}
	}

	for _, address := range []string{
		"http://panel.example.test/movie/u/p/789.ts",
		"http://panel.example.test//Series/u/p/789",
		"http://panel.example.test/u/p/789.MKV",
		"http://cdn.example.test/film.mp4?x=.ts",
	} {
		if _, live := entryID(address); live {
			t.Errorf("entryID(%q) says it is a live entry", address)
		}
	}
}

// find is findEntry over a list given as lines.
func find(t *testing.T, id uint64, lines ...string) string {
	t.Helper()

	address, _, err := findEntry(strings.NewReader(strings.Join(lines, "\r\n")), id)
	if err != nil {
		t.Fatalf("findEntry: %v", err)
	}

	return address
}

func TestFindEntryReadsAListAsTheAppDoes(t *testing.T) {
	list := []string{
		"\ufeff#extinf:-1,With a header suffix",
		"#EXTVLCOPT:network-caching=1000",
		"",
		"  http://panel.example.test/u/p/1.ts|User-Agent=Invented  ",
		"http://panel.example.test/u/p/2.ts",
		"#EXTINF:-1,Without an address",
		"#ExtInf:-1,The next one",
		"http://panel.example.test/u/p/3.ts",
		"#EXTINF:-1,A film",
		"http://panel.example.test/movie/u/p/4.mp4",
	}

	for id, want := range map[uint64]string{
		1: "http://panel.example.test/u/p/1.ts",
		2: "",
		3: "http://panel.example.test/u/p/3.ts",
		4: "",
	} {
		if got := find(t, id, list...); got != want {
			t.Errorf("entry %d = %q, want %q", id, got, want)
		}
	}
}

func TestSharedIDsResolveByTheWholeAddress(t *testing.T) {
	list := []string{
		"#EXTINF:-1,One",
		"http://play.example.test/play.php?id=1",
		"#EXTINF:-1,Two",
		"http://play.example.test/play.php?id=2",
	}

	if got := find(t, 3145936008960288, list...); got != "http://play.example.test/play.php?id=1" {
		t.Errorf("the first = %q", got)
	}

	if got := find(t, 3149234543844921, list...); got != "http://play.example.test/play.php?id=2" {
		t.Errorf("the second = %q", got)
	}

	if got := find(t, 1722337044165062, list...); got != "" {
		t.Errorf("the shared id resolved to %q", got)
	}

	// An id of its own is not the whole address's.
	if got := find(t, 3145936008960288, list[:2]...); got != "" {
		t.Errorf("an unshared entry resolved by its whole address: %q", got)
	}
}

func TestAChannelNamedByItsWholeAddressIsNotTheOneOfThatID(t *testing.T) {
	// The query-less entry's whole address hashes to the id its sibling has of
	// its own.
	plain, sibling := "http://play.example.test/play.php", "http://play.example.test/play.php?id=1"
	list := "#EXTINF:-1,Plain\n" + plain + "\n#EXTINF:-1,One\n" + sibling

	address, whole, err := findEntry(strings.NewReader(list), 1722337044165062)
	if err != nil || address != plain || !whole {
		t.Fatalf("findEntry = %q, %v, %v", address, whole, err)
	}

	recorded := entryKey("source", whole, 1722337044165062)

	if !slices.Contains(entryKeys("source", plain), recorded) {
		t.Error("the recorded entry's viewer does not find it")
	}

	if slices.Contains(entryKeys("source", sibling), recorded) {
		t.Error("another entry's viewer finds it")
	}
}

func TestARotatedTokenKeepsTheID(t *testing.T) {
	address := "http://cdn.example.test/live/news-one/index.m3u8?token="

	for token := range 3 {
		rotated := address + strconv.Itoa(token)
		if got := find(t, 1299392414484624, "#EXTINF:-1,News", rotated); got != rotated {
			t.Errorf("token %d = %q", token, got)
		}
	}
}

func TestAChannelReferenceIsDigits(t *testing.T) {
	for ref, want := range map[string]bool{
		"789":                               true,
		"4503599627370495":                  true,
		"4503599627370496":                  false,
		"":                                  false,
		"-1":                                false,
		"+1":                                false,
		"http://panel.example.test/u/p/789": false,
	} {
		if got := ValidChannelRef("m3u", ref); got != want {
			t.Errorf("ValidChannelRef(m3u, %q) = %v", ref, got)
		}
	}

	if ValidChannelRef("xtream", "http://panel.example.test/u/p/789") || !ValidChannelRef("xtream", "4021") {
		t.Error("an xtream reference is a stream id")
	}
}
