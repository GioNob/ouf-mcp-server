package postgres

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io/fs"
	"runtime"
	"strings"
	"testing"
)

func TestMigrationHistory(t *testing.T) {
	wantChecksums := [...]string{
		// 001–022: SQL blobs from predecessor #123 (753d99fddaf635234d1752fe2ec89922a1cb6f37).
		"a70a2389352f5f8387f96b6051becf97f64f1e922aba9c353545449e0fa0b225",
		"138614ca67d9365e7525c0d56313ab1514e3ea9f1fe32b5095a3d85e3ecbb74d",
		"044d5d6fe3fdd5f77179a4f677885aa3ca4f72ca1bc52f6f10c44b57306bfb3e",
		"9bae68eb83dabf8bd80fcfdf38189c54cced1228b3b22a7128c4c5cda3b7c72c",
		"3dc65eeee6668444e77e3a08982a71a1412fda53c3e8b90cbddd7d6959e5ad54",
		"8973286df97ef30dd7281dfaf5bfb251ca078d4a2862de235b6988bc5e5eb375",
		"ad1e6b93b10ae2b6e407015f4bfb5026f2cd633a8565d30584fddd98e274f174",
		"2e279669f11a1b4949c93e17522d127003aa7c3f54cd2af0461500676f2bef28",
		"798ec17290d8952a6824871739d4b352bc3984f4e600fda9c704d6784d704dd2",
		"64b586222b534976c379dbec667e4bcb3f7c58087b436b02f79f588e3bb9b0a5",
		"d6393214c1b83da875015018e5e50833fe6fe4ea0571adf98d5f34fbe390995e",
		"de64bdcfa45b1e373807d07e603cd1940defe056cec4a21e0db4c7667330cc68",
		"fe9ab352cbf649efecc708b08a9f61ff3c9aadb358211ebd763011ee9fd695b5",
		"0c15ba1e335c721b8b7cdc5534910a60716033c12259c1909e8b6bd587cc9d24",
		"a53d0152187ec7472e757e38c1298c3da9243b1de99bcc358c9a0e4e727db98b",
		"0b54cd276a3af622ecd18aca240b3b3494812eb542200f53eb81efd1308e7243",
		"c9f162d8fd8dedb7288d20699aefc23d8d2441bc68874206394da320d1873ab9",
		"184a2fe8145435bceefc8fab9828ca6bca69e91ca024984be45607f2a8e6a70a",
		"63c3972d464c653636d44373d5d06ab62427059094d2d6122b9dd2fb745cdee5",
		"f398be5f101d988f4ce7a9fdaa79bdd8d621f3363bfac11491c863ac3b9d323c",
		"904feb93a9b7fbb40ad40a0eb4927997c1b5c47ef46a3b402363b2d9fd3838a1",
		"e2c609cca18cc7568d6564584a6dfd98abf483fb56638ea37b7f6878d5244635",
		// 023–027: SQL blobs numbered 027–031 in the train before task-84a (1a58096).
		"2ac05ec536fdc664058248fbfb137925062ce0c9fcbfeb215f63b7e78a9c510f",
		"f25ecc26da23be58227fc6b444e4c691c55b05a46eabc4f856e9760427227bbf",
		"2c61cc76b9bede1f330264b9cf3413c923a2b104296cac04ba9e5a2ee2c115ed",
		"634f9cfd3c53e41eb211821173db8bf288be85a7d42a2dda0b5653640af71100",
		"595f4e00f67b33fbd471f52eba13093aff23d46b4fa8dbeab027d5227bd1c256",
		// 028 and 029: Source API intent and read recovery for train V.
		"c3eb55749c18c136f25847fa236e2be791d571ece04137625e021d5ad308e445",
		"a765b932f84126be1040bd72b3d913daba70a8d3fe30821010b3776c84a5b76f",
		// 030: file batch usage.
		"1967fcda39e506d09fac3d3b78565a1daf6eb39d512642541c4a63c182535ccc",
		// 031: D-129 table discovery draft and review effects.
		"be8660f6f526943ed6c5bbe0ec718477ad30e5e6945195c6a1c3553efac71319",
		// 032: owner-bound CSV proposals and revision checkpoints.
		"b997c990425955dcaf92aa75b3c504245b39cad9bd4ffaa497785640855ccf98",
		// 033: missing-terms journal from af7b3a7.
		"a8957517f23c86e5331298f3808e011de435046e8f0e35bebe22f3357f00da9a",
		// 034: proposals of a practice (voce 110).
		"530fb3abe96f4d2fe4f978db9cf7e62341e2de0309ad447c6ff6f3e4915ed1bd",
		// 035: safe historical batch projections.
		"9319508dc2c45a56a5478a882adfc4f58a647c1686526cbafe71ac4200a378d0",
		// 036: aggregate refusal on restart.
		"97ec19b9c1eac88e5cd595d1262d4249a35876eeae4fe17d17e6f1e8e5247ab0",
		// 037: one open data invitation per person and practice.
		"f2c0fdf2f6d95127dd1dd78ac9f9dc1b4ed2d45909994af21bc76df4f7f0f0df",
		// 038: filtered CSV refusal on restart.
		"c4cda7ffaee5fef5a61b465328f0c9040ed064fed1c07e3a827912e48b116896",
		// 039: separate claim and recovery clocks.
		"05580d81f8d2da55ced7499c2dcda1eadc973488ad93d6fd693fe898cb92b695",
		// 040: share a slow provider slot across transport fences.
		"9fe8556bdc313fa29b5f32e5b78af959e01e18e9d0cf9da559a5dac698e54407",
		// 041: reconcile recovered source reads without releasing newer attempts.
		"c97d2b451ae7b3741989777e0e102b2bdab095a2f6ef4b66e4dc9a6342cf3468",
		// 042: shared IAM outage clock and check fence.
		"8e3d3138f17a2d54227095679101b9dde4b026089fd8d78daa886b0f3242732e",
		// 043: first observation of an undated wait.
		"c06082de5d67941a4be16aff0ffdafa17c0314fbb10c03301ad9b20a1dc8f66f",
		// 044: distinguish a maximum charge from owner evidence.
		"7da5d3aabd9ded6ff2b4b7c62aeee9bbbf9645f28480171bf276084c9645caba",
	}

	entries, err := fs.ReadDir(migrationFiles, "migrations")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != len(wantChecksums) {
		t.Fatalf("found %d migrations, want %d", len(entries), len(wantChecksums))
	}
	for i, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, fmt.Sprintf("%03d_", i+1)) {
			t.Fatalf("migration %d is %q, want version %03d", i+1, name, i+1)
		}
		body, err := migrationFiles.ReadFile("migrations/" + name)
		if err != nil {
			t.Fatal(err)
		}
		if runtime.GOOS == "windows" {
			// Compare Git blob bytes when core.autocrlf uses CRLF in the checkout.
			body = bytes.ReplaceAll(body, []byte("\r\n"), []byte("\n"))
		}
		if got, want := fmt.Sprintf("%x", sha256.Sum256(body)), wantChecksums[i]; got != want {
			t.Errorf("%s checksum = %s, want %s", name, got, want)
		}
	}
}
