# Ignition test fixtures

Every file in this directory is synthetic. Artists, songs, pickers, CDLC IDs,
paths, timestamps, and counters are fictional values used to exercise parsing
and state transitions. Hosts may be the real parser-allowed origins, but tests
use fakes and make no network requests. No fixture is an authenticated response,
live capture, downloaded song, browser session, signed URL, cookie, or
operator-specific file.

The tests also create their databases, downloaded bytes, logs, and outboxes in
temporary directories. Live validation is documented separately and is not part
of this test suite.
