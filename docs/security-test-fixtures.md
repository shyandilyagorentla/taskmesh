# Security Test Fixtures

Gitleaks identified a fixed JWT signing fixture in
backend/src/test/resources/application-test.properties.

The fixture is intentional and restricted to automated tests.

Verification established that the development and benchmark
JWT signing keys differ from the fixture and that the fixture
is absent from packaged application classes.

Its only matching tracked reference is a test resource.

The original Gitleaks findings remain retained locally.
No blanket suppression or Git history rewrite was performed.

Reuse of this fixture outside isolated tests is prohibited.
If reused, it must be treated as a compromised signing key.
