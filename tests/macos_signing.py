"""Synthetic signing selection checks; never access the real Keychain."""

import pathlib
import runpy
import unittest


select_identity = runpy.run_path(
    pathlib.Path(__file__).resolve().parents[1] / "packaging/macos/signing_identity.py"
)["select_identity"]
FIRST = "A" * 40
SECOND = "B" * 40
DEVELOPMENT = "Apple Development: Synthetic Developer (TESTTEAM01)"
DISTRIBUTION = "Developer ID Application: Synthetic Developer (TESTTEAM01)"


def identity(fingerprint, name, suffix=""):
    return f'  1) {fingerprint} "{name}"{suffix}\n'


class SigningSelection(unittest.TestCase):
    def test_default_selects_only_development_identity(self):
        output = identity(FIRST, DEVELOPMENT) + identity(SECOND, DISTRIBUTION)
        self.assertEqual(select_identity(output, ""), FIRST)

    def test_default_rejects_missing_and_ambiguous_development_identities(self):
        for output in (
            "0 valid identities found\n",
            identity(SECOND, DISTRIBUTION),
            identity(FIRST, DEVELOPMENT) + identity(SECOND, DEVELOPMENT),
        ):
            with self.subTest(output=output), self.assertRaises(ValueError):
                select_identity(output, "")

    def test_explicit_full_fingerprint_or_exact_name_selects_a_valid_identity(self):
        output = identity(FIRST, DEVELOPMENT) + identity(SECOND, DISTRIBUTION)
        self.assertEqual(select_identity(output, SECOND.lower()), SECOND)
        self.assertEqual(select_identity(output, DISTRIBUTION), SECOND)

    def test_explicit_selection_rejects_ad_hoc_partial_unknown_and_ambiguous(self):
        output = identity(FIRST, DEVELOPMENT) + identity(SECOND, DEVELOPMENT)
        for requested in ("-", FIRST[:10], "Synthetic", "missing", DEVELOPMENT):
            with self.subTest(requested=requested), self.assertRaises(ValueError):
                select_identity(output, requested)

    def test_duplicate_certificates_do_not_make_one_identity_ambiguous(self):
        output = identity(FIRST, DEVELOPMENT) * 2
        self.assertEqual(select_identity(output, ""), FIRST)

    def test_invalid_identity_records_are_not_accepted(self):
        output = identity(FIRST, DEVELOPMENT, " (CSSMERR_TP_CERT_EXPIRED)")
        for requested in ("", FIRST, DEVELOPMENT):
            with self.subTest(requested=requested), self.assertRaises(ValueError):
                select_identity(output, requested)


if __name__ == "__main__":
    unittest.main()
