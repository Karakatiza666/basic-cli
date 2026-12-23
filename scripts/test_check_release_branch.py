import unittest

from scripts.check_release_branch import check_release_branch


class ReleaseBranchTests(unittest.TestCase):
    def test_release_branch_accepts_stable_and_candidate_versions(self):
        for version in ("0.1.0", "0.1.0-rc1"):
            check_release_branch(version, "branch", "threaded-cli")

    def test_feature_branch_accepts_numbered_candidates(self):
        for version in ("0.1.0-rc1", "0.1.0-rc12"):
            check_release_branch(version, "branch", "fix/msvc-runtime-inputs")

    def test_feature_branch_rejects_other_publications(self):
        for version in ("0.1.0", "0.1.0-beta1", "0.1.0-rc0", "0.1.0-rc01",
                        "0.1.0-rc1+build", "0.1.0-rc1\n", "0.1.0-rc.1", "0.1.0-net.1"):
            with self.subTest(version=version), self.assertRaises(ValueError):
                check_release_branch(version, "branch", "feature")

    def test_main_is_never_published(self):
        for version in ("0.1.0", "0.1.0-rc1"):
            with self.subTest(version=version), self.assertRaises(ValueError):
                check_release_branch(version, "branch", "main")

    def test_tag_dispatch_rejected_even_for_the_release_branch_name(self):
        for ref in ("threaded-cli", "0.1.0-rc1"):
            with self.subTest(ref=ref), self.assertRaises(ValueError):
                check_release_branch("0.1.0-rc1", "tag", ref)
