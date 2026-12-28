"""Things that must not be in the Terraform files, which `terraform test` can't assert."""

import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


class TerraformSource(unittest.TestCase):
    def setUp(self):
        self.source = "\n".join(p.read_text() for p in sorted(ROOT.glob("*.tf")))

    def count(self, pattern):
        return len(re.findall(pattern, self.source, re.MULTILINE))

    def test_one_inbound_rule(self):
        self.assertEqual(self.count(r'^resource "aws_vpc_security_group_ingress_rule"'), 1)

    def test_no_other_way_to_open_a_port(self):
        self.assertEqual(self.count(r'^resource "aws_security_group_rule"'), 0)
        self.assertEqual(self.count(r"^\s*(ingress|egress)\b"), 0)

    def test_no_ssh_key_pair(self):
        self.assertIn('resource "aws_instance" "router"', self.source)
        self.assertEqual(self.count(r"\bkey_name\b|aws_key_pair"), 0)


if __name__ == "__main__":
    unittest.main()
