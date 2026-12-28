import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def load(name):
    return json.loads((ROOT / name).read_text())


def as_list(value):
    return value if isinstance(value, list) else [value]


class IamPolicy(unittest.TestCase):
    def setUp(self):
        self.statements = load("iam-policy.json")["Statement"]

    def allowing(self, action):
        return [s for s in self.statements if action in as_list(s["Action"])]

    def test_only_named_ec2_actions_and_one_iam_action(self):
        for statement in self.statements:
            self.assertEqual(statement["Effect"], "Allow")
            self.assertNotIn("NotAction", statement)
            for action in as_list(statement["Action"]):
                if action != "iam:PassRole":
                    self.assertRegex(action, r"^ec2:([A-Z][A-Za-z]+|Describe\*)$")

    def test_pass_role_is_for_the_console_only(self):
        (statement,) = self.allowing("iam:PassRole")
        self.assertEqual(as_list(statement["Action"]), ["iam:PassRole"])
        self.assertEqual(statement["Resource"], "arn:aws:iam::*:role/rtmp-router-console")
        self.assertEqual(
            statement["Condition"], {"StringEquals": {"iam:PassedToService": "ec2.amazonaws.com"}}
        )

    def test_ec2_is_limited_to_one_region(self):
        for statement in self.statements:
            if as_list(statement["Action"]) != ["iam:PassRole"]:
                self.assertEqual(
                    statement["Condition"]["StringEquals"]["aws:RequestedRegion"], "us-east-1"
                )

    def test_only_a_t3_small_can_be_launched(self):
        for statement in self.allowing("ec2:RunInstances"):
            self.assertNotEqual(statement["Resource"], "*")
            for resource in as_list(statement["Resource"]):
                if ":instance/" in resource:
                    equals = statement["Condition"]["StringEquals"]
                    self.assertEqual(equals["ec2:InstanceType"], "t3.small")


class ConsoleRole(unittest.TestCase):
    def test_can_only_run_the_console(self):
        (statement,) = load("console-role/permissions.json")["Statement"]
        self.assertEqual(
            set(statement["Action"]),
            {
                "ssm:UpdateInstanceInformation",
                "ssmmessages:CreateControlChannel",
                "ssmmessages:CreateDataChannel",
                "ssmmessages:OpenControlChannel",
                "ssmmessages:OpenDataChannel",
            },
        )

    def test_only_ec2_can_use_it(self):
        (statement,) = load("console-role/trust.json")["Statement"]
        self.assertEqual(statement["Principal"], {"Service": "ec2.amazonaws.com"})
        self.assertEqual(statement["Action"], "sts:AssumeRole")


if __name__ == "__main__":
    unittest.main()
