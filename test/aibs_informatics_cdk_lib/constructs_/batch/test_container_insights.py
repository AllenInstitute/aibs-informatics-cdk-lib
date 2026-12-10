import json

from aws_cdk import aws_batch as batch
from aws_cdk import aws_logs as logs
from aws_cdk.assertions import Match
from aws_cdk.aws_ec2 import Vpc

from aibs_informatics_cdk_lib.constructs_.batch.container_insights import (
    ContainerInsightsLogRetention,
)
from test.aibs_informatics_cdk_lib.base import CdkBaseTest


class ContainerInsightsLogRetentionTests(CdkBaseTest):
    def test__init__looks_up_cluster_and_sets_retention(self):
        stack = self.get_dummy_stack("test")
        vpc = Vpc(stack, "vpc")
        compute_environment = batch.FargateComputeEnvironment(stack, "ce", vpc=vpc)

        ContainerInsightsLogRetention(
            stack,
            "retention",
            compute_environment=compute_environment,
            retention=logs.RetentionDays.THIRTEEN_MONTHS,
        )

        template = self.get_template(stack)
        ce_logical_id = stack.get_logical_id(
            compute_environment.node.default_child  # type: ignore[arg-type]
        )

        lookups = template.find_resources("Custom::AWS")
        assert len(lookups) == 1
        (lookup,) = lookups.values()
        for event in ("Create", "Update"):
            call = json.dumps(lookup["Properties"][event])
            assert "describeComputeEnvironments" in call
            assert "computeEnvironments.0.ecsClusterArn" in call
            # The compute environment ARN is the lookup's input and its physical ID
            assert ce_logical_id in call

        template.has_resource_properties(
            "AWS::IAM::Policy",
            {
                "PolicyDocument": {
                    "Statement": Match.array_with(
                        [
                            Match.object_like(
                                {"Action": "batch:DescribeComputeEnvironments", "Resource": "*"}
                            )
                        ]
                    )
                }
            },
        )

        retentions = template.find_resources("Custom::LogRetention")
        assert len(retentions) == 1
        (retention,) = retentions.values()
        assert retention["Properties"]["RetentionInDays"] == 400
        log_group_name = retention["Properties"]["LogGroupName"]
        # /aws/ecs/containerinsights/<second "/" part of ecsClusterArn>/performance
        parts = log_group_name["Fn::Join"][1]
        assert parts[0] == "/aws/ecs/containerinsights/"
        assert parts[2] == "/performance"
        assert parts[1]["Fn::Select"][0] == 1
        assert parts[1]["Fn::Select"][1]["Fn::Split"][0] == "/"
